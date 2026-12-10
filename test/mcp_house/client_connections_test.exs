defmodule McpHouse.ClientConnectionsTest do
  use ExUnit.Case, async: false
  alias McpHouse.Client
  alias McpHouse.Client.Deadline
  alias McpHouse.Client.HTTP.Pool
  alias McpHouse.Server.SessionStore.Memory
  alias McpHouse.Test.ConfigurableServer
  @keepalive 250

  defp peer(options, hook) do
    config =
      ConfigurableServer.init(
        [
          name: "test",
          version: "1",
          fixture_tools: [
            %{
              name: "echo",
              description: "echo",
              input_schema: %{"type" => "object"},
              handler: fn _, _ -> {:ok, "ok"} end
            }
          ]
        ] ++ options
      )

    plug = fn conn, _ -> conn |> hook.() |> ConfigurableServer.call(config) end

    listener =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {_, port}} = ThousandIsland.listener_info(listener)
    "http://127.0.0.1:#{port}/mcp"
  end

  for {lane, opts} <- [direct: [], bounded: [limits: [connect_timeout: 1000]]] do
    @tag options: opts
    test "#{lane} calls reuse one socket until close purges it", %{options: opts} do
      owner = self()

      url =
        peer([], fn conn ->
          send(owner, {:port, Plug.Conn.get_peer_data(conn).port})
          conn
        end)

      {:ok, c} = Client.connect(url, opts)
      assert_receive {:port, first}

      for _ <- 1..4 do
        assert {:ok, _} = Client.list_tools(c)
        assert_receive {:port, ^first}
      end

      [socket] = Enum.filter(Port.list(), &match?({:ok, {_, ^first}}, sockname(&1)))
      assert :ok = Client.close(c)
      assert Port.info(socket) == nil
      assert {:ok, _} = Client.list_tools(c)
      assert_receive {:port, next}
      refute first == next
    end
  end

  test "a finished tool call expires without sending a cancellation to the peer" do
    owner = self()

    url =
      peer([protocol_versions: ["2025-11-25"]], fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        message = Jason.decode!(body)
        send(owner, {:wire, message["method"]})
        # Pass the consumed body to the mounted Plug through its parsed-body entry point.
        %{conn | body_params: message}
      end)

    {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    operation = Client.start_tool_call(client, "echo", %{}, result_ttl: 50)
    ref = Process.monitor(operation.server)
    assert_receive {:wire, "tools/call"}
    assert_receive {:DOWN, ^ref, :process, _, :normal}, 1_000
    assert {:error, :operation_closed} = Client.await(operation)
    refute_received {:wire, "notifications/cancelled"}
  end

  defp pool_for(client) do
    uri = client.endpoint

    [{pool, _}] =
      Registry.lookup(
        McpHouse.Client.Pools,
        {client.connection_ref, uri.scheme, uri.host, uri.port}
      )

    pool
  end

  test "clients to one origin have independent pools and close purges only its client" do
    url = peer([], &Function.identity/1)
    {:ok, a} = Client.connect(url)
    {:ok, b} = Client.connect(url)
    first = pool_for(a)
    second = pool_for(b)
    refute first == second
    alternate = %{a | endpoint: %{a.endpoint | host: "localhost"}}
    assert {:ok, _} = Client.list_tools(alternate)
    other_origin = pool_for(alternate)
    refute other_origin == first
    other_monitor = Process.monitor(other_origin)
    monitor = Process.monitor(first)
    assert :ok = Client.close(a)
    assert_receive {:DOWN, ^other_monitor, :process, ^other_origin, :normal}
    assert_receive {:DOWN, ^monitor, :process, ^first, :normal}
    assert Process.alive?(second)
    Client.close(b)
  end

  test "sequential calls keep one pool process while its socket is borrowed" do
    url = peer([], &Function.identity/1)
    {:ok, client} = Client.connect(url)
    pool = pool_for(client)
    monitor = Process.monitor(pool)

    for _ <- 1..5, do: assert({:ok, _} = Client.list_tools(client))

    refute_received {:DOWN, ^monitor, :process, ^pool, _}
    assert pool_for(client) == pool
    Client.close(client)
  end

  test "an empty pool whose socket is never returned stops after the keepalive" do
    url = peer([], &Function.identity/1)
    {:ok, client} = Client.connect(url, limits: [keepalive_timeout: 150])
    pool = pool_for(client)
    monitor = Process.monitor(pool)
    uri = client.endpoint
    key = {client.connection_ref, uri.scheme, uri.host, uri.port}

    assert {:ok, conn} = Pool.checkout(key, [uri.host], Deadline.from_timeout(1_000))
    refute_receive {:DOWN, ^monitor, :process, ^pool, _}, 50
    assert_receive {:DOWN, ^monitor, :process, ^pool, :normal}, 1_000
    Mint.HTTP.close(conn)
  end

  test "the last idle socket expiring stops its pool" do
    url = peer([], &Function.identity/1)
    {:ok, client} = Client.connect(url, limits: [keepalive_timeout: 150])
    pool = pool_for(client)
    monitor = Process.monitor(pool)
    assert_receive {:DOWN, ^monitor, :process, ^pool, :normal}, 1000
  end

  test "concurrent checkins retain eight sockets and close the rest" do
    uri = URI.parse(peer([], &Function.identity/1))
    key = {make_ref(), uri.scheme, uri.host, uri.port}
    owner = self()
    deadline = Deadline.from_timeout(5000)

    tasks =
      for _ <- 1..16 do
        Task.async(fn ->
          {:ok, conn} = Mint.HTTP.connect(:http, uri.host, uri.port, mode: :passive)
          send(owner, {:connected, self()})

          receive do
            :checkin -> Pool.checkin(key, conn, 5000, deadline)
          end

          wait_for_socket_check(owner, conn)
        end)
      end

    for _ <- tasks, do: assert_receive({:connected, _}, 2000)
    Enum.each(tasks, &send(&1.pid, :checkin))

    sockets =
      for _ <- tasks do
        assert_receive {:checked_in, socket}, 2000
        socket
      end

    claimed =
      for _ <- sockets, {:ok, conn} <- [Pool.checkout(key, [uri.host], deadline)], do: conn

    assert length(claimed) == 8
    assert Enum.count(sockets, &(Port.info(&1) != nil)) == 8
    Enum.each(claimed, &Mint.HTTP.close/1)
    Enum.each(tasks, &send(&1.pid, :verified))
    Task.await_many(tasks)
  end

  test "a checkin racing a stopping pool either closes its socket or publishes it" do
    uri = URI.parse(peer([], &Function.identity/1))
    {:ok, client} = Client.connect(URI.to_string(uri))
    pool = pool_for(client)
    key = {client.connection_ref, uri.scheme, uri.host, uri.port}
    deadline = Deadline.from_timeout(5000)
    owner = self()
    :ok = :sys.suspend(pool)
    purge = :gen_server.send_request(pool, :purge)

    task =
      Task.async(fn ->
        {:ok, conn} = Mint.HTTP.connect(:http, uri.host, uri.port, mode: :passive)
        Pool.checkin(key, conn, 5000, deadline)
        wait_for_socket_check(owner, conn)
      end)

    try do
      assert wait_until(
               fn ->
                 {:messages, messages} = Process.info(pool, :messages)
                 Enum.any?(messages, &match?({:"$gen_call", _, {:reserve, _}}, &1))
               end,
               deadline
             )
    after
      :sys.resume(pool)
    end

    assert {:reply, :ok} = :gen_server.receive_response(purge, 2000)
    assert_receive {:checked_in, socket}, 2000

    case Pool.checkout(key, [uri.host], deadline) do
      {:ok, conn} ->
        assert Mint.HTTP.get_socket(conn) == socket
        Mint.HTTP.close(conn)

      :miss ->
        assert Port.info(socket) == nil
    end

    send(task.pid, :verified)
    Task.await(task)
  end

  # Keep the original owner alive: its exit would close a leaked socket and
  # make a dropped checkin indistinguishable from an explicit close.
  defp wait_for_socket_check(owner, conn) do
    send(owner, {:checked_in, Mint.HTTP.get_socket(conn)})

    receive do
      :verified -> :ok
    end
  end

  test "a suspended pool cannot hold a request beyond its own deadline" do
    url = peer([], &Function.identity/1)
    {:ok, client} = Client.connect(url)
    pool = pool_for(client)
    :sys.suspend(pool)

    try do
      task = Task.async(fn -> Client.list_tools(client, timeout: 40) end)
      assert Task.yield(task, 350) == {:ok, {:error, :timeout}}
    after
      :sys.resume(pool)
    end
  end

  test "a reused socket that closes just before the write retries fresh" do
    owner = self()

    url =
      peer([], fn conn ->
        send(owner, {:port, Plug.Conn.get_peer_data(conn).port})
        conn
      end)

    {:ok, client} = Client.connect(url)
    assert_receive {:port, first}
    [socket] = Enum.filter(Port.list(), &match?({:ok, {_, ^first}}, sockname(&1)))
    attempts = :atomics.new(1, [])

    admit = fn _ ->
      if :atomics.add_get(attempts, 1, 1) == 1, do: :gen_tcp.close(socket)
      :ok
    end

    assert {:ok, _} = Client.call_tool(%{client | admit: admit}, "echo", %{})
    assert :atomics.get(attempts, 1) == 2
    assert_receive {:port, second}
    refute first == second
  end

  test "a changed resolver answer prevents reuse of an unvetted peer" do
    url = peer([], &Function.identity/1) |> String.replace("127.0.0.1", "loop.test")
    {:ok, address} = Agent.start_link(fn -> {127, 0, 0, 1} end)

    policy = [
      allow_loopback_http: true,
      resolver: fn _ -> {:ok, [Agent.get(address, &Function.identity/1)]} end
    ]

    {:ok, client} = Client.connect(url, network_policy: policy)
    assert {:ok, _} = Client.list_tools(client)
    Agent.update(address, fn _ -> {127, 0, 0, 2} end)

    assert {:error, {:transport, %Mint.TransportError{reason: :econnrefused}}} =
             Client.list_tools(client)
  end

  test "idle sockets close at the configured timeout" do
    owner = self()

    url =
      peer([], fn conn ->
        send(owner, {:port, Plug.Conn.get_peer_data(conn).port})
        conn
      end)

    {:ok, client} = Client.connect(url, limits: [keepalive_timeout: 100])
    assert_receive {:port, first}
    Process.sleep(180)
    assert {:ok, _} = Client.list_tools(client)
    assert_receive {:port, second}
    refute first == second
  end

  test "server connection close requests prevent reuse" do
    owner = self()

    url =
      peer([], fn conn ->
        send(owner, {:port, Plug.Conn.get_peer_data(conn).port})
        Plug.Conn.put_resp_header(conn, "connection", "close")
      end)

    {:ok, c} = Client.connect(url)
    assert_receive {:port, first}
    {:ok, _} = Client.list_tools(c)
    assert_receive {:port, second}
    refute first == second
  end

  for {method, retry} <- [{"tools/list", true}, {"tools/call", false}] do
    @tag method: method, retry: retry
    test "disconnect before status after #{method} write", %{method: method, retry: retry} do
      count = :atomics.new(1, [])
      owner = self()

      url =
        peer([], fn conn ->
          port = Plug.Conn.get_peer_data(conn).port
          send(owner, {:request, port})

          if Plug.Conn.get_req_header(conn, "mcp-method") == [method] and
               :atomics.add_get(count, 1, 1) == 1 do
            Process.exit(self(), :kill)
          end

          conn
        end)

      {:ok, c} = Client.connect(url)
      assert_receive {:request, first}

      result =
        if retry,
          do: Client.list_tools(c),
          else:
            Client.call_tool(c, %{"name" => "echo", "inputSchema" => %{"type" => "object"}}, %{},
              submission_errors: true
            )

      assert_receive {:request, ^first}

      if retry do
        assert {:ok, _} = result
        assert :atomics.get(count, 1) == 2
      else
        assert {:error, {:outcome_unknown, _}} = result
        assert :atomics.get(count, 1) == 1
      end
    end
  end

  defp legacy_peer do
    store = start_supervised!(Memory)
    owner = self()

    url =
      peer(
        [
          protocol_versions: ["2024-11-05"],
          legacy_sse_keepalive: @keepalive,
          sessions: [namespace: "test", principal: fn _ -> "p" end, store: {Memory, store}]
        ],
        fn conn ->
          if conn.method == "GET",
            do: send(owner, {:stream, self(), Plug.Conn.get_peer_data(conn).port})

          conn
        end
      )

    {:ok, client} = Client.connect(url, protocol_version: "2024-11-05")
    assert_receive {:stream, server, port}
    {client, server, port, :sys.get_state(store).table}
  end

  test "legacy stream uses a 128 KiB receive buffer" do
    {client, _, port, _} = legacy_peer()

    buffers =
      for socket <- Port.list(),
          {:ok, {_, ^port}} <- [sockname(socket)],
          do: :inet.getopts(socket, [:buffer])

    assert buffers == [{:ok, [buffer: 131_072]}]
    Client.close(client)
  end

  defp sockname(port) do
    if Port.info(port, :name) == {:name, ~c"tcp_inet"}, do: :inet.sockname(port)
  end

  test "the legacy keepalive defaults to five seconds and requires positive milliseconds" do
    opts = [name: "test", version: "1"]
    assert ConfigurableServer.init(opts).legacy_sse_keepalive == 5000

    for invalid <- [0, -1, :infinity, 1.5, 4_294_967_296] do
      assert_raise ArgumentError, ~r/legacy_sse_keepalive/, fn ->
        ConfigurableServer.init([legacy_sse_keepalive: invalid] ++ opts)
      end
    end
  end

  for pipelined <- [false, true] do
    @tag pipelined: pipelined
    test "legacy disconnect releases registration and session promptly with pipelining #{pipelined}",
         %{pipelined: pipelined} do
      {client, server, local_port, table} = legacy_peer()

      if pipelined do
        [socket] = Enum.filter(Port.list(), &match?({:ok, {_, ^local_port}}, sockname(&1)))
        :ok = :gen_tcp.send(socket, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
      end

      assert [_] = Registry.keys(McpHouse.LegacyStreams, server)
      assert :ets.info(table, :size) == 1
      deadline = Deadline.from_timeout(2 * @keepalive + 50)
      :ok = Client.close(client)
      assert wait_until(fn -> :ets.info(table, :size) == 0 end, deadline)
      assert Registry.keys(McpHouse.LegacyStreams, server) == []
    end
  end

  defp wait_until(check, deadline) do
    cond do
      Deadline.remaining(deadline) == 0 ->
        false

      check.() ->
        true

      true ->
        Process.sleep(5)
        wait_until(check, deadline)
    end
  end
end
