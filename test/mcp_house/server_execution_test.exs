defmodule McpHouse.ServerExecutionTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Server.Sessions
  alias McpHouse.Test.ConfigurableServer
  doctest McpHouse.Server.Execution
  @modern "2026-07-28"
  @legacy "2025-11-25"

  defp options(handler, opts \\ [], tool_opts \\ %{}) do
    tool =
      Map.merge(
        %{
          name: "wait",
          description: "wait",
          input_schema: %{"type" => "object"},
          handler: handler
        },
        tool_opts
      )

    ConfigurableServer.init(
      Keyword.merge(
        [
          name: "test",
          version: "1",
          fixture_tools: [tool],
          protocol_versions: [@modern, @legacy]
        ],
        opts
      )
    )
  end

  defp call(opts, rev, method \\ "tools/call") do
    params = if method == "tools/call", do: %{"name" => "wait"}, else: %{}

    params =
      if rev == @modern,
        do:
          Map.put(params, "_meta", %{
            "io.modelcontextprotocol/protocolVersion" => rev,
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }),
        else: params

    conn =
      Plug.Test.conn(
        :post,
        "/mcp",
        Jason.encode!(%{jsonrpc: "2.0", id: 42, method: method, params: params})
      )
      |> put_req_header("content-type", "application/json")
      |> put_req_header("accept", "application/json, text/event-stream")
      |> put_req_header("mcp-protocol-version", rev)

    conn =
      if rev == @modern,
        do: conn |> put_req_header("mcp-method", method) |> put_req_header("mcp-name", "wait"),
        else: conn

    ConfigurableServer.call(conn, opts)
  end

  test "deadline workers inherit logger and explicitly captured context" do
    parent = self()
    :logger.update_process_metadata(%{request_id: "r1"})
    Process.put(:trace, :current)

    handler = fn _, _ ->
      send(parent, {Logger.metadata()[:request_id], Process.get(:trace)})
      {:ok, "ok"}
    end

    opts =
      options(handler,
        handler_timeout: 500,
        handler_context: [{fn -> Process.get(:trace) end, &Process.put(:trace, &1)}]
      )

    call(opts, @modern)
    assert_received {"r1", :current}
  end

  test "a failing capture hook is reported as an internal handler error" do
    opts =
      options(fn _, _ -> {:ok, "ok"} end,
        handler_timeout: 500,
        handler_context: [{fn -> throw(:unavailable) end, &Function.identity/1}]
      )

    assert %{"error" => %{"code" => -32_603}} = Jason.decode!(call(opts, @modern).resp_body)
  end

  def open(run, _, _, _, _, _) when is_function(run, 0), do: run.()

  def open(pid, _, _, _, _, _) do
    send(
      pid,
      {:store_worker, self(), Process.get(:"$callers"), Logger.metadata()[:request_id],
       Process.get(:trace)}
    )

    Process.sleep(400)
    {:ok, "late"}
  end

  defmodule DeadlineStore do
    def open(ref, _, _, _, _, _), do: result(ref, :open, :worker)
    def admit(ref, _, _, _, _, _), do: result(ref, :admit, :worker)
    def close(ref, _, _, _, _), do: result(ref, :close, :worker)
    def open(ref, _, _, _, _, _, ms), do: result(ref, :open, ms)
    def admit(ref, _, _, _, _, _, ms), do: result(ref, :admit, ms)
    def close(ref, _, _, _, _, ms), do: result(ref, :close, ms)

    defp result(ref, action, budget) do
      send(ref, {action, self(), budget, Process.get(:store_trace)})
      if action == :open, do: {:ok, "test-id"}, else: :ok
    end
  end

  test "timeout-aware adapters run inline unless hooks require a worker" do
    owner = self()

    opts = [
      store: {DeadlineStore, owner},
      namespace: "ns",
      principal: fn _ -> "p" end,
      store_timeout: 200
    ]

    hook = {fn -> :context end, &Process.put(:store_trace, &1)}

    for hooks <- [[], [hook]], action <- [:open, :request, :close] do
      conn = Plug.Test.conn(:post, "/") |> put_req_header("mcp-session-id", "test-id")
      assert {:ok, _} = Sessions.run(Sessions.config(opts, hooks), action, conn, @legacy)
      method = if action == :request, do: :admit, else: action

      if hooks == [] do
        assert_received {^method, ^owner, ms, nil}
        assert ms in 1..200
      else
        assert_received {^method, worker, :worker, :context}
        refute worker == owner
      end
    end
  end

  test "session deadline bounds the store and propagates context while principal stays local" do
    parent = self()
    :logger.update_process_metadata(%{request_id: "r2"})
    Process.put(:trace, :current)

    sessions = [
      store: {__MODULE__, parent},
      namespace: "test",
      store_timeout: 30,
      principal: fn _ ->
        send(parent, {:principal, self()})
        "p"
      end
    ]

    config =
      options(fn _, _ -> {:ok, "ok"} end,
        sessions: sessions,
        handler_context: [{fn -> Process.get(:trace) end, &Process.put(:trace, &1)}]
      )

    {us, result} =
      :timer.tc(fn ->
        Sessions.run(
          config.protocol.sessions,
          :open,
          Plug.Test.conn(:post, "/"),
          @legacy
        )
      end)

    assert result == {:error, 503}
    assert us < 350_000
    assert_received {:principal, ^parent}
    assert_received {:store_worker, worker, [^parent | _], "r2", :current}
    refute Process.alive?(worker)
  end

  test "a blocked custom store worker stops when its request dies" do
    owner = self()

    store = fn ->
      send(owner, {:waiting, self()})
      Process.sleep(:infinity)
    end

    sessions =
      Sessions.config(
        [
          store: {__MODULE__, store},
          namespace: "test",
          principal: fn _ -> "p" end,
          store_timeout: 60_000
        ],
        []
      )

    request = spawn(fn -> Sessions.run(sessions, :open, Plug.Test.conn(:post, "/"), @legacy) end)
    assert_receive {:waiting, worker}, 1000
    assert {:monitored_by, monitors} = Process.info(worker, :monitored_by)
    assert request in monitors
    monitor = Process.monitor(worker)
    Process.exit(request, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :killed}, 1000
  end

  test "an infinite store timeout calls the adapter in the request process" do
    owner = self()

    store = fn ->
      send(owner, {:opened_in, self()})
      {:ok, "session"}
    end

    sessions =
      Sessions.config(
        [
          store: {__MODULE__, store},
          namespace: "test",
          principal: fn _ -> "p" end,
          store_timeout: :infinity
        ],
        []
      )

    assert {:ok, _} = Sessions.run(sessions, :open, Plug.Test.conn(:post, "/"), @legacy)
    assert_received {:opened_in, ^owner}
  end

  test "a per-tool deadline ends the worker before replying in either profile" do
    owner = self()

    handler = fn _, conn ->
      send(owner, {:worker, self(), McpHouse.Server.remaining_time(conn)})
      Process.sleep(350)
      {:ok, "late"}
    end

    opts = options(handler, [handler_timeout: 1_000], %{handler_timeout: 50})

    for rev <- [@modern, @legacy] do
      conn = call(opts, rev)
      assert conn.status == if(rev == @legacy, do: 200, else: 500)

      assert %{
               "id" => 42,
               "error" => %{"code" => -32_603, "data" => %{"type" => "handler_timeout"}}
             } = Jason.decode!(conn.resp_body)

      assert_received {:worker, pid, remaining}
      assert remaining in 1..50
      refute Process.alive?(pid)
    end
  end

  test "listing callback is bounded and per-tool override may extend the default" do
    owner = self()

    visibility = fn _, conn ->
      if get_req_header(conn, "mcp-method") == ["tools/list"] do
        send(owner, {:listing, self()})
        Process.sleep(250)
      end

      true
    end

    opts =
      options(
        fn _, _ ->
          Process.sleep(100)
          {:ok, "done"}
        end,
        [handler_timeout: 40, tool_visible?: visibility],
        %{handler_timeout: 500}
      )

    assert %{"error" => %{"data" => %{"type" => "handler_timeout"}}} =
             Jason.decode!(call(opts, @modern, "tools/list").resp_body)

    assert_received {:listing, pid}
    refute Process.alive?(pid)

    assert %{"result" => %{"content" => [%{"text" => "done"}]}} =
             Jason.decode!(call(opts, @legacy).resp_body)
  end

  test "request process death stops its handler" do
    owner = self()

    handler = fn _, _ ->
      send(owner, {:working, self()})
      Process.sleep(:infinity)
    end

    opts = options(handler, handler_timeout: 10_000)

    caller = spawn(fn -> call(opts, @legacy) end)
    assert_receive {:working, worker}, 2_500
    refute worker == caller
    monitor = Process.monitor(worker)
    Process.exit(caller, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :killed}, 2_500
  end

  test "telemetry reports only bounded outcome and native duration" do
    id = make_ref()
    :ok = :telemetry.attach(id, [:mcp_house, :server, :execution], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    opts = options(fn _, _ -> {:error, "private"} end)
    call(opts, @legacy)

    assert_received {:observed, %{duration: duration},
                     %{operation: :call, outcome: :tool_error} = meta}

    assert map_size(meta) == 2 and duration >= 0
  end

  def observe(_, measurements, metadata, owner),
    do: send(owner, {:observed, measurements, metadata})
end
