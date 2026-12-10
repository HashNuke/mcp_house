Code.require_file("../support/sqlite_session_store.exs", __DIR__)

defmodule McpHouse.ServerHandshakeTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Client.SSE
  alias McpHouse.Server.SessionStore.Memory
  alias McpHouse.Test.ConfigurableServer
  @older "2025-06-18"
  @newer "2025-11-25"
  setup do
    clock = :atomics.new(1, [])
    store = start_supervised!({Memory, clock: fn -> :atomics.get(clock, 1) end})
    owner = self()

    session = [
      store: {Memory, store},
      namespace: "catalog",
      principal: & &1.assigns.actor,
      idle_timeout: 50
    ]

    opts = [
      name: "host",
      version: "1",
      protocol_versions: [@newer, @older],
      sessions: session,
      fixture_tools: [
        %{
          name: "echo",
          description: "Echo",
          input_schema: %{"type" => "object"},
          handler: fn args, conn ->
            send(owner, :invoked)
            {:ok, Map.put(args, "actor", conn.assigns.actor)}
          end
        }
      ]
    ]

    %{opts: ConfigurableServer.init(opts), raw: opts, clock: clock, store: store}
  end

  defp rpc(method, params \\ %{}),
    do: %{"jsonrpc" => "2.0", "method" => method, "id" => 7, "params" => params}

  defp init_body(rev),
    do:
      rpc("initialize", %{
        "protocolVersion" => rev,
        "capabilities" => %{},
        "clientInfo" => %{"name" => "c", "version" => "1"}
      })

  defp req(opts, body, rev \\ nil, id \\ nil, actor \\ "alice") do
    method = if body == :delete, do: :delete, else: :post

    conn =
      Plug.Test.conn(method, "/mcp", Jason.encode!(body))
      |> assign(:actor, actor)
      |> put_req_header("content-type", "application/json")
      |> put_req_header("accept", "application/json, text/event-stream")

    headers = [{"mcp-session-id", id}, {"mcp-protocol-version", rev}]

    conn =
      Enum.reduce(headers, conn, fn {name, val}, acc ->
        if val, do: put_req_header(acc, name, val), else: acc
      end)

    ConfigurableServer.call(conn, opts)
  end

  defp result(conn), do: Jason.decode!(conn.resp_body)["result"]

  defp open(opts, rev \\ @newer) do
    conn = req(opts, init_body(rev))
    assert conn.status == 200
    [id] = get_resp_header(conn, "mcp-session-id")
    id
  end

  test "negotiates the offered revision or falls back to the preferred handshake revision", %{
    opts: opts
  } do
    for {offer, expected} <- [{@older, @older}, {@newer, @newer}, {"future", @newer}] do
      conn = req(opts, init_body(offer))

      assert result(conn) == %{
               "serverInfo" => %{"name" => "host", "version" => "1"},
               "protocolVersion" => expected,
               "capabilities" => %{"tools" => %{}}
             }
    end

    assert req(opts, init_body(@older), @newer).status == 400
    assert req(opts, init_body(@older), nil, "attached").status == 400
  end

  test "owner-bound requests, initialized, notifications, responses and close", %{opts: opts} do
    id = open(opts)
    init = rpc("notifications/initialized") |> Map.delete("id")

    for body <- [init, init, %{"jsonrpc" => "2.0", "id" => 9, "result" => %{}}] do
      assert %{status: 202, resp_body: ""} = req(opts, body, @newer, id)
    end

    assert result(req(opts, rpc("ping"), @newer, id)) == %{}
    assert %{"tools" => [%{"name" => "echo"}]} = result(req(opts, rpc("tools/list"), @newer, id))
    tool = rpc("tools/call", %{"name" => "echo", "arguments" => %{"x" => 1}})
    assert req(opts, tool, @older, id).status == 400
    assert req(opts, tool, @older, id, "bob").status == 404
    assert req(opts, tool, @newer, nil).status == 400
    assert req(opts, tool, nil, id).status == 400
    assert req(opts, tool, @newer, id, nil).status == 401
    assert req(opts, :delete, @newer, id, "bob").status == 404
    refute_received :invoked

    assert %{"structuredContent" => %{"actor" => "alice", "x" => 1}} =
             result(req(opts, tool, @newer, id))

    assert_received :invoked
    assert req(opts, :delete, @newer, id).status == 204
    assert req(opts, :delete, @newer, id).status == 404
    assert req(opts, tool, @newer, id).status == 404
    refute_received :invoked
  end

  test "rejects batches, expired sessions and adapter outages", %{
    opts: opts,
    clock: clock,
    store: store
  } do
    id = open(opts)
    assert req(opts, [rpc("ping")], @newer, id).status == 400
    :atomics.add(clock, 1, 50)
    assert req(opts, rpc("ping"), @newer, id).status == 404
    GenServer.stop(store)
    conn = req(opts, init_body(@older))
    assert conn.status == 503
    assert get_resp_header(conn, "mcp-session-id") == []
    assert req(opts, :delete, @newer, id).status == 503
    assert req(opts, rpc("ping"), @newer, id).status == 503
  end

  @tag :python
  @tag :tmp_dir
  test "two Plug mounts share an app-provided store and enforce its close", %{
    raw: raw,
    tmp_dir: dir
  } do
    adapter = McpHouse.Test.SQLiteStore
    db = Path.join(dir, "mount.db")
    :ok = adapter.create(db)

    mount = fn ->
      raw
      |> Keyword.update!(:sessions, &Keyword.put(&1, :store, {adapter, db}))
      |> ConfigurableServer.init()
    end

    first = mount.()
    second = mount.()
    id = open(first)
    assert req(second, rpc("ping"), @newer, id, "other").status == 404
    assert req(second, rpc("ping"), @newer, id).status == 200
    assert req(second, :delete, @newer, id).status == 204
    assert req(first, rpc("ping"), @newer, id).status == 404
  end

  test "a mount can enable both handshake revisions without session storage", %{raw: raw} do
    opts = ConfigurableServer.init(Keyword.delete(raw, :sessions))

    for rev <- [@newer, @older] do
      conn = req(opts, init_body(rev))
      assert conn.status == 200
      assert result(conn)["protocolVersion"] == rev
      assert get_resp_header(conn, "mcp-session-id") == []
      assert %{"tools" => [_]} = result(req(opts, rpc("tools/list"), rev))
    end
  end

  test "the default mount declines all legacy handshakes", %{raw: raw} do
    opts = ConfigurableServer.init(Keyword.drop(raw, [:protocol_versions, :sessions]))

    assert raw_request(opts, :get, nil, [{"accept", "text/event-stream"}]).status == 405

    for rev <- [@newer, @older, "2025-03-26", "2024-11-05"] do
      assert req(opts, init_body(rev)).status == 400
    end
  end

  test "March clients can omit the version header and receive text tool output", %{raw: raw} do
    opts = ConfigurableServer.init(Keyword.put(raw, :protocol_versions, ["2025-03-26"]))
    id = open(opts, "2025-03-26")
    call = rpc("tools/call", %{"name" => "echo"})
    result = result(req(opts, call, nil, id))
    refute Map.has_key?(result, "structuredContent")
    assert [%{"text" => text}] = result["content"]
    assert Jason.decode!(text) == %{"actor" => "alice"}

    batch = [
      rpc("ping"),
      %{"jsonrpc" => "2.0", "method" => "notifications/initialized"},
      %{rpc("unknown") | "id" => 8}
    ]

    tag = make_ref()
    :ok = :telemetry.attach(tag, [:mcp_house, :server, :session], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(tag) end)
    reply = req(opts, batch, nil, id)
    assert_received {:session, _, %{operation: :initialized, outcome: :ok}}
    assert [type] = get_resp_header(reply, "content-type")
    assert type =~ "text/event-stream"
    assert {events, ""} = SSE.feed("", reply.resp_body)

    assert [%{"id" => 7, "result" => %{}}, %{"id" => 8, "error" => %{"code" => -32_601}}] =
             Enum.map(events, &Jason.decode!/1)

    assert req(opts, [Enum.at(batch, 1)], nil, id).status == 202
    assert req(opts, batch, nil, id, "bob").status == 404
    assert req(opts, :delete, nil, id).status == 204
  end

  test "the HTTP+SSE message endpoint validates the stream identifier before dispatch", %{
    raw: raw
  } do
    opts = ConfigurableServer.init(Keyword.put(raw, :protocol_versions, ["2024-11-05"]))

    for {suffix, status} <- [
          {"", 400},
          {"?session_id=invalid", 400},
          {"?session_id=" <> String.duplicate("0", 32), 404}
        ] do
      conn =
        Plug.Test.conn(:post, "/mcp/messages" <> suffix, Jason.encode!(rpc("ping")))
        |> put_req_header("content-type", "application/json")
        |> ConfigurableServer.call(opts)

      assert conn.status == status
    end

    refute_received :invoked
  end

  test "an explicit modern-only mount declines older handshakes", %{raw: raw} do
    opts =
      raw
      |> Keyword.delete(:sessions)
      |> Keyword.put(:protocol_versions, ["2026-07-28"])
      |> ConfigurableServer.init()

    for rev <- [@newer, @older] do
      assert req(opts, init_body(rev)).status == 400
    end
  end

  test "handshake without storage issues no session ID and supports ordinary tools", %{raw: raw} do
    opts = ConfigurableServer.init(Keyword.delete(raw, :sessions))
    conn = req(opts, init_body(@older))
    assert conn.status == 200
    assert get_resp_header(conn, "mcp-session-id") == []
    assert %{"tools" => [_]} = result(req(opts, rpc("tools/list"), @older))
    assert req(opts, :delete, @older).status == 405
  end

  test "admitted work can finish after close or idle expiry", %{raw: raw, clock: clock} do
    owner = self()
    [tool] = raw[:fixture_tools]

    tool = %{
      tool
      | handler: fn _, _ ->
          send(owner, {:running, self()})

          receive do
            :finish -> {:ok, "done"}
          after
            2_000 -> {:error, "expired test"}
          end
        end
    }

    opts = ConfigurableServer.init(Keyword.put(raw, :fixture_tools, [tool]))

    for action <- [:expire, :close] do
      id = open(opts)
      task = Task.async(fn -> req(opts, rpc("tools/call", %{"name" => "echo"}), @newer, id) end)
      assert_receive {:running, worker}, 2_000

      if action == :expire,
        do: :atomics.add(clock, 1, 50),
        else: assert(req(opts, :delete, @newer, id).status == 204)

      assert req(opts, rpc("ping"), @newer, id).status == 404
      send(worker, :finish)
      assert %{"isError" => false} = result(Task.await(task))
      assert req(opts, rpc("ping"), @newer, id).status == 404
    end
  end

  def admit(pid, _, _, _, _, _) do
    send(pid, {:admitting, self()})
    Process.sleep(1_000)
    :ok
  end

  test "a suspended local Memory store bounds the request directly", %{raw: raw, store: store} do
    opts =
      raw
      |> Keyword.update!(:sessions, &Keyword.put(&1, :store_timeout, 30))
      |> ConfigurableServer.init()

    :sys.suspend(store)

    try do
      assert req(opts, rpc("ping"), @newer, "session").status == 503

      assert {:messages, [{:"$gen_call", {caller, _}, {:request, _, _, _}}]} =
               Process.info(store, :messages)

      assert caller == self()
    after
      :sys.resume(store)
    end
  end

  test "a stalled admission returns HTTP 503 and reports the session outcome", %{raw: raw} do
    owner = self()
    tag = make_ref()
    :ok = :telemetry.attach(tag, [:mcp_house, :server, :session], &__MODULE__.observe/4, owner)
    on_exit(fn -> :telemetry.detach(tag) end)

    opts =
      raw
      |> Keyword.update!(
        :sessions,
        &Keyword.merge(&1, store: {__MODULE__, owner}, store_timeout: 100)
      )
      |> ConfigurableServer.init()

    {us, conn} = :timer.tc(fn -> req(opts, rpc("ping"), @newer, "session") end)
    assert conn.status == 503
    assert us < 800_000
    assert_received {:admitting, worker}
    refute Process.alive?(worker)
    assert_received {:session, %{count: 1}, %{outcome: 503}}
  end

  test "session observation and authentication provider failures", %{raw: raw, opts: opts} do
    tag = make_ref()
    :ok = :telemetry.attach(tag, [:mcp_house, :server, :session], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(tag) end)
    open(opts)
    assert_received {:session, %{count: 1}, %{operation: :open, outcome: :ok} = meta}
    assert map_size(meta) == 2

    broken =
      Keyword.update!(raw, :sessions, &Keyword.put(&1, :principal, fn _ -> raise "private" end))

    response = req(ConfigurableServer.init(broken), init_body(@newer))
    assert response.status == 503
    assert response.resp_body == ""
    assert get_resp_header(response, "mcp-session-id") == []
  end

  def observe(_, measurements, metadata, owner),
    do: send(owner, {:session, measurements, metadata})

  test "rejects cross-profile metadata and duplicate headers before session mutation", %{raw: raw} do
    opts = ConfigurableServer.init(Keyword.put(raw, :protocol_versions, ["2026-07-28", @newer]))
    id = open(opts)
    headers = [{"mcp-session-id", id}, {"mcp-protocol-version", @newer}]
    method = {"mcp-method", "ping"}

    for {verb, body, extra} <- [
          {:delete, %{}, [method, method]},
          {:post,
           rpc("tools/list", %{"_meta" => %{"io.modelcontextprotocol/clientCapabilities" => %{}}}),
           []},
          {:post, rpc("tools/list"), [{"mcp-param-region", "eu"}]}
        ] do
      assert raw_request(opts, verb, body, headers ++ extra).status == 400
    end

    assert req(opts, rpc("ping"), @newer, id).status == 200
    note = Map.delete(rpc("notifications/cancelled"), "id")

    for {body, extra} <- [
          {note, [method, method]},
          {put_in(note, ["params", "_meta"], %{
             "io.modelcontextprotocol/protocolVersion" => @newer
           }), []}
        ] do
      assert raw_request(opts, :post, body, [{"mcp-protocol-version", "2026-07-28"} | extra]).status ==
               400
    end
  end

  defp raw_request(opts, verb, body, headers) do
    conn = Plug.Test.conn(verb, "/mcp", Jason.encode!(body)) |> assign(:actor, "alice")

    ConfigurableServer.call(
      %{
        conn
        | req_headers: [
            {"content-type", "application/json"},
            {"accept", "application/json"} | headers
          ]
      },
      opts
    )
  end

  test "RPC errors from a live session preserve 404 for session loss", %{opts: opts} do
    id = open(opts)

    for {body, code} <- [
          {rpc("resources/list"), -32_601},
          {rpc("tools/call", %{"name" => "absent"}), -32_602}
        ] do
      conn = req(opts, body, @newer, id)
      assert conn.status == 200
      assert Jason.decode!(conn.resp_body)["error"]["code"] == code
    end

    assert req(opts, rpc("ping"), @newer, id).status == 200
  end

  test "mixed mounts preserve modern version negotiation and default stateless behavior", %{
    raw: raw
  } do
    modern = "2026-07-28"
    future = "2027-01-01"

    for versions <- [[modern], [modern, @newer]] do
      opts =
        raw
        |> Keyword.delete(:sessions)
        |> Keyword.put(:protocol_versions, versions)
        |> ConfigurableServer.init()

      body =
        rpc("server/discover", %{
          "_meta" => %{
            "io.modelcontextprotocol/protocolVersion" => future,
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }
        })

      headers = [{"mcp-method", "server/discover"}, {"mcp-protocol-version", future}]
      conn = raw_request(opts, :post, body, headers)

      assert %{"error" => %{"code" => -32_022, "data" => %{"supported" => [^modern]}}} =
               Jason.decode!(conn.resp_body)

      notification = Map.delete(rpc("notifications/cancelled", %{"requestId" => 1}), "id")

      assert %{"error" => %{"code" => -32_022}} =
               opts |> req(notification, future) |> Map.fetch!(:resp_body) |> Jason.decode!()

      current =
        put_in(body, ["params", "_meta", "io.modelcontextprotocol/protocolVersion"], modern)

      tagged = [
        {"mcp-session-id", "stray"},
        {"mcp-method", "server/discover"},
        {"mcp-protocol-version", modern}
      ]

      assert raw_request(opts, :post, current, tagged).status ==
               if(versions == [modern], do: 200, else: 400)
    end
  end
end
