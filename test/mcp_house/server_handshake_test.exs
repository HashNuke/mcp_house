defmodule McpHouse.ServerHandshakeTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Server
  alias McpHouse.Server.SessionStore.Memory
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
      tools: [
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

    %{opts: Server.init(opts), raw: opts, clock: clock, store: store}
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

    Server.call(conn, opts)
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

  test "handshake without storage issues no session ID and supports ordinary tools", %{raw: raw} do
    opts = Server.init(Keyword.delete(raw, :sessions))
    conn = req(opts, init_body(@older))
    assert conn.status == 200
    assert get_resp_header(conn, "mcp-session-id") == []
    assert %{"tools" => [_]} = result(req(opts, rpc("tools/list"), @older))
    assert req(opts, :delete, @older).status == 405
  end
end
