defmodule McpHouse.ClientTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  @revision "2026-07-28"
  @prefix "io.modelcontextprotocol/"

  test "mirrors the Python reference request metadata and preserves pagination and RPC errors" do
    url =
      endpoint(fn conn, request ->
        assert get_req_header(conn, "mcp-protocol-version") == [@revision]
        assert get_req_header(conn, "mcp-method") == [request["method"]]
        assert List.first(get_req_header(conn, "accept")) =~ "text/event-stream"

        assert %{
                 (@prefix <> "protocolVersion") => @revision,
                 (@prefix <> "clientInfo") => %{"name" => "mcp_house"},
                 (@prefix <> "clientCapabilities") => %{}
               } = request["params"]["_meta"]

        case request["method"] do
          "server/discover" ->
            discover(conn, request)

          "tools/list" ->
            assert request["params"]["cursor"] == "page-2"
            reply(conn, request, %{"tools" => [], "nextCursor" => "page-3"})

          "tools/call" ->
            assert get_req_header(conn, "mcp-name") == ["unknown"]
            error = %{"code" => -32_602, "message" => "Unknown tool"}
            json(conn, 400, %{"jsonrpc" => "2.0", "id" => request["id"], "error" => error})
        end
      end)

    assert {:ok, client} = Client.connect(url)
    assert {:ok, %{"nextCursor" => "page-3"}} = Client.list_tools(client, cursor: "page-2")

    assert {:error, {:rpc, %{"code" => -32_602}}} = Client.call_tool(client, "unknown", %{})
  end

  test "rejects a discovery response with no supported revision" do
    url = endpoint(fn conn, request -> discover(conn, request, ["2025-06-18"]) end)
    assert {:error, {:unsupported_protocol_version, ["2025-06-18"]}} = Client.connect(url)
  end

  test "falls back after an unsupported probe and carries the negotiated session ID" do
    url =
      endpoint(fn conn, request ->
        case request["method"] do
          "server/discover" ->
            json(conn, 400, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_601, "message" => "Method not found"}
            })

          "initialize" ->
            assert request["params"] == %{
                     "protocolVersion" => "2025-11-25",
                     "clientInfo" => %{"name" => "fixture", "version" => "1"},
                     "capabilities" => %{}
                   }

            conn
            |> put_resp_header("mcp-session-id", "session-1")
            |> reply(request, initialization_result())

          "notifications/initialized" ->
            assert_legacy_headers(conn)
            refute Map.has_key?(request, "id")
            send_resp(conn, 202, "")

          "tools/list" ->
            assert_legacy_headers(conn)
            assert request["params"] == %{"cursor" => "first"}
            reply(conn, request, %{"tools" => []})

          "tools/call" ->
            assert_legacy_headers(conn)
            send_resp(conn, 404, "")
        end
      end)

    assert {:ok, client} =
             Client.connect(url, client_info: %{"name" => "fixture", "version" => "1"})

    assert client.protocol_version == "2025-11-25"
    assert client.session_id == "session-1"
    assert {:ok, %{"tools" => []}} = Client.list_tools(client, cursor: "first")
    assert {:error, :session_expired} = Client.call_tool(client, "echo", %{})
  end

  test "an explicit legacy revision starts with initialize and rejects an unsupported reply" do
    url =
      endpoint(fn conn, request ->
        assert request["method"] == "initialize"
        reply(conn, request, %{initialization_result() | "protocolVersion" => "2025-06-18"})
      end)

    assert {:error, {:unsupported_protocol_version, ["2025-06-18"]}} =
             Client.connect(url, protocol_version: "2025-11-25")
  end

  defp assert_legacy_headers(conn) do
    assert get_req_header(conn, "mcp-protocol-version") == ["2025-11-25"]
    assert get_req_header(conn, "mcp-session-id") == ["session-1"]
    assert get_req_header(conn, "mcp-method") == []
  end

  defp initialization_result do
    %{
      "protocolVersion" => "2025-11-25",
      "serverInfo" => %{"name" => "fixture", "version" => "1"},
      "capabilities" => %{"tools" => %{}}
    }
  end

  test "stops an incomplete SSE stream at the deadline without repeating the call" do
    test_process = self()

    url =
      endpoint(fn
        conn, %{"method" => "server/discover"} = request ->
          discover(conn, request)

        conn, %{"method" => "tools/call"} ->
          send(test_process, :called)
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          {:ok, conn} = chunk(conn, ": keepalive\n\n")

          receive do
            :stop -> conn
          after
            500 -> conn
          end
      end)

    assert {:ok, client} = Client.connect(url, timeout: 100)
    assert {:error, :timeout} = Client.call_tool(client, "slow", %{})
    assert_received :called
    refute_receive :called, 100
  end

  test "rejects a stream that ends before its final JSON-RPC response" do
    url =
      endpoint(fn
        conn, %{"method" => "server/discover"} = request ->
          discover(conn, request)

        conn, %{"method" => "tools/call"} ->
          conn
          |> put_resp_content_type("text/event-stream")
          |> send_resp(200, ~s(data: {"jsonrpc":"2.0","method":"notifications/progress"}

))
      end)

    assert {:ok, client} = Client.connect(url)
    assert {:error, :incomplete_stream} = Client.call_tool(client, "unfinished", %{})
  end

  defp endpoint(handler) do
    plug = fn conn, _opts ->
      assert conn.method == "POST"
      {:ok, body, conn} = read_body(conn)
      handler.(conn, Jason.decode!(body))
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp discover(conn, request, versions \\ [@revision]) do
    reply(conn, request, %{
      "resultType" => "complete",
      "supportedVersions" => versions,
      "_meta" => %{(@prefix <> "serverInfo") => %{"name" => "fixture", "version" => "0.1.0"}},
      "capabilities" => %{"tools" => %{}}
    })
  end

  defp reply(conn, request, result) do
    json(conn, 200, %{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})
  end

  defp json(conn, status, message) do
    conn |> put_resp_content_type("application/json") |> send_resp(status, Jason.encode!(message))
  end
end
