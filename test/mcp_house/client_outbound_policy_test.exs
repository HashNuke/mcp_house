defmodule McpHouse.ClientOutboundPolicyTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  test "admits each request immediately before writing and reports a denied tool as not submitted" do
    owner = self()

    url =
      endpoint(fn conn, request ->
        method = request["method"]
        send(owner, {:received, method})

        case method do
          "initialize" ->
            conn
            |> put_resp_header("mcp-session-id", "session")
            |> reply(request, %{
              "protocolVersion" => "2025-11-25",
              "capabilities" => %{"tools" => %{}}
            })

          "notifications/initialized" ->
            assert get_req_header(conn, "mcp-session-id") == ["session"]
            send_resp(conn, 202, "")

          "tools/list" ->
            assert get_req_header(conn, "mcp-session-id") == ["session"]
            assert get_req_header(conn, "mcp-protocol-version") == ["2025-11-25"]
            reply(conn, request, %{"tools" => []})
        end
      end)

    admit = fn %{rpc_method: method} = context ->
      send(owner, {:admitting, context})
      if method == "tools/call", do: {:error, :revoked}, else: :ok
    end

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25", admit: admit)
    assert {:ok, %{"tools" => []}} = Client.list_tools(client)

    assert {:error, {:not_submitted, {:admission_denied, :revoked}}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    assert_received {:received, "initialize"}
    assert_received {:received, "notifications/initialized"}
    assert_received {:received, "tools/list"}

    assert_received {:admitting,
                     %{rpc_method: "tools/call", http_method: "POST", session_id: "session"}}

    refute_received {:received, "tools/call"}
  end

  test "distinguishes a correlated error from an ambiguous failure after the tool POST" do
    url =
      endpoint(fn conn, request ->
        case request do
          %{"method" => "server/discover"} ->
            reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})

          %{"method" => "tools/call", "params" => %{"name" => "rejected"}} ->
            json(conn, 400, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_602, "message" => "invalid arguments"}
            })

          %{"method" => "tools/call", "params" => %{"name" => "malformed"}} ->
            json(conn, 400, %{"jsonrpc" => "2.0", "id" => request["id"], "error" => %{}})

          %{"method" => "tools/call", "params" => %{"name" => "mixed"}} ->
            json(conn, 200, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_602, "message" => "invalid arguments"},
              "result" => %{}
            })

          %{"method" => "tools/call"} ->
            send_resp(conn, 502, "")
        end
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:error, {:remote_error, {:rpc, %{"code" => -32_602}}}} =
             Client.call_tool(client, "rejected", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, {:http, 502}}} =
             Client.call_tool(client, "ambiguous", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, :invalid_response}} =
             Client.call_tool(client, "malformed", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, :invalid_response}} =
             Client.call_tool(client, "mixed", %{}, submission_errors: true)

    assert {:error, {:rpc, %{}}} = Client.call_tool(client, "malformed", %{})
    assert {:error, {:http, 502}} = Client.call_tool(client, "ambiguous", %{})
  end

  test "an admission callback exit fails closed before submission" do
    url =
      endpoint(fn conn, request ->
        assert request["method"] == "server/discover"
        reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})
      end)

    admit = fn
      %{rpc_method: "tools/call"} -> exit(:noproc)
      _ -> :ok
    end

    assert {:ok, client} = Client.connect(url, admit: admit)

    assert {:error, {:not_submitted, :admission_failed}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)
  end

  test "a pinned legacy session expiry never causes another handshake or tool request" do
    owner = self()

    url =
      endpoint(fn conn, request ->
        send(owner, {:wire, request["method"]})

        case request["method"] do
          "initialize" ->
            assert get_req_header(conn, "mcp-session-id") == []

            conn
            |> put_resp_header("mcp-session-id", "expired-session")
            |> reply(request, %{"protocolVersion" => "2025-11-25"})

          "notifications/initialized" ->
            send_resp(conn, 202, "")

          "tools/call" ->
            assert get_req_header(conn, "mcp-session-id") == ["expired-session"]
            send_resp(conn, 404, "")
        end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:error, {:outcome_unknown, :session_expired}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    methods =
      for _ <- 1..3 do
        assert_receive {:wire, method}
        method
      end

    assert methods == ["initialize", "notifications/initialized", "tools/call"]
    refute_receive {:wire, _}

    assert {:ok, _client} = Client.connect(url, protocol_version: "2025-11-25")
    assert_received {:wire, "initialize"}
    assert_received {:wire, "notifications/initialized"}
    refute_received {:wire, "tools/call"}
  end

  defp endpoint(handler) do
    plug = fn conn, _opts ->
      {:ok, body, conn} = read_body(conn)
      handler.(conn, Jason.decode!(body))
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp reply(conn, request, result),
    do: json(conn, 200, %{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})

  defp json(conn, status, message) do
    conn |> put_resp_content_type("application/json") |> send_resp(status, Jason.encode!(message))
  end
end
