defmodule McpHouse.ClientTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  @revision "2026-07-28"
  @prefix "io.modelcontextprotocol/"

  test "mirrors the Python reference request metadata and preserves pagination and RPC errors" do
    version = to_string(Application.spec(:mcp_house, :vsn))

    url =
      endpoint(fn conn, request ->
        assert get_req_header(conn, "mcp-protocol-version") == [@revision]
        assert get_req_header(conn, "mcp-method") == [request["method"]]
        assert List.first(get_req_header(conn, "accept")) =~ "text/event-stream"

        assert %{
                 (@prefix <> "protocolVersion") => @revision,
                 (@prefix <> "clientInfo") => %{"name" => "mcp_house", "version" => ^version},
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
    url = endpoint(fn conn, request -> discover(conn, request, ["1900-01-01"]) end)
    assert {:error, {:unsupported_protocol_version, ["1900-01-01"]}} = Client.connect(url)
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

  test "auto accepts an older counteroffer and sends its version on subsequent requests" do
    url =
      endpoint(fn conn, request ->
        case request["method"] do
          "server/discover" ->
            send_resp(conn, 400, "")

          "initialize" ->
            reply(
              conn,
              request,
              Map.put(initialization_result(), "protocolVersion", "2025-03-26")
            )

          "notifications/initialized" ->
            assert get_req_header(conn, "mcp-protocol-version") == ["2025-03-26"]
            send_resp(conn, 202, "")
        end
      end)

    assert {:ok, %{protocol_version: "2025-03-26"}} = Client.connect(url)
  end

  test "March handles progress and a response batched into one SSE event" do
    url =
      endpoint(fn conn, request ->
        case request["method"] do
          "initialize" ->
            reply(
              conn,
              request,
              Map.put(initialization_result(), "protocolVersion", "2025-03-26")
            )

          "notifications/initialized" ->
            send_resp(conn, 202, "")

          "tools/call" ->
            batch = [
              %{
                "jsonrpc" => "2.0",
                "method" => "notifications/progress",
                "params" => %{"progressToken" => "t", "progress" => 1}
              },
              %{"jsonrpc" => "2.0", "id" => request["id"], "result" => %{"content" => []}}
            ]

            conn
            |> put_resp_content_type("text/event-stream")
            |> send_resp(200, "data: " <> Jason.encode!(batch) <> "\n\n")
        end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-03-26")
    owner = self()

    assert {:ok, %{"content" => []}} =
             Client.call_tool(client, "echo", %{},
               progress_token: "t",
               on_progress: &send(owner, {:progress, &1})
             )

    assert_received {:progress, %{"progress" => 1}}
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

    assert {:ok, client} = Client.connect(url)
    assert {:error, :timeout} = Client.call_tool(client, "slow", %{}, timeout: 200)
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

  test "filters invalid modern tools and accepts a listed definition without listing again" do
    annotated = annotated_tool("echo", "Region")
    invalid = annotated_tool("invalid", "invalid header")

    url =
      endpoint(fn
        conn, %{"method" => "server/discover"} = request ->
          discover(conn, request)

        conn, %{"method" => "tools/list", "params" => %{"cursor" => "first"}} = request ->
          reply(conn, request, %{
            "tools" => [annotated, invalid, %{"name" => nil}],
            "nextCursor" => "next"
          })

        conn, %{"method" => "tools/call"} = request ->
          assert get_req_header(conn, "mcp-name") == ["echo"]
          assert get_req_header(conn, "mcp-param-region") == ["west"]
          assert request["params"]["arguments"] == %{"settings" => %{"region" => "west"}}
          reply(conn, request, %{"content" => []})
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:ok, %{"tools" => [^annotated], "nextCursor" => "next"}} =
             Client.list_tools(client, cursor: "first")

    assert {:ok, %{"content" => []}} =
             Client.call_tool(client, annotated, %{settings: %{region: "west"}})

    assert {:error, :invalid_tool_headers} = Client.call_tool(client, invalid, %{})
  end

  test "refreshes an unknown tool through cursor pages after a header mismatch" do
    test_process = self()

    url =
      endpoint(fn
        conn, %{"method" => "server/discover"} = request ->
          discover(conn, request)

        conn, %{"method" => "tools/list", "params" => %{"cursor" => "next"}} = request ->
          reply(conn, request, %{"tools" => [annotated_tool("echo", "Region")]})

        conn, %{"method" => "tools/list"} = request ->
          reply(conn, request, %{"tools" => [], "nextCursor" => "next"})

        conn, %{"method" => "tools/call"} = request ->
          send(test_process, {:arguments, request["params"]["arguments"]})

          case get_req_header(conn, "mcp-param-region") do
            [] -> header_mismatch(conn, request)
            ["west"] -> reply(conn, request, %{"content" => []})
          end
      end)

    assert {:ok, client} = Client.connect(url)

    region =
      Jason.Fragment.new(fn _options ->
        if Process.get(:encoded_region) do
          ~s("east")
        else
          Process.put(:encoded_region, true)
          ~s("west")
        end
      end)

    assert {:ok, %{"content" => []}} =
             Client.call_tool(client, "echo", %{"settings" => %{"region" => region}})

    assert_received {:arguments, %{"settings" => %{"region" => "west"}}}
    assert_received {:arguments, %{"settings" => %{"region" => "west"}}}
    refute_received {:arguments, _}
  end

  test "returns the original mismatch if listing makes no progress" do
    test_process = self()

    url =
      endpoint(fn
        conn, %{"method" => "server/discover"} = request ->
          discover(conn, request)

        conn, %{"method" => "tools/list"} = request ->
          reply(conn, request, %{"tools" => [], "nextCursor" => "repeat"})

        conn, %{"method" => "tools/call"} = request ->
          send(test_process, :called)
          header_mismatch(conn, request)
      end)

    assert {:ok, client} = Client.connect(url)
    assert {:error, {:rpc, %{"code" => -32_020}}} = Client.call_tool(client, "echo", %{})
    assert_received :called
    refute_received :called
  end

  for {description, status, tool_form, expected_attempts} <- [
        {"header mismatch on the retry", 400, :name, [[], ["west"]]},
        {"unchanged headers", 400, :definition, [["west"]]},
        {"RPC error with a successful HTTP status", 200, :name, [[]]}
      ] do
    @tag status: status, tool_form: tool_form, expected_attempts: expected_attempts
    test "does not replay after #{description}", context do
      test_process = self()
      definition = annotated_tool("echo", "Region")

      url =
        endpoint(fn
          conn, %{"method" => "server/discover"} = request ->
            discover(conn, request)

          conn, %{"method" => "tools/list"} = request ->
            send(test_process, :listed)
            reply(conn, request, %{"tools" => [definition]})

          conn, %{"method" => "tools/call"} = request ->
            send(test_process, {:called, get_req_header(conn, "mcp-param-region")})
            header_mismatch(conn, request, context.status)
        end)

      tool = if context.tool_form == :name, do: "echo", else: definition
      assert {:ok, client} = Client.connect(url)

      assert {:error, {:rpc, %{"code" => -32_020}}} =
               Client.call_tool(client, tool, %{"settings" => %{"region" => "west"}})

      for headers <- context.expected_attempts do
        assert_received {:called, ^headers}
      end

      refute_received {:called, _}
      if context.status == 200, do: refute_received(:listed)
    end
  end

  defp annotated_tool(name, header) do
    %{
      "name" => name,
      "inputSchema" => %{
        "type" => "object",
        "properties" => %{
          "settings" => %{
            "type" => "object",
            "properties" => %{"region" => %{"type" => "string", "x-mcp-header" => header}}
          }
        }
      }
    }
  end

  defp header_mismatch(conn, request, status \\ 400) do
    json(conn, status, %{
      "jsonrpc" => "2.0",
      "id" => request["id"],
      "error" => %{"code" => -32_020, "message" => "Header mismatch"}
    })
  end

  test "resource, prompt and completion APIs use their own advertised capability" do
    for advertised <- ["resources", "prompts", "completions"] do
      {:ok, client} =
        Client.connect(
          endpoint(fn conn, request ->
            assert request["method"] == "server/discover"

            reply(conn, request, %{
              "supportedVersions" => [@revision],
              "capabilities" => %{advertised => %{}}
            })
          end)
        )

      for {capability, call} <- [
            {"resources", fn -> Client.list_resources(client) end},
            {"resources", fn -> Client.list_resource_templates(client) end},
            {"resources", fn -> Client.read_resource(client, "test://resource") end},
            {"prompts", fn -> Client.list_prompts(client) end},
            {"prompts", fn -> Client.get_prompt(client, "greet") end},
            {"completions", fn -> Client.complete(client, %{}, %{}) end}
          ],
          capability != advertised do
        assert {:error, {:unsupported_capability, ^capability}} = call.()
      end
    end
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
