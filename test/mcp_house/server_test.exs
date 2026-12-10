defmodule McpHouse.ServerTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Test.ConfigurableServer
  @revision "2026-07-28"
  @meta %{
    "io.modelcontextprotocol/protocolVersion" => @revision,
    "io.modelcontextprotocol/clientCapabilities" => %{}
  }
  setup do
    owner = self()

    handler = fn args, conn ->
      send(owner, {:called, args, conn.assigns.actor})

      case args["text"] do
        "fail" -> {:error, "Unavailable"}
        "data" -> {:ok, %{"tenant_key" => "demo"}}
        "denied" -> {:error, %{"error" => %{"code" => "denied"}}}
        "bytes" -> {:ok, <<255>>}
        "raise" -> raise "private detail"
        text -> {:ok, text}
      end
    end

    schema = %{
      "type" => "object",
      "required" => ["text"],
      "properties" => %{"text" => %{"type" => "string", "x-mcp-header" => "text"}}
    }

    opts =
      ConfigurableServer.init(
        name: "demo",
        version: "1",
        fixture_tools: [
          %{name: "echo", description: "Echo", input_schema: schema, handler: handler}
        ],
        allowed_origins: ["https://console.example"]
      )

    %{opts: opts, schema: schema}
  end

  defp request(method, params, headers \\ %{}) do
    body = %{
      jsonrpc: "2.0",
      id: "request-7",
      method: method,
      params: Map.put(params, "_meta", @meta)
    }

    defaults = %{
      "accept" => "application/json",
      "content-type" => "application/json",
      "mcp-protocol-version" => @revision,
      "mcp-method" => method
    }

    conn = Plug.Test.conn(:post, "/mcp", Jason.encode!(body)) |> assign(:actor, "user")
    Enum.reduce(Map.merge(defaults, headers), conn, fn {k, v}, c -> put_req_header(c, k, v) end)
  end

  defp result(conn, opts) do
    conn = ConfigurableServer.call(conn, opts)
    %{"id" => "request-7"} = decoded = Jason.decode!(conn.resp_body)
    {conn.status, decoded}
  end

  test "a module that returns an empty catalog advertises tools" do
    opts = ConfigurableServer.init(name: "empty", version: "1")
    discovery = ConfigurableServer.call(request("server/discover", %{}), opts)
    assert Jason.decode!(discovery.resp_body)["result"]["capabilities"] == %{"tools" => %{}}
    listing = ConfigurableServer.call(request("tools/list", %{}), opts)
    assert Jason.decode!(listing.resp_body)["result"]["tools"] == []
  end

  test "module initialization rejects duplicate tool names" do
    [echo | _] = McpHouse.Test.ModuleEcho.tools([])

    assert_raise ArgumentError, "duplicate MCP tool name", fn ->
      ConfigurableServer.init(name: "duplicate", version: "1", fixture_tools: [echo, echo])
    end
  end

  test "only an application server module exports the Plug entry points" do
    Code.ensure_loaded!(McpHouse.Server)
    refute function_exported?(McpHouse.Server, :init, 1)
    refute function_exported?(McpHouse.Server, :call, 2)
  end

  test "a server module builds its catalog at init and dispatches validated requests" do
    alias McpHouse.Test.ModuleEcho
    opts = ModuleEcho.init(observer: self(), name: "Override")
    assert_received {:catalog, "Override"}
    list = ModuleEcho.call(request("tools/list", %{}), opts)
    assert [%{"inputSchema" => schema} | _] = Jason.decode!(list.resp_body)["result"]["tools"]

    assert schema == %{
             "type" => "object",
             "properties" => %{"text" => %{"type" => "string"}},
             "required" => ["text"]
           }

    for {argument, error?} <- [{"hello", false}, {9, true}] do
      conn = call(argument) |> assign(:observer, self()) |> ModuleEcho.call(opts)
      assert Map.get(Jason.decode!(conn.resp_body)["result"], "isError", false) == error?
    end

    assert_received {:called, "hello", "user"}
    refute_received {:called, _, _}
    refute_received {:catalog, _}
    assert_raise ArgumentError, ~r/tools/, fn -> ModuleEcho.init(tools: []) end
  end

  test "discovery and listing describe the configured server and schema", %{
    opts: opts,
    schema: schema
  } do
    assert {200,
            %{
              "result" => %{
                "capabilities" => %{"tools" => %{}},
                "supportedVersions" => [@revision],
                "_meta" => %{"io.modelcontextprotocol/serverInfo" => %{"name" => "demo"}}
              }
            }} =
             result(
               request("server/discover", %{}, %{"origin" => "https://console.example"}),
               opts
             )

    assert {200,
            %{"result" => %{"tools" => [%{"inputSchema" => ^schema, "description" => "Echo"}]}}} =
             result(request("tools/list", %{}), opts)
  end

  defp call(text) do
    request("tools/call", %{"name" => "echo", "arguments" => %{"text" => text}}, %{
      "mcp-name" => "echo",
      "mcp-param-text" => to_string(text)
    })
  end

  test "calls the handler once with the caller context, including behind Plug.Parsers", %{
    opts: opts
  } do
    conn = Plug.Parsers.call(call("hi"), Plug.Parsers.init(parsers: [:json], json_decoder: Jason))
    assert {200, %{"result" => %{"content" => [%{"text" => "hi"}]}}} = result(conn, opts)
    assert_received {:called, %{"text" => "hi"}, "user"}
    refute_received {:called, _, _}
  end

  test "separates protocol, schema and tool execution errors", %{opts: opts} do
    assert {404, %{"error" => %{"code" => -32_601}}} = result(request("unknown", %{}), opts)

    assert {400, %{"error" => %{"code" => -32_602}}} =
             result(
               request("tools/call", %{"name" => "unknown"}, %{"mcp-name" => "unknown"}),
               opts
             )

    assert {200, %{"result" => %{"isError" => true}}} = result(call(9), opts)
    refute_received {:called, _, _}

    assert {200, %{"result" => %{"isError" => true, "content" => [%{"text" => "Unavailable"}]}}} =
             result(call("fail"), opts)

    assert {500, %{"error" => %{"code" => -32_603, "message" => "Internal error"}}} =
             result(call("raise"), opts)
  end

  test "rejects routing conflicts before dispatch", %{opts: opts} do
    for key <- ["mcp-protocol-version", "mcp-method", "mcp-name", "mcp-param-text"] do
      assert {400, %{"error" => %{"code" => -32_020}}} =
               result(put_req_header(call("hi"), key, "wrong"), opts)
    end

    refute_received {:called, _, _}
  end

  test "rejects disallowed origin, content-type and accept before dispatch", %{opts: opts} do
    for {header, value, status} <- [
          {"origin", "https://other.example", 403},
          {"content-type", "text/plain", 415},
          {"accept", "text/event-stream", 406},
          {"accept", "application/json;q=0, */*;q=1", 406}
        ] do
      assert %{status: ^status} =
               call("hi") |> put_req_header(header, value) |> ConfigurableServer.call(opts)
    end

    refute_received {:called, _, _}
  end

  test "requires an Accept header and a well formed notification", %{opts: opts} do
    assert %{status: 406} =
             call("hi") |> delete_req_header("accept") |> ConfigurableServer.call(opts)

    body = ~s({"jsonrpc":"2.0","method":"notifications/cancelled","params":[]})
    conn = Plug.Test.conn(:post, "/mcp", body)

    assert %{status: 400} =
             ConfigurableServer.call(%{conn | req_headers: call("hi").req_headers}, opts)
  end

  test "compares decoded header values and integer arguments without loss of precision" do
    schema = %{
      "type" => "object",
      "properties" => %{"count" => %{"type" => "integer", "x-mcp-header" => "count"}}
    }

    opts =
      ConfigurableServer.init(
        name: "demo",
        version: "1",
        fixture_tools: [
          %{
            name: "count",
            description: "Count",
            input_schema: schema,
            handler: fn _, _ -> {:ok, "yes"} end
          }
        ]
      )

    for {count, header} <- [
          {42.0, "42.0"},
          {42, "42.000"},
          {9_007_199_254_740_993, "9007199254740993"}
        ] do
      conn =
        request("tools/call", %{"name" => "count", "arguments" => %{"count" => count}}, %{
          "mcp-name" => "=?base64?Y291bnQ=?=",
          "mcp-param-count" => header
        })

      assert {200, %{"result" => %{"isError" => false}}} = result(conn, opts)
    end
  end

  test "halts the host pipeline and contains non-text handler returns", %{opts: opts} do
    assert %{halted: true, status: 200} = ConfigurableServer.call(call("hi"), opts)

    assert %{halted: true, status: 403} =
             ConfigurableServer.call(put_req_header(call("hi"), "origin", "null"), opts)

    assert {500, %{"error" => %{"code" => -32_603}}} = result(call("bytes"), opts)
  end

  test "error replies retain the adapter state after consuming the body", %{opts: opts} do
    for raw <- ["bad json", "{}"] do
      conn = Plug.Test.conn(:post, "/mcp", raw)
      response = ConfigurableServer.call(%{conn | req_headers: call("hi").req_headers}, opts)
      assert response.status == 400
      assert {:ok, "", _} = read_body(response)
    end
  end

  test "structured success and tool errors include the same JSON as text", %{opts: opts} do
    for {arg, failed, data} <- [
          {"data", false, %{"tenant_key" => "demo"}},
          {"denied", true, %{"error" => %{"code" => "denied"}}}
        ] do
      assert {200,
              %{
                "result" => %{
                  "isError" => ^failed,
                  "content" => [%{"text" => text}],
                  "structuredContent" => ^data
                }
              }} = result(call(arg), opts)

      assert Jason.decode!(text) == data
    end
  end

  test "host access policy filters both listings and calls and preserves tool annotations" do
    owner = self()

    base = %{
      description: "Read a record",
      input_schema: %{"type" => "object"},
      annotations: %{"readOnlyHint" => true},
      handler: fn _, _ ->
        send(owner, :executed)
        {:ok, "done"}
      end
    }

    opts =
      ConfigurableServer.init(
        name: "demo",
        version: "1",
        fixture_tools: [Map.put(base, :name, "public"), Map.put(base, :name, "admin")],
        tool_visible?: fn name, conn -> name == "public" or conn.assigns.actor == "admin" end
      )

    assert {200,
            %{
              "result" => %{
                "tools" => [%{"name" => "public", "annotations" => %{"readOnlyHint" => true}}]
              }
            }} = result(request("tools/list", %{}), opts)

    conn = request("tools/call", %{"name" => "admin"}, %{"mcp-name" => "admin"})
    assert {400, %{"error" => %{"code" => -32_602}}} = result(conn, opts)
    refute_received :executed

    assert {200, %{"result" => %{"isError" => false}}} =
             result(assign(conn, :actor, "admin"), opts)

    assert_received :executed
  end

  test "rejects malformed optional client identity before invoking a tool", %{opts: opts} do
    for identity <- ["private", %{"name" => 1}, %{"name" => "x"}] do
      conn = call("hi")
      {:ok, raw, conn} = read_body(conn)
      parsed = Jason.decode!(raw)
      bad = put_in(parsed, ["params", "_meta", "io.modelcontextprotocol/clientInfo"], identity)
      assert {400, %{"error" => %{"code" => -32_602}}} = result(%{conn | body_params: bad}, opts)
    end

    refute_received {:called, _, _}
  end

  defmodule OvershootingAdapter do
    def read_req_body(state, _opts), do: {:ok, state.req_body, %{state | req_body: ""}}
    defdelegate send_resp(state, status, headers, body), to: Plug.Adapters.Test.Conn
  end

  test "enforces its exact raw byte limit even when an adapter overshoots", %{opts: opts} do
    headers = call("hi").req_headers

    for {size, expected} <- [{1_048_576, 400}, {1_048_577, 413}] do
      conn = Plug.Test.conn(:post, "/mcp", String.duplicate(" ", size))
      {_, state} = conn.adapter

      response =
        ConfigurableServer.call(
          %{conn | req_headers: headers, adapter: {OvershootingAdapter, state}},
          opts
        )

      assert response.status == expected
    end
  end
end
