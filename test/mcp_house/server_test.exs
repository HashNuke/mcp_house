defmodule McpHouse.ServerTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Server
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
      Server.init(
        name: "demo",
        version: "1",
        tools: [%{name: "echo", description: "Echo", input_schema: schema, handler: handler}],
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
    conn = Server.call(conn, opts)
    %{"id" => "request-7"} = decoded = Jason.decode!(conn.resp_body)
    {conn.status, decoded}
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
      assert %{status: ^status} = call("hi") |> put_req_header(header, value) |> Server.call(opts)
    end

    refute_received {:called, _, _}
  end
end
