# McpHouse

Plug-based [Model Context Protocol](https://modelcontextprotocol.io) servers and
clients for Elixir.

McpHouse is meant to drop into any Plug application, including Phoenix,
so a project can expose MCP servers and talk to MCP servers.

> Status: the Streamable HTTP client is available for MCP revisions 2026-07-28 and 2025-11-25.

## Installation

```elixir
def deps do
  [
    {:mcp_house, "~> 0.1.0"}
  ]
end
```

## Call an MCP tool

Use the client from an Elixir application or a Phoenix context. Give it the
server's MCP endpoint and pass tool arguments as a map.

```elixir
alias McpHouse.Client

with {:ok, client} <- Client.connect("http://127.0.0.1:8000/mcp"),
     {:ok, %{"tools" => tools}} <- Client.list_tools(client),
     {:ok, result} <- Client.call_tool(client, "echo", %{"text" => "hello"}) do
  {:ok, tools, result}
end
```

The client accepts JSON and SSE replies over Streamable HTTP. A tool execution
error is reported in the result's `"isError"` field. A JSON-RPC error returns
`{:error, {:rpc, error}}`. See the [client milestone](docs/milestones/client.md)
for the Python interoperability suite.

The client defaults to automatic negotiation. To start directly with the
2025-11-25 handshake, use
`Client.connect(url, protocol_version: "2025-11-25")`. When finished, call
`Client.close(client)` to release a server-assigned session. If a session
expires, the client returns `{:error, :session_expired}`. Call `connect/2`
again to open a new session.

### Tools with HTTP header parameters

For a tool that declares `x-mcp-header` on an argument, pass its definition
from `list_tools/2` as the second argument to `call_tool/4`. McpHouse mirrors
the annotated values into `Mcp-Param-*` headers on `2026-07-28`.

```elixir
with {:ok, %{"tools" => tools}} <- Client.list_tools(client),
     %{} = tool <- Enum.find(tools, &(&1["name"] == "routed_echo")) do
  Client.call_tool(client, tool, %{"region" => "west", "limit" => 12, "enabled" => true})
end
```

Calls by name still work. If the server rejects a modern call with a header
mismatch, McpHouse refreshes the tool definition and retries once when the
headers change. See the [tool header milestone](docs/milestones/client-tool-headers.md)
for the interoperability checks.
