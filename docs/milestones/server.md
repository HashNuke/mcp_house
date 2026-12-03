# Server milestone — expose an Elixir tool through Plug

A host app mounts McpHouse at `/mcp` and registers one Elixir function as an
`echo` tool. The official Python SDK v2.3.0 client discovers and calls it over
a real HTTP connection using revision `2026-07-28`. This milestone can ship
independently of the Elixir client. [Transport specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports)

## Start with the reference client

Use the local checkout `vendor/mcp-python-sdk` at tag `v2.3.0`. Read
`src/mcp/client/_probe.py` alongside the client implementation. Its automatic
discovery probe can fall back to a legacy handshake, so the acceptance test
should record the negotiated revision and assert that discovery succeeded on
the intended path. [Discovery probe](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/src/mcp/client/_probe.py) · [Client source](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/src/mcp/client/client.py)

Start with a failing integration test. Start a test-only HTTP listener with
the Plug mounted at `/mcp`, pass its URL to a Python process using the pinned
SDK, and have ExUnit assert the process exits successfully. The core Python
assertions inside the async test are:

```python
from mcp import Client

async with Client(url) as client:
    listing = await client.list_tools()
    echo = next(tool for tool in listing.tools if tool.name == "echo")
    assert echo.input_schema["properties"]["text"]["type"] == "string"
    result = await client.call_tool("echo", {"text": "hello from Python"})
    assert not result.is_error
    assert result.content[0].text == "hello from Python"
```

## Build toward that test

- **Discovery through Plug.** Use `Plug.Test` to POST a discovery request.
  Return the server identity, supported revision and tools capability as JSON.
  Test content negotiation, origin validation and rejection of conflicting
  header and body metadata before dispatching to any handler. [Reference server tests](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/tests/server/test_streamable_http_modern.py)
- **Register and dispatch one tool.** Have the host supply the name, description,
  input schema and handler as Plug configuration. Test that `tools/list` exposes
  that schema and `tools/call` invokes the handler once with validated arguments.
  Preserve the JSON-RPC request ID. Test unknown methods, invalid arguments and
  handler failures, including the distinction between protocol and tool errors.
- **Mount in a host.** Exercise the Plug behind a router prefix on the live
  listener. Document a Phoenix router `forward` example and a plain Plug mount
  using the same handler. Let the host own its listener and supervision tree.

## Completion check

From a clean checkout, one documented command runs the Python client against
the Elixir endpoint, checks discovery, listing and the exact echo result, and
shuts down the listener. Run `mix lint` and `mix test`. JSON responses are
sufficient for this first tool. Add streaming tools, resources and prompts in
separate milestones as their public APIs and acceptance tests are defined.

## Completion record

Completed on 2026-12-03. Run `scripts/verify-server` from a clean checkout.
The pinned client's automatic probe negotiated `2026-07-28` and observed
the configured server identity, echo schema and exact echo text. A second
tool exercised a Unicode routing header and a structured JSON result.

The same command runs 29 selected cases from the SDK's
`tests/server/test_streamable_http_modern.py` against a live Elixir listener.
Only the upstream HTTP client factory is replaced. The test bodies and
assertions come from the pinned SDK checkout. The full Python server suite
also passed against its own Python implementation (1,366 tests).

The Plug and Phoenix mount examples are in the [README](../../README.md#serve-an-mcp-tool).
Both implementation checkpoints received GPT Astra xhigh review.
