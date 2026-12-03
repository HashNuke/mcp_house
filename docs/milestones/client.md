# Client milestone — call a Python MCP tool from Elixir

An Elixir application given an MCP URL can discover a server, list its tools and
call `echo` over Streamable HTTP. Use the official Python SDK v2.3.0 as the
server and target MCP revision `2026-07-28`. The client can be developed before
the Elixir Plug server exists. [Transport specification](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports)

## Start with the reference exchange

1. In the local checkout `vendor/mcp-python-sdk` at tag `v2.3.0`, use the
   upstream echo example. From its root, run
   `uv run --locked python -c 'from examples.mcpserver.simple_echo import mcp; mcp.run(transport="streamable-http", json_response=True)'`.
   The endpoint defaults to `http://127.0.0.1:8000/mcp`. [Echo source](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/examples/mcpserver/simple_echo.py)
2. Use the Python SDK client once to capture a known-good discovery, tool
   listing and tool call. Keep the method, request metadata, mirrored headers
   and result shape as test fixtures. Compare IDs by correlation and ignore
   incidental details such as header order. [Reference HTTP handler](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/src/mcp/server/_streamable_http_modern.py)
3. Write a failing ExUnit acceptance test that exercises the proposed public
   Elixir API against that Python process. Assert that the listing includes
   `echo` with a required string argument named `text`, then call it with
   `%{"text" => "hello from Elixir"}` and assert the returned text matches.

## Build toward that test

- **Discover.** Test the first outbound POST using a local Plug fixture. Use
  Jason to encode a JSON-RPC request and an HTTP client to send it. Implement
  `server/discover` with per-request metadata and the required HTTP headers.
  Return an actionable error if the server advertises no supported revision.
- **List and call.** Drive each operation through the public API with ExUnit.
  Preserve input schemas, pagination cursors and typed result content. Test a
  tool-reported failure separately from a JSON-RPC error and a network timeout.
- **Handle streamed replies.** Repeat the tool call with the Python server in
  SSE response mode. Feed split events into the decoder in unit tests, then
  verify the live result. Closing or timing out an incomplete stream must
  release the connection without repeating a potentially side-effecting call.

## Completion check

Provide one documented command that starts the pinned peer on a free loopback
port, waits for readiness, runs the acceptance test in both response modes, and
stops the peer on success or failure. Show the same public calls in an ordinary
Elixir app, usable from a Phoenix context. Run `mix lint` and `mix test`.
Track stdio as a later milestone.

## Progress

- The pinned Python peer and its own client now verify discovery, listing and
  echo before ExUnit runs. The SDK can return JSON in SSE mode when the tool
  finishes immediately. The fixture emits a progress notification to exercise
  the SSE path. ExUnit asserts the Python server's actual response content
  type for both the reference call and the Elixir call. Removing the Elixir
  call's progress token makes the SSE assertion fail with a JSON response.
- Both live ExUnit acceptance tests reproduced the missing client API before
  implementation.
- `McpHouse.Client.connect/2`, `list_tools/2`, and `call_tool/4` now pass
  the acceptance tests. The client preserves tool schemas, content, and
  pagination cursors. It reads the server identity from the discovery result's
  `_meta` and uses Mint to close the connection on completion or timeout.
- The Python peer captures the reference client's request body, mirrored
  headers, and response. The ExUnit transport tests adapt the SDK cases for
  per-message metadata, cancellation by closing the POST, and incomplete SSE
  responses. Local Plug tests exercise those behaviors independently of Python.
  [Python client transport tests](https://github.com/modelcontextprotocol/python-sdk/blob/v2.3.0/tests/client/test_streamable_http.py)
- The README shows the same API calls for plain Elixir and Phoenix contexts.
  The interoperability suite covers JSON and SSE responses on Streamable
  HTTP for both `2026-07-28` and `2025-11-25`.

## 2025-11-25 compatibility

Automatic negotiation tries modern discovery first and falls back when the
peer rejects the discovery method or advertises the older revision. Set
`:protocol_version` to `"2025-11-25"` to send `initialize` as the first request.
The client sends `notifications/initialized`, carries the negotiated protocol
version and any session ID on subsequent requests, and supports explicit
session termination via `Client.close/1`. The pinned Python peer exercises the
full tool workflow and session termination in both response modes.
[Lifecycle specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) · [Transport specification](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

The client now supports optional stdio and can resume 2025-11-25 SSE
streams over Streamable HTTP. See the [usage guide](../../README.md) for the current APIs.
The separate HTTP+SSE transport from 2024-11-05 is outside this milestone.

## Run the interoperability suite

From the McpHouse root, clone the pinned SDK once and use `uv` to install its dependencies.

```sh
git clone --branch v2.3.0 https://github.com/modelcontextprotocol/python-sdk.git vendor/mcp-python-sdk
uv sync --project vendor/mcp-python-sdk --locked --no-dev --python 3.13 && mix test --include python
```

The acceptance tests launch the Python peer on an OS-assigned loopback port
for each mode, wait for the reference client to finish its checks, then use
that endpoint from Elixir. When the test process exits, its port closes the
peer's stdin and the Python process shuts down. Set `MCP_PYTHON_SDK_PATH` to
use an SDK checkout at another location. Run `mix test` for the Elixir-only
suite and `mix lint` for formatting and Credo.
