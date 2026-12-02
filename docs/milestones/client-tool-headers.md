# Client milestone — mirror tool arguments into HTTP headers

A tool listed by a `2026-07-28` server can annotate an input property with
`x-mcp-header`. For Streamable HTTP, McpHouse must mirror the corresponding
argument into the named `Mcp-Param-*` header while preserving the original
JSON argument. [Python SDK header parameters](https://py.sdk.modelcontextprotocol.io/advanced/header-parameters/)

## Checkpoints

1. Write tests for annotation validation and wire encoding. Follow the
   reference rules for property paths, case-insensitive duplicate names,
   scalar values and base64 wrapping. Exclude tools with invalid annotations
   from modern listings. Preserve pagination and leave `2025-11-25` listings
   unchanged.
2. Connect the implementation to `McpHouse.Client.call_tool/4`. Accept a
   previously listed tool definition so the first request can carry the right
   headers. After a modern `HEADER_MISMATCH` rejection, look up the tool
   across cursor pages and retry once if the refreshed definition changes the
   headers. Preserve the original error if refresh fails. Leave timeouts and
   other failures untouched. The client remains an immutable value.
3. Exercise the pinned Python SDK server with a real annotated tool. Verify
   that the Python server accepts the mirrored values over JSON and SSE on
   `2026-07-28`, and that the same tool remains usable on `2025-11-25`.
   Inspect the actual request headers and body. Run `mix lint`, `mix test`,
   and `mix test --include python`.

Review each checkpoint with Astra at xhigh before committing it.

## Verification

- ExUnit covers nested property paths, invalid annotation locations and types,
  duplicate names, omitted null values, base64 wrapping, and the safe integer
  range. The public listing keeps the server's cursor and omits invalid tools.
- Recovery tests cover repeated cursors, unchanged headers, and a second
  mismatch. Both attempts use the same encoded JSON arguments.
- The Python SDK `v2.3.0` server accepts the annotated call in JSON and SSE
  modes. The fixture records the `Mcp-Param-*` headers and JSON arguments.
  It confirms the initial mismatch for a call by name and its corrected retry on
  `2026-07-28`, and confirms the tool works on `2025-11-25` without custom
  headers. [Reference verification command](client.md#run-the-interoperability-suite)
