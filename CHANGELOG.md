# Changelog

## 0.6.0 - 2026-12-10

### Added

- Describe tool parameters with typed field helpers or supply a complete JSON Schema to `tool/2`.

- Streamable HTTP clients can reject ordinary credentials before DNS with `request_headers_phase: :before_dns` and check admission for each wire attempt, including retirement, before DNS or dialing with `:prepare_request`. The final cleanup header provider can still claim its grant immediately before the write.

- Mounts can pass process-local context to handler and session-store workers with `:handler_context`. Workers inherit the request's Logger metadata.

### Changed

- Breaking change: define each server with `use McpHouse.Server` and mount the application module. Return tool definitions from its `tools/1` callback. Resource-only and prompt-only servers may omit this callback.

- Session store calls now have a 5,000 ms deadline. Configure `:store_timeout` under `:sessions` to change it or pass `:infinity`. A timeout returns HTTP 503. Adapters can implement `open/7`, `admit/7` and `close/6` to honor a finite timeout directly when no context hooks are configured.
- Completed asynchronous operations retain uncollected results for 60 seconds. Set `:result_ttl` when starting a tool call, listener or subscription to change retention. Invalid durations return `{:error, :invalid_stream_options}` for listeners and subscriptions and return `{:error, :invalid_result_ttl}` through `await/2` for tool calls, before any request is sent.
- Incoming stdio lines default to a 16 MiB cap. Set `limits: [response_bytes: bytes]` when connecting to accommodate larger messages.

### Fixed

- HTTP clients reuse eligible keep-alive connections in on-demand, per-client, per-origin pools and close idle connections after `:keepalive_timeout` (default 2,000 ms).
- HTTP reads that complete after their deadline return a timeout. A session ID received during a late initialize response is still used for cleanup.
- Cancelling an active legacy HTTP tool call reports cancellation consistently when the peer sends its cancellation reply while the notification is in flight.
- The stdio client assembles fragmented lines without rescanning accumulated data.
- Long-lived SSE clients use a 128 KiB receive buffer to reduce memory per idle stream.
- Legacy HTTP+SSE mounts release disconnected streams and sessions on a failed chunk write, usually within about two keepalive intervals. Set `:legacy_sse_keepalive` in milliseconds to change the 5,000 ms default.

## 0.5.0 - 2026-12-03

### Added

- Open an owner-bound 2025 Streamable HTTP session stream with `Client.open_session_stream/2`, including on tools-only servers. Set DNS, TCP/TLS connect and stream header timeouts inside the operation budget, and compose destination checks with the default public address predicate.
- Bound individual tool listings and session DELETEs and pass a one-use grant to the configured cleanup provider with `Client.close/2`. Custom credential headers can carry horizontal tabs and noncolliding MCP extension names within the configured aggregate byte limit.

- Protect an MCP mount with a host bearer-token verifier, publish path-specific OAuth resource metadata, and identify missing permissions with a Bearer challenge.

- Serve paginated resources, URI templates, and prompts from Plug and Phoenix mounts. Host callbacks can authorize individual reads and renders, return text or binary content, and render prompts with required arguments. Execution telemetry identifies each catalog operation.

### Fixed

- The default MCP client identity reports the installed package version during connection and OAuth discovery.
- HTTP-only applications can compile McpHouse without warnings about the optional stdio dependency `erlexec`.

## 0.1.0 - 2026-12-03

### Added

- Serve MCP tools from a Plug or Phoenix router with schema validation and per-request tool visibility.
- Serve `2026-07-28` requests by default. Opt into any of `2025-11-25`, `2025-06-18`, `2025-03-26`, and `2024-11-05` per mount with `:protocol_versions`. The 2024 revision uses HTTP+SSE. Hosts can bind handshake sessions to authenticated users.
- Connect to MCP servers from Elixir using all five revisions over HTTP or optional stdio to call tools, read resources, fetch prompts, and request completions.
- Connect to protected HTTP endpoints with bearer tokens or OAuth. Track progress, cancel tool calls, subscribe to changes, and handle requests for user input. Handshake-era Streamable HTTP notification listeners reopen interrupted GET streams with current credentials and the latest event ID when available.

### Changed

- `bin/release` requires committed release notes and stops if `CHANGELOG.md` still has an `Unreleased` section.
