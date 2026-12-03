# Changelog

## Unreleased

### Added

- Streamable HTTP clients can reject ordinary credentials before DNS with `request_headers_phase: :before_dns` and check admission for each wire attempt, including retirement, before DNS or dialing with `:prepare_request`. The final cleanup header provider can still claim its grant immediately before the write.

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
