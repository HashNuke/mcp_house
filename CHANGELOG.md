# Changelog

## Unreleased

### Added

- Protect an MCP mount with a host bearer-token verifier, publish path-specific OAuth resource metadata, and identify missing permissions with a Bearer challenge.

- Serve paginated resources, URI templates, and prompts from Plug and Phoenix mounts. Host callbacks can authorize individual reads and renders, return text or binary content, and render prompts with required arguments. Execution telemetry identifies each catalog operation.

### Fixed

- HTTP-only applications can compile McpHouse without warnings about the optional stdio dependency `erlexec`.

## 0.1.0 - 2026-12-03

### Added

- Serve MCP tools from a Plug or Phoenix router with schema validation and per-request tool visibility.
- Serve `2026-07-28` requests by default. Opt into any of `2025-11-25`, `2025-06-18`, `2025-03-26`, and `2024-11-05` per mount with `:protocol_versions`. The 2024 revision uses HTTP+SSE. Hosts can bind handshake sessions to authenticated users.
- Connect to MCP servers from Elixir using all five revisions over HTTP or optional stdio to call tools, read resources, fetch prompts, and request completions.
- Connect to protected HTTP endpoints with bearer tokens or OAuth. Track progress, cancel tool calls, subscribe to changes, and handle requests for user input. Handshake-era Streamable HTTP notification listeners reopen interrupted GET streams with current credentials and the latest event ID when available.

### Changed

- `bin/release` requires committed release notes and stops if `CHANGELOG.md` still has an `Unreleased` section.
