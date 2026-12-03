# Changelog

## Unreleased

### Added

- Serve MCP tools from a Plug or Phoenix router with schema validation and per-request tool visibility.
- Serve `2026-07-28` requests by default. To continue accepting legacy clients, include `2025-11-25` or `2025-06-18` alongside the modern revision in `:protocol_versions`. Hosts can bind handshake sessions to authenticated users.
- Connect to MCP servers from Elixir over Streamable HTTP or optional stdio to call tools, read resources, fetch prompts, and request completions.
- Connect to protected HTTP endpoints with bearer tokens or OAuth. Track progress, cancel tool calls, subscribe to changes, and handle requests for user input.

### Changed

- `bin/release` requires committed release notes and stops if `CHANGELOG.md` still has an `Unreleased` section.
