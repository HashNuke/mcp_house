# Changelog

## Unreleased

### Added

- Serve MCP tools from a Plug or Phoenix router with schema validation and per-request tool visibility.
- Accept `2026-07-28` requests and `2025-11-25` and `2025-06-18` handshakes by default. Hosts can restrict revisions per mount and bind handshake sessions to authenticated users.
- Connect to MCP servers from Elixir over Streamable HTTP or optional stdio to call tools, read resources, fetch prompts, and request completions.
- Connect to protected HTTP endpoints with bearer tokens or OAuth. Track progress, cancel tool calls, subscribe to changes, and handle requests for user input.

### Changed

- `bin/release` requires committed release notes and stops if `CHANGELOG.md` still has an `Unreleased` section.
