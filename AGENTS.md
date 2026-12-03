# Project overview

This project is an Elixir library for building Model Context Protocol (MCP)
servers and clients. Build it on top of Plug and keep integration simple for
other Elixir applications, including Phoenix apps.

Keep project milestones, labnotes, and internal design documents in
`~/notes/mcp_house` in the shared notes repository.

## Protocol compatibility

Enable every supported Streamable HTTP server revision by default. When adding a
revision, preserve the existing revisions and the host's ability to restrict a
mount with `:protocol_versions`. Keep tests for each default revision and for
explicit restrictions. If a concrete security issue requires disabling an older
revision, document the affected configurations, rationale, and migration path.

## Development workflow

Use test-driven development for every implementation or behavior change. Write an
ExUnit test for the expected behavior first and run it to see it fail for the
intended reason. For a bug fix, reproduce the bug in that test. Make the smallest
change that passes, then refactor with the tests green. For behavior-preserving
changes, establish coverage of the existing behavior before editing.

Run `mix lint` (formatter check and strict Credo) and `mix test` before finishing
a change.

When support for a specific protocol version is added, the version support in the readme has to be updated.

When adding any publicly callable modules/functions, also ensure to add docs and doctests to the code.
