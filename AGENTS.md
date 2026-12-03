# Project overview

This project is an Elixir library for building Model Context Protocol (MCP)
servers and clients. Build it on top of Plug and keep integration simple for
other Elixir applications, including Phoenix apps.

Keep project milestones, labnotes, and internal design documents in
`~/notes/mcp_house` in the shared notes repository.

## Development workflow

Use test-driven development for every implementation or behavior change. Write an
ExUnit test for the expected behavior first and run it to see it fail for the
intended reason. For a bug fix, reproduce the bug in that test. Make the smallest
change that passes, then refactor with the tests green. For behavior-preserving
changes, establish coverage of the existing behavior before editing.

Run `mix lint` (formatter check and strict Credo) and `mix test` before finishing
a change.
