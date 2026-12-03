# Project overview

This project is an Elixir library for building Model Context Protocol (MCP)
servers and clients. Build it on top of Plug and keep integration simple for
other Elixir applications, including Phoenix apps.

Keep project milestones, labnotes, and internal design documents in
`~/notes/mcp_house` in the shared notes repository.

## Protocol compatibility

When adding support for an MCP revision, first identify the latest published
revision date from the official MCP specification. Substitute that date for
`<latest-version>` in
`https://modelcontextprotocol.io/specification/<latest-version>/basic/versioning`
and consult its **Terminology** section to determine which revisions are
legacy. Enable only supported non-legacy
revisions by default on Streamable HTTP server mounts. Keep supported legacy
revisions available through explicit `:protocol_versions` configuration.
Test both the default mount and legacy opt-in. When the default changes,
update the README and changelog with the configuration existing hosts need.

## Python SDK interoperability

For every MCP client or server feature and every new protocol revision, use
the official Python MCP SDK as the reference implementation and a live test
peer. Run `bin/setup-tests` to prepare the pinned SDK checkout and its test
dependencies. The checkout defaults to `vendor/mcp-python-sdk`.

| Elixir module | Verify expected behavior | Exercise the feature end to end |
| --- | --- | --- |
| `McpHouse.Client` | Use the Python SDK's client tests to identify the relevant cases and verify that the Elixir client satisfies their protocol assertions. | Connect the Elixir client to a Python SDK server and exercise the feature or revision. |
| `McpHouse.Server` | Use the Python SDK's server tests to identify the relevant cases and verify that the Elixir server satisfies their protocol assertions. | Connect a Python SDK client to the mounted Elixir Plug and exercise the feature or revision. |

Run applicable upstream tests against the Elixir implementation where the test
harness allows it. For tests coupled to Python internals, cover the same
observable behavior in ExUnit. Extend the interoperability tests for the
changed behavior and run them with
`mix test --include python --include python_server_contract`.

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

## Changelog

Every new feature needs an entry in the root `CHANGELOG.md`. Add a bullet
under `## Unreleased` in `### Added`. For changes to existing behavior, fixes,
or removals that affect users, use `### Changed`, `### Fixed`, or `### Removed`
as appropriate. Create a heading when it has an entry. Describe what callers
can now do or what they need to change. When refining an unreleased feature,
update its existing bullet so readers get one accurate description.

Stage `CHANGELOG.md` alongside the feature's code, tests, and docs. Review
the entry with `git diff --cached -- CHANGELOG.md` and include it in the same
commit as the feature.

When preparing a release, rename `## Unreleased` to `## X.Y.Z - YYYY-MM-DD`
using the version in `mix.exs` and the release date. Commit the changelog with
the release preparation (including any version bump) before running
`bin/release`. The script rejects even an empty `## Unreleased` section.
Create a fresh `## Unreleased` above the latest release with the first
user-facing change after the tag.

## Implementation review

Have both Astra at xhigh reasoning effort and Claude Opus 5.5 review every
implementation. Address their findings and report any unavailable review.
