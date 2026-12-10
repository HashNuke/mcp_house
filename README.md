# mcp_house – MCP servers and clients for Elixir

[![CI](https://img.shields.io/github/actions/workflow/status/HashNuke/mcp_house/ci.yml?branch=main&label=CI)](https://github.com/HashNuke/mcp_house/actions/workflows/ci.yml)
[![Elixir 1.17+](https://img.shields.io/badge/Elixir-1.17%2B-4B275F.svg)](https://github.com/HashNuke/mcp_house/blob/main/mix.exs)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/HashNuke/mcp_house/blob/main/LICENSE)

Turn functions in your Elixir app into tools that AI clients can call through the Model Context Protocol (MCP). McpHouse also gives your app a client for other MCP servers.

- **Serve tools, resources, and prompts from your existing router.** Mount one Plug in Phoenix or Plug.Router. Each handler receives validated arguments and the authenticated connection. [Serve a tool](#serve-an-mcp-tool)
- **Use remote and local tools.** Connect to a server over HTTP or launch a local process over stdio. The same client can read resources, fetch prompts, and request completions. [Call a tool](#call-an-mcp-tool)
- **Keep session storage in your application.** Start stateless, use the built-in memory store, or supply your own adapter to share sessions across nodes. [Configure sessions](#handshake-era-clients-and-session-storage)
- **Bound tool execution.** Set a deadline per mount or tool and track outcomes with telemetry. Request logging is opt-in. [Configure deadlines and telemetry](#handler-deadlines-and-telemetry)

## MCP protocol support

The HTTP server enables only `2026-07-28` by default. To accept a legacy revision, include it in the mount’s `:protocol_versions` list.

| Protocol version | Server | Client | New features |
| --- | :---: | :---: | --- |
| [2026-07-28](https://modelcontextprotocol.io/specification/2026-07-28/changelog) | ✅ | ✅ | • Stateless requests<br>• `server/discover`<br>• HTTP routing headers |
| [2025-11-25](https://modelcontextprotocol.io/specification/2025-11-25/changelog) | ✅ | ✅ | • OpenID Connect discovery<br>• SSE polling |
| [2025-06-18](https://modelcontextprotocol.io/specification/2025-06-18/changelog) | ✅ | ✅ | • Structured tool output<br>• `MCP-Protocol-Version` header |
| [2025-03-26](https://modelcontextprotocol.io/specification/2025-03-26/basic/transports) | ✅ | ✅ | Streamable HTTP and JSON-RPC batches |
| [2024-11-05](https://modelcontextprotocol.io/specification/2024-11-05/basic/transports) | ✅ | ✅ | HTTP+SSE with separate stream and message endpoints |

## Installation

```elixir
def deps do
  [
    {:mcp_house, "~> 0.6.0"}
  ]
end
```

## Serve an MCP tool

Define the catalog and its handlers in a server module. The router mounts that module directly.

~~~elixir
defmodule MyApp.MCP do
  use McpHouse.Server, name: "MyApp", version: "1.0"

  @impl McpHouse.Server
  def tools(_mount_opts) do
    [
      tool("echo",
        description: "Return the supplied text",
        params: [text: string(required: true)],
        handler: &__MODULE__.echo/2
      )
    ]
  end

  def echo(%{"text" => text}, _conn), do: {:ok, text}
end
~~~

In Plug.Router, forward directly. Its compiled route holds the prepared catalog.

~~~elixir
defmodule MyApp.Router do
  use Plug.Router
  plug :match
  plug :dispatch
  forward "/mcp", to: MyApp.MCP
end
~~~

Phoenix's `forward "/mcp", MyApp.MCP` initializes its target on every request.
To prepare the catalog once, mount a compiled Plug pipeline in the authenticated scope:

~~~elixir
defmodule MyApp.MCPMount do
  use Plug.Builder
  plug MyApp.MCP
end

# In the Phoenix router
scope "/" do
  pipe_through :api
  forward "/mcp", MyApp.MCPMount
end
~~~

Compile-time mounts evaluate configuration when the router or pipeline compiles and
require external function captures such as `&__MODULE__.echo/2`.

`tools/1` runs once per Plug initialization. It receives module defaults merged with
mount options, so two mounts can use different configuration. Use
`McpHouse.Server.Tools` for scalar and array fields, or pass a complete JSON
object schema with `:input_schema`. An existing generated catalog can return its
definition maps directly from `tools/1`. On upgrading to 0.6.0, define your
own server module, move the catalog into its `tools/1` callback, and point
the router at that module. Configure authentication and request-time tool
visibility on the mount or module.

- **Access control.** Authenticate in the host pipeline before forwarding. Use `:tool_visible?` with the tool name and connection to filter both listings and direct calls. Check resource-specific permissions in the handler.
- **Tool results.** Return `{:ok, value}` or `{:error, user_facing_value}` with UTF-8 text or a JSON object. Clients receive objects as both `structuredContent` and JSON text. Add hints such as `"readOnlyHint"` in the tool’s `:annotations` map.
- **HTTP limits.** Add each allowed browser origin to `:allowed_origins`. The server caps bodies it reads at 1 MiB. If `Plug.Parsers` reads the body first, set the limit there.

## Call an MCP tool

Use the client from an Elixir application or a Phoenix context. Give it the
server's MCP endpoint and pass tool arguments as a map.

```elixir
alias McpHouse.Client

with {:ok, client} <- Client.connect("http://127.0.0.1:8000/mcp"),
     {:ok, %{"tools" => tools}} <- Client.list_tools(client),
     {:ok, result} <- Client.call_tool(client, "echo", %{"text" => "hello"}) do
  {:ok, tools, result}
end
```

The client accepts JSON and SSE replies over Streamable HTTP. A tool execution
error is reported in the result's `"isError"` field. A JSON-RPC error returns
`{:error, {:rpc, error}}`. Run `bin/setup-tests` and then `mix test --include python` to exercise the
client against the Python SDK.

The client defaults to automatic negotiation. To start directly with the
2025-11-25 handshake, use
`Client.connect(url, protocol_version: "2025-11-25")`. When finished, call
`Client.close(client)` to release a server-assigned session. If a session
expires, the client returns `{:error, :session_expired}`. Call `connect/2`
again to open a new session.

## Serve a resource and a prompt

A server module can expose resources and prompts on the same mount. Omit
`tools/1` for a server that only serves resources and prompts. Resource
handlers receive the concrete URI and the authenticated connection. Prompt
handlers receive string-keyed arguments and the connection.

```elixir
defmodule MyApp.Library do
  import McpHouse.Server.Definitions

  use McpHouse.Server,
    name: "Library",
    version: "1",
    resources: [resource("memo://welcome", name: "welcome", handler: &__MODULE__.read/2)],
    prompts: [
      prompt("greet",
        arguments: [%{name: "name", required: true}],
        handler: &__MODULE__.greet/2
      )
    ]

  def read("memo://welcome", _conn), do: {:ok, {:text, "Welcome to the library."}}

  def greet(%{"name" => name}, _conn) do
    {:ok, [%{role: "user", content: %{type: "text", text: "Please greet #{name}."}}]}
  end
end
```

Return `{:ok, {:blob, bytes}}` for binary content. For URI templates, supply
`:resource_templates` with identifiers such as `memo://items/{id}`. The host
resolves the URI. Set `:resource_visible?` and `:prompt_visible?` to authorize
both discovery and direct access using the connection. Set `:page_size` to
limit each listing and pass the server's `nextCursor` to get the next page.
Plain definition maps and the macros share the same mount API.

## Server configuration

### Handshake-era clients and session storage

To serve all five revisions, add the following option to the mount.

```elixir
protocol_versions: ~w(2026-07-28 2025-11-25 2025-06-18 2025-03-26 2024-11-05)
```

During `initialize`, the server accepts an enabled handshake revision or offers
the first enabled handshake revision for the transport. Session storage is optional.

For `2024-11-05`, point the client at the mount URL (for example,
`Client.connect(url, protocol_version: "2024-11-05")`). A GET opens the SSE
stream and advertises the POST URL under the mount, such as
`/mcp/messages?session_id=…`. Forward both paths to the Plug. In a multi-node
deployment, route the POSTs to the node holding the stream. Closing the
client closes its stream. The mount releases its stream registration and session
when a chunk write fails. The first write after peer close can still succeed,
so idle cleanup usually takes up to about two keepalive intervals. Configure
the interval with `:legacy_sse_keepalive` in positive milliseconds (default 5,000).
The stdio client also accepts all five revisions.

Legacy clients carry the method and tool arguments in the JSON body. If your
upstream access policy relies on modern routing headers, keep the mount on
`2026-07-28`.

To protect a dedicated MCP pipeline, insert the authorization Plug before the
MCP server. Route both `/mcp` and `/.well-known/oauth-protected-resource/mcp`
to this pipeline. For cross-origin browser clients, handle CORS and preflights
before authorization and expose the `WWW-Authenticate` response header. Use
the public resource URL from host configuration.

~~~elixir
plug McpHouse.Server.Authorization,
  resource: "https://mcp.example/mcp",
  authorization_servers: ["https://auth.example"],
  scopes_supported: ["tools:read"],
  verify: &MyApp.MCPIdentity.verify/2
~~~

For example, a catalog client that calls the server without a token receives a
401 with the metadata URL. A token issued for this server with inadequate
permissions can receive a 403 naming the required scope. Your verifier checks
the token issuer, audience, expiry and permissions and returns
`{:ok, principal}`, `:invalid_token` or `{:insufficient_scope, ["tools:read"]}`.
Use `conn.assigns.mcp_principal` in handlers and session identity callbacks.

To bind handshake sessions (including legacy SSE streams) to authenticated
users, configure a session store and return a stable, nonempty string from
the principal callback.

~~~elixir
defmodule MyApp.MCPIdentity do
  def principal(conn), do: conn.assigns[:mcp_principal]
end

# Merge these options into the existing MCP mount options.
[
  protocol_versions: ["2026-07-28", "2025-11-25", "2025-06-18"],
  sessions: [
    namespace: "public-catalog",
    principal: &MyApp.MCPIdentity.principal/1,
    store: {McpHouse.Server.SessionStore.Memory, MyApp.MCPSessions}
  ]
]
~~~

- **Supervision and routing.** Start `{McpHouse.Server.SessionStore.Memory, name: MyApp.MCPSessions}` in your supervision tree. It stores sessions on one BEAM node until restart. Use sticky routing or supply a shared adapter.
- **Session scope.** Each handshake session gets an opaque ID. Omitting `:sessions` keeps Streamable HTTP handshakes stateless. To require a session for every tool call, enable only handshake revisions.
- **Identity.** Authenticate every request upstream. Return a stable, nonempty binary from the principal callback, such as a grant ID or an unambiguous issuer and subject pair. Give each mount its own namespace when sharing a backend.
- **Expiry.** Idle sessions expire after 30 minutes and all sessions expire after 24 hours by default. Set `:idle_timeout` and `:max_lifetime` in milliseconds to change either limit. The memory store checks expiry on access and sweeps every 60 seconds.
- **Streamable HTTP follow-up requests and DELETE.** Send the negotiated revision and session ID with both. A successful DELETE returns 204. Work admitted before deletion or expiry may finish.

| HTTP status | Session outcome |
| --- | --- |
| 400 | The session owner supplied a different revision. |
| 401 | The principal callback found no authenticated identity. |
| 404 | The session is inaccessible or expired. |
| 503 | The store or identity provider is unavailable. |

**App-owned adapters.** Set `store: {MyApp.MCPSessionStore, MyApp.Repo}`.
Implement the `McpHouse.Server.SessionStore` behaviour in your module. The
first argument to every callback is the supplied repo or backend reference.

~~~elixir
defmodule MyApp.MCPSessionStore do
  @behaviour McpHouse.Server.SessionStore

  # MyApp.SessionQueries supplies the backend-specific atomic operations.
  @impl true
  defdelegate open(repo, namespace, principal, revision, idle_ms, lifetime_ms),
    to: MyApp.SessionQueries

  @impl true
  defdelegate admit(repo, namespace, session_id, principal, revision, action),
    to: MyApp.SessionQueries

  @impl true
  defdelegate close(repo, namespace, session_id, principal, revision),
    to: MyApp.SessionQueries
end
~~~

`open/6` returns `{:ok, id}` for a fresh cryptographically random ID.
`admit/6` verifies ownership, revision and expiry atomically with the idle
refresh. Its action is `:request` or `:initialized`. `close/5` checks the
same conditions atomically with deletion. A closed session cannot be revived
by a concurrent admission. The adapter reports `:ok` or a tagged error, and
McpHouse maps that outcome to MCP and HTTP. Use the store's clock for TTLs.

Run the reusable provisional contract in your own ExUnit suite. Load
`Path.join(:code.priv_dir(:mcp_house), "session_store_contract.exs")` with
`Code.require_file/1`, then `use McpHouse.Server.SessionStore.Contract`.
Supply `%{store: {module, ref}, advance: advance_clock_by_ms}` for each case.
In this repository, `mix test --include python test/mcp_house/server_store_test.exs`
also checks an independent SQLite adapter across two BEAM nodes using Python 3.

### Handler deadlines and telemetry

Set `handler_timeout: 5_000` on a mount to bound listing, visibility and
tool execution, resource reads and prompt rendering. A tool map can set its own `:handler_timeout`, including a
longer duration. The default `:infinity` runs inline. With a finite limit,
a request-owned worker runs the callbacks with the request's Logger metadata.
To carry additional process-local context, configure capture and restore functions,
for example `handler_context: [{&OpenTelemetry.Ctx.get_current/0, &OpenTelemetry.Ctx.attach/1}]`.
The request process captures the values and the worker restores them in list order. `McpHouse.Server.remaining_time(conn)` returns
the remaining milliseconds or `:infinity` for downstream calls.

Expiry terminates the worker before replying with JSON-RPC code `-32603`
and `data.type` equal to `"handler_timeout"`. Terminating the request process
also stops its worker. Hosts own independently spawned tasks, database
transactions, and any effects already committed to external services.

Session store open, admit and close calls use a separate `:store_timeout` under
`:sessions` (5,000 ms by default). Set a positive millisecond value or `:infinity`.
Expiry returns HTTP 503 and reports session outcome `503`. The principal callback
runs in the request process. With no context hooks, an adapter can implement any of
`open/7`, `admit/7` and `close/6` to run that operation inline with the
remaining timeout as its last argument. These callbacks must return
`{:error, :unavailable}` on timeout and keep each operation atomic.
Memory implements all three. Other finite calls use a bounded worker.
Finite store workers inherit the same context as handler workers.
An adapter can still commit an already queued write after the request returns 503.

Attach telemetry handlers to `[:mcp_house, :server, :session]` for an operation
count and `[:mcp_house, :server, :execution]` for a duration in native time
units. Both events carry only `:operation` and `:outcome` metadata. Catalog
operations are `:list_resources`, `:list_resource_templates`, `:read_resource`,
`:list_prompts`, and `:get_prompt`.

The server emits no request logs by default. To diagnose a particular mount,
set its Plug option `log: :debug` and enable debug output in the host's
Elixir Logger configuration. Each completed HTTP exchange emits one debug
message with the HTTP verb category, status and elapsed microseconds. The
measurement spans the Plug call through the adapter sending the response,
including early rejection, timeouts and store outages. Requests terminated
before a response completes have no completion log. The host controls
formatting, filtering and destinations. Use the telemetry events above for
per-operation measurements.

## Tools with HTTP header parameters

For a tool that declares `x-mcp-header` on an argument, pass its definition
from `list_tools/2` as the second argument to `call_tool/4`. McpHouse mirrors
the annotated values into `Mcp-Param-*` headers on `2026-07-28`.

```elixir
with {:ok, %{"tools" => tools}} <- Client.list_tools(client),
     %{} = tool <- Enum.find(tools, &(&1["name"] == "routed_echo")) do
  Client.call_tool(client, tool, %{"region" => "west", "limit" => 12, "enabled" => true})
end
```

Calls by name still work. If the server rejects a modern call with a header
mismatch, McpHouse refreshes the tool definition and retries once when the
headers change. The [Python interoperability tests](test/mcp_house/client_python_test.exs)
exercise this retry against an annotated tool.

## Resources, prompts, and completions

The same client APIs work in plain Elixir and in a Phoenix context. List functions
return one page. Pass the server's `nextCursor` back as `:cursor` for the
next page.

~~~elixir
{:ok, %{"resources" => resources}} = Client.list_resources(client)
{:ok, %{"contents" => contents}} = Client.read_resource(client, "note://weekly")
{:ok, %{"prompts" => prompts}} = Client.list_prompts(client)
{:ok, prompt} = Client.get_prompt(client, "greet", %{"name" => "Ada"})

{:ok, completion} =
  Client.complete(client, %{"type" => "ref/prompt", "name" => "greet"},
    %{"name" => "name", "value" => "A"})
~~~

`Client.list_resource_templates/2` lists templated URIs. The client returns
`{:error, {:unsupported_capability, capability}}` when the server does not
advertise the required feature.

## Optional stdio transport

On Unix, add `{:erlexec, "~> 2.4", runtime: false}` to the host app to use
stdio. The process manager starts when `connect_stdio/3` runs. For a Mix
release that uses stdio, include `erlexec: :load` in its applications. The
process manager needs a configured `SHELL` and builds a native executable.

~~~elixir
{:ok, local} = Client.connect_stdio("/path/to/python", ["server.py"])
{:ok, listing} = Client.list_tools(local)
:ok = Client.close(local)
~~~

The process calling `connect_stdio/3` owns the subprocess. Each incoming JSON-RPC
line has a 16 MiB default limit. Configure `limits: [response_bytes: bytes]` on
`connect_stdio/3`. Overflow stops the subprocess and fails outstanding requests
with `{:error, {:size_limit, :response_bytes}}`.

## Protected HTTP endpoints

For a complete host integration, see the [HTTP authorization cookbook](docs/http-authorization.md).

Pass a bearer token string or a zero-arity token provider to
`Client.connect(url, bearer_token: ...)`. Use a provider callable from other
processes when starting asynchronous calls or subscriptions.

`McpHouse.Client.OAuth.discover/2` discovers protected-resource and issuer
metadata for a caller-selected issuer. `begin_authorization/2` builds a
PKCE authorization URL for a supplied client ID and redirect URI.
The host app presents the URL and sends the callback parameters to
`exchange_code/2`. The host also owns token storage and can use `refresh/3`
to obtain a replacement token. Discovery accepts resource metadata URLs on
the MCP endpoint's origin and uses HTTPS for remote endpoints.

For a hosted HTTP client, pass `network_policy: []` to require verified
HTTPS and public destination addresses. Set options inside the
`network_policy:` list. For example, pass
`network_policy: [allow_endpoint: fn uri -> uri.host == "mcp.example.com" end]`
to approve the endpoint before DNS resolution. A custom resolver can return
IPv4 and IPv6 tuples. McpHouse validates the results before connecting and
preserves the original hostname for TLS and HTTP. Set `:allow_address`
inside the same list to define the HTTPS address policy. A callback can use
`McpHouse.Client.NetworkPolicy.public_address?(ip)` alongside an exception for
an exact host and address pair.
Pass the same policy to OAuth discovery to cover its metadata and token requests.

Use `headers:` for static custom headers and `request_headers:` for a unary
provider that returns `{:ok, headers}` or `{:error, reason}`. The provider
can return a saved OAuth header set. Use `admit:` to recheck permission
immediately before each request is written. Both callbacks receive the
endpoint, HTTP method, RPC method, session ID, monotonic deadline, and
request purpose. For retirement traffic, supply a separate `cleanup_headers:`
provider that grants use of existing credentials. This covers session DELETE,
legacy cancellation, and unsubscribe, including recovery of a cleanup response.
A host can pass a one-use permission with `Client.close(client, context: grant,
timeout: remaining_ms)`. The configured cleanup provider receives it under
`:cleanup_context` and can atomically claim it before returning headers.

Use `request_headers_phase: :before_dns` when a rejected ordinary credential must
also prevent DNS resolution. Endpoint approval still runs first. When a network policy is configured,
the default `:after_dns` checks the resolved addresses before loading credentials. Supply
`:prepare_request` to check permission before DNS and dialing on every wire attempt, including cleanup. It takes
the per-attempt context and returns `:ok` or `{:error, reason}` with an atom reason.
Keep single-use claims in `:cleanup_headers` so a failed dial cannot consume them.

The HTTP `:timeout` applies to the whole operation, including SSE recovery.
A socket read that completes after its deadline returns `{:error, :timeout}`
even if the peer's reply is already buffered.
For example, `limits: [dns_timeout: 1000, connect_timeout: 5000,
stream_handshake_timeout: 15000]` caps resolution, dialing and waiting for
stream GET response headers inside that deadline. Set setup, cleanup, and
listener idle timeouts through the same list. It also controls the
request, response, SSE frame, and aggregate SSE stream byte limits. The client
accepts identity encoding. See `McpHouse.Client.connect/2` for option names and
defaults.

Each HTTP client reuses up to eight idle keep-alive connections per origin.
Each client and origin has its own pool process, started on demand. It exits
when the last connection is taken or expires and no reservations remain.
`limits: [keepalive_timeout: 2_000]` sets the idle lifetime in milliseconds.
`Client.close/1` releases pooled connections. Long-lived SSE streams use dedicated
connections with a 128 KiB receive buffer.

## Progress, subscriptions, and elicitation

Pass `on_progress: fn params -> ... end` to `call_tool/4`. Use
`start_tool_call/4` when the caller needs to cancel a running request or
continue other work. `await/2` collects its result and `cancel/1` stops it.
Tool calls, session streams and subscriptions retain completed results for 60 seconds.
Set `:result_ttl` to a nonnegative millisecond count or `:infinity` when starting the operation.
An invalid TTL returns `{:error, :invalid_stream_options}` from a session stream or subscription
and `{:error, :invalid_result_ttl}` from `await/2` for a background tool call.
An invalid TTL prevents the tool request from being sent.
After expiry, `await/2` returns `{:error, :operation_closed}`.
For legacy HTTP calls, a peer cancellation reply (RPC code `-32800`) received
during a successful local cancellation gives the same terminal cancellation
result as a locally stopped request.
On a resumable `2025-11-25` SSE response, the client resumes by event ID
without resending the tool call.

Set `submission_errors: true` on an HTTP tool call to receive
`{:error, {category, reason}}`. The categories are `:not_submitted` when the
client stopped before attempting a write, `:remote_error` for a correlated
JSON-RPC error, and `:outcome_unknown` when a write may have reached the server.
The same option applies to the terminal result returned by `await/2` after
cancellation.

On the 2025 Streamable HTTP revisions, use `Client.open_session_stream/2` to
receive unsolicited notifications, including from tools-only servers. A
short-lived connection check can simply list tools and close. A long-lived
owner can start the GET and observe readiness through a callback.

```elixir
owner = self()
{:ok, stream} = Client.open_session_stream(client,
  on_ready: fn -> send(owner, :stream_ready) end,
  on_notification: fn message -> send(owner, {:mcp_notification, message}) end
)
```

The owner can cancel and await the stream before retiring the session.
`{:error, {:http, 405}}` from `await/2` means the peer declined this optional GET.

Use `Client.subscribe/4` for HTTP change events. Pass a filter such as
`%{"toolsListChanged" => true}` and an event callback. The `:on_ready`
callback receives the supported filter. Open one legacy listener per
session and use `Client.cancel/1` to close it. Call `Client.await/2` to collect
the terminal result. If legacy cleanup fails,
close the HTTP session.

Set `on_elicitation: fn params -> ... end` when connecting to handle server
requests for user input. Return a map with `"action"` set to `"accept"`,
`"decline"`, or `"cancel"`. Include `"content"` with accepted form values.
The client sends a legacy response or continues a modern input round
according to the negotiated revision. The host decides how to present the
prompt to the user.

## Development and releases

With Git, Elixir, Hex, Erlang, and uv installed, run `bin/setup-tests` to fetch
locked Mix dependencies and prepare the Python SDK used by the interoperability
tests. Run `mix lint` and `mix test` for the default checks. To include the
Python interoperability and server contract tests, run
`mix test --include python --include python_server_contract`.

Run `scripts/verify-server` to exercise the mounted Plug against the pinned Python client and upstream JSON transport tests using ephemeral loopback listeners.

Run `bin/bump-version patch`, `minor`, or `major` to update the package version
in `mix.exs`. Rename the `## Unreleased` heading in `CHANGELOG.md` to
`## X.Y.Z - YYYY-MM-DD` and commit the release notes with the version change.
Then run `bin/release` to create
the local `vX.Y.Z` tag. Pushing the tag and publishing to Hex are separate steps.

For the official conformance smoke tests, use Node 26.8.1 and Python 3.9+
and run `npm ci --ignore-scripts --prefix conformance` followed by
`mix test --only conformance`. Run one scenario with
`scripts/conformance modern client http-custom-headers`. The first argument
selects the modern or legacy runner, the second selects client or server.
Omit the scenario to collect diagnostic results for the full selected suite.
The modern profile exercises 2026-07-28, and the historical legacy profile
uses 2025-11-25. Each run prints the directory containing its sanitized
`report.json`. Full-suite results include scenarios beyond the fixtures'
current coverage. CI checks the supported smoke cases.
