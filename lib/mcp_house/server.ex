defmodule McpHouse.Server do
  @moduledoc """
  Defines application Plugs serving MCP tools, resources, and prompts over HTTP. By default a server accepts only
  `2026-07-28`. Enable `2025-11-25`, `2025-06-18`, or `2025-03-26` for
  Streamable HTTP handshakes. Enable `2024-11-05` for HTTP+SSE. List
  the desired revisions in the mount's `:protocol_versions` option. Set `:sessions` to
  bind handshake sessions to authenticated principals through a
  `McpHouse.Server.SessionStore` implementation.

  Define a host module with `use McpHouse.Server, name: "MyApp", version: "1"`,
  implement `c:tools/1`, then forward the MCP path to that module.
  The host supplies the HTTP listener and authenticates requests before forwarding
  them. Resource-only and prompt-only modules may omit `c:tools/1`. Implementing
  it and returning an empty list advertises an empty tool catalog.

  ## Invoke a tool with Plug.Test

      iex> defmodule ExampleServer do
      ...>   use McpHouse.Server, name: "Example", version: "1"
      ...>   @impl McpHouse.Server
      ...>   def tools(_opts), do: [tool("echo", description: "Echo", params: [text: string(required: true)], handler: &__MODULE__.echo/2)]
      ...>   def echo(%{"text" => text}, _conn), do: {:ok, text}
      ...> end
      iex> opts = ExampleServer.init([])
      iex> body = Jason.encode!(%{
      ...>   jsonrpc: "2.0", id: 1, method: "tools/call",
      ...>   params: %{name: "echo", arguments: %{text: "hello"}, _meta: %{
      ...>     "io.modelcontextprotocol/protocolVersion" => "2026-07-28",
      ...>     "io.modelcontextprotocol/clientCapabilities" => %{}
      ...>   }}
      ...> })
      iex> conn = (
      ...>   Plug.Test.conn(:post, "/mcp", body)
      ...>   |> Plug.Conn.put_req_header("content-type", "application/json")
      ...>   |> Plug.Conn.put_req_header("accept", "application/json")
      ...>   |> Plug.Conn.put_req_header("mcp-protocol-version", "2026-07-28")
      ...>   |> Plug.Conn.put_req_header("mcp-method", "tools/call")
      ...>   |> Plug.Conn.put_req_header("mcp-name", "echo")
      ...>   |> ExampleServer.call(opts)
      ...> )
      iex> {conn.status, get_in(Jason.decode!(conn.resp_body), ["result", "content"])}
      {200, [%{"type" => "text", "text" => "hello"}]}

  ## HTTP requests

  Modern JSON-RPC requests require an `application/json` body and an Accept
  header allowing JSON. The `Mcp-Protocol-Version` and `Mcp-Method` headers
  must match the request. Tool calls also carry `Mcp-Name` and any parameter
  headers required by their schema. The Plug caps bodies it reads at 1 MiB.
  If `Plug.Parsers` runs first, configure its body limit there.

  ## Mount options

  `:protocol_versions` is an ordered list of revision strings. For stateful
  handshakes, `:sessions` accepts a `:store` tuple `{module, ref}`, binary
  `:namespace`, a `:principal` function of one connection, and optional
  `:idle_timeout` and `:max_lifetime` durations in milliseconds. Use a stable
  nonempty binary principal. Session adapter calls use `sessions: [store_timeout: ms, ...]`
  (default 5,000 ms or `:infinity`) and return HTTP 503 on timeout. Finite-deadline workers
  inherit Logger metadata. Use `:handler_context` with a list of `{capture_fun/0, restore_fun/1}`
  pairs to pass application context from the request into handler and store workers.
  The principal callback runs in the request process.
  On the 2024-11-05 HTTP+SSE transport, `:legacy_sse_keepalive` sets the idle
  write interval in positive milliseconds (default 5,000). A failed chunk write
  releases the stream registration and session. The first write after a peer
  closes can succeed, so detection usually takes up to about two intervals.
  `:handler_timeout` defaults to `:infinity`;
  a positive millisecond value bounds dispatch, with a per-tool override.

  Supply `:name` and `:version`. Return an ordered list from `c:tools/1` to serve tools. Each tool is a
  map with `:name`, `:description`, a string-keyed JSON `:input_schema`
  with type `"object"`, and a `:handler` function of two arguments. Tool
  names must be unique.

  The handler receives the validated arguments and the `Plug.Conn`. Return
  `{:ok, value}` for success or `{:error, value}` for a tool error. A UTF-8
  string becomes text content. A JSON object appears in both
  `"structuredContent"` and the JSON-encoded text content. An optional
  `:annotations` map is included in the tool listing. A schema property
  annotated with `"x-mcp-header"` requires the matching MCP parameter header
  when the caller provides that argument.

  Set `:resources` to maps with `:uri`, `:name`, and `:handler`, and
  `:resource_templates` to maps with `:uri_template`, `:name`, and `:handler`.
  Both accept optional `:mime_type`. Simple template variables such as
  `memo://items/{id}` match one nonempty URI component. Exact URIs take
  precedence, then visible templates in declaration order. The handler receives the
  concrete URI and connection and returns `{:ok, {:text, utf8}}`,
  `{:ok, {:blob, bytes}}`, or `{:error, :not_found}`.

  Prompt definitions in `:prompts` have a `:name`, an optional `:description`,
  optional `:arguments` (maps with `:name`, optional `:description` and
  `:required`), and a `:handler`. The handler receives string-keyed arguments
  and the connection and returns `{:ok, messages}`. Each message has a
  `role` of `"user"` or `"assistant"` and an MCP content block.

  Supply `:resource_visible?` or `:prompt_visible?` to filter listings and
  direct access. Each callback receives the identifier and connection. A
  template read checks both the template identifier and the concrete URI.
  `:page_size` limits resource, template, and prompt lists (default 100).
  `McpHouse.Server.Definitions` provides optional macros for these maps.

  Set `:tool_visible?` to a function of tool name and connection that returns
  `true` for tools the caller may list or invoke. Set `:allowed_origins` to
  the exact browser origins that may call the endpoint. Requests without an
  Origin header are accepted.

  """

  alias McpHouse.Server.Execution

  @doc """
  Builds the ordered tool catalog once for each Plug initialization.
  Receives module defaults merged with mount options, with mount options taking precedence.
  Return definition maps or use the functions in `McpHouse.Server.Tools`.
  A mount option replaces the entire value at its key. Supply resources and prompts as
  module or mount options. Compile-time Plug pipelines require external captures
  such as `&__MODULE__.echo/2` and evaluate configuration when the router compiles.
  Request-specific authorization belongs in `:tool_visible?` and the handler.
  """
  @callback tools(keyword()) :: [map()]
  @optional_callbacks tools: 1

  @doc """
  Implements Plug for a host module. Define `c:tools/1` when serving tools. Module options are
  defaults for the host Plug. Use the callback for the catalog and pass other mount
  settings as usual. The host owns the HTTP listener.
  """
  defmacro __using__(defaults) do
    quote do
      @behaviour Plug
      @behaviour McpHouse.Server
      import McpHouse.Server.Tools

      @impl Plug
      def init(mount_opts) do
        McpHouse.Server.Protocol.prepare(__MODULE__, Keyword.merge(unquote(defaults), mount_opts))
      end

      @impl Plug
      defdelegate call(conn, options), to: McpHouse.Server.Protocol, as: :dispatch
    end
  end

  @doc "Milliseconds left in the current handler execution, or `:infinity`."
  def remaining_time(%Plug.Conn{assigns: assigns}),
    do: Execution.remaining(Map.get(assigns, :mcp_deadline, :infinity))
end
