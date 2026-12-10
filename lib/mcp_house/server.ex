defmodule McpHouse.Server do
  @moduledoc """
  A Plug serving MCP tools, resources, and prompts over HTTP. By default it accepts only
  `2026-07-28`. Enable `2025-11-25`, `2025-06-18`, or `2025-03-26` for
  Streamable HTTP handshakes. Enable `2024-11-05` for HTTP+SSE. List
  the desired revisions in the mount's `:protocol_versions` option. Set `:sessions` to
  bind handshake sessions to authenticated principals through a
  `McpHouse.Server.SessionStore` implementation.

  Define a host module with `use McpHouse.Server, name: "MyApp", version: "1"`,
  implement `c:tools/1`, then forward the MCP path to that module.
  Direct mounts can also pass a catalog to `init/1`. The host supplies the HTTP listener and authenticates requests
  before forwarding them. Handlers receive the connection and can use its
  authentication assigns for authorization.

  ## Invoke a tool with Plug.Test

      iex> echo = %{
      ...>   name: "echo",
      ...>   description: "Return the supplied text",
      ...>   input_schema: %{
      ...>     "type" => "object",
      ...>     "properties" => %{"text" => %{"type" => "string"}},
      ...>     "required" => ["text"]
      ...>   },
      ...>   handler: fn %{"text" => text}, _conn -> {:ok, text} end
      ...> }
      iex> opts = McpHouse.Server.init(name: "Example", version: "1.0", tools: [echo])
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
      ...>   |> McpHouse.Server.call(opts)
      ...> )
      iex> {conn.status, get_in(Jason.decode!(conn.resp_body), ["result", "content"])}
      {200, [%{"type" => "text", "text" => "hello"}]}
  """
  @behaviour Plug
  require Logger
  import Plug.Conn
  alias McpHouse.Server.Catalog
  alias McpHouse.Server.Execution
  alias McpHouse.Server.Handshake
  alias McpHouse.Server.Headers
  alias McpHouse.Server.LegacySSE
  alias McpHouse.Server.Transport

  @revision "2026-07-28"
  @info "io.modelcontextprotocol/serverInfo"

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

  @doc """
  Implements Plug for a host module that defines `c:tools/1`. Module options are
  defaults for `init/1`. Use the callback for the catalog and pass other mount
  settings as usual. The host owns the HTTP listener.
  """
  defmacro __using__(defaults) do
    quote do
      @behaviour Plug
      @behaviour McpHouse.Server
      import McpHouse.Server.Tools

      @impl Plug
      def init(mount_opts) do
        options = Keyword.merge(unquote(defaults), mount_opts)

        if Keyword.has_key?(options, :tools),
          do: raise(ArgumentError, "define the module catalog with tools/1")

        McpHouse.Server.init(Keyword.put(options, :tools, __MODULE__.tools(options)))
      end

      @impl Plug
      defdelegate call(conn, options), to: McpHouse.Server
    end
  end

  @doc """
  Compiles the mount’s tools, resources, URI templates, and prompts.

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

  Supply `:name` and `:version`. Mount an ordered `:tools` list to serve tools. Each tool is a
  map with `:name`, `:description`, a string-keyed JSON `:input_schema`
  with type `"object"`, and a `:handler` function of two arguments. Tool
  names must be unique. Pass the returned configuration to `call/2`.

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

      iex> tool = %{
      ...>   name: "echo", description: "Echo", input_schema: %{"type" => "object"},
      ...>   handler: fn args, _conn -> {:ok, args} end
      ...> }
      iex> McpHouse.Server.init(name: "Example", version: "1", tools: [tool, tool])
      ** (ArgumentError) duplicate MCP tool name
  """
  @impl true
  def init(opts) do
    tools = Keyword.get(opts, :tools, [])
    registry = Map.new(tools, &prepare_tool/1)
    if map_size(registry) != length(tools), do: raise(ArgumentError, "duplicate MCP tool name")

    %{
      catalog: Catalog.new(opts),
      capabilities: Catalog.capabilities(opts),
      info: %{name: Keyword.fetch!(opts, :name), version: Keyword.fetch!(opts, :version)},
      protocol: Handshake.configure(opts),
      log: log_level!(Keyword.get(opts, :log, false)),
      legacy_sse_keepalive: keepalive!(Keyword.get(opts, :legacy_sse_keepalive, 5_000)),
      handler_timeout: Execution.timeout!(Keyword.get(opts, :handler_timeout, :infinity)),
      origins: Keyword.get(opts, :allowed_origins, []),
      tools: registry,
      visible?: Keyword.get(opts, :tool_visible?),
      listing: Enum.map(tools, &descriptor/1)
    }
  end

  defp keepalive!(ms) when is_integer(ms) and ms in 1..4_294_967_295, do: ms

  defp keepalive!(_),
    do: raise(ArgumentError, "legacy_sse_keepalive must be positive milliseconds")

  defp log_level!(level) when level in [false, :debug], do: level
  defp log_level!(_), do: raise(ArgumentError, "log must be false or :debug")

  defp descriptor(tool) do
    Map.merge(Map.take(tool, [:annotations]), %{
      name: tool.name,
      description: tool.description,
      inputSchema: tool.input_schema
    })
  end

  defp prepare_tool(
         %{
           name: name,
           description: desc,
           input_schema: %{"type" => "object"} = schema,
           handler: handler
         } = tool
       )
       when is_binary(name) and is_binary(desc) and is_function(handler, 2) do
    {name,
     %{
       headers: Headers.compile(schema),
       validator: JSV.build!(schema),
       handler: handler,
       timeout:
         if(Map.has_key?(tool, :handler_timeout), do: Execution.timeout!(tool.handler_timeout))
     }}
  end

  @doc """
  Handles an MCP request and returns the connection with its response sent.

  Modern JSON-RPC requests require an `application/json` body and an Accept header
  allowing JSON. The `Mcp-Protocol-Version` and `Mcp-Method` headers must
  match the request. Tool calls also carry `Mcp-Name` and any parameter
  headers required by the tool schema. When the Plug reads the body directly
  it enforces a 1 MiB limit. With `Plug.Parsers` upstream, configure the body
  limit on that parser.

      iex> opts = McpHouse.Server.init(name: "Example", version: "1", tools: [])
      iex> conn = Plug.Test.conn(:get, "/mcp") |> McpHouse.Server.call(opts)
      iex> {conn.status, Plug.Conn.get_resp_header(conn, "allow")}
      {405, ["POST"]}
  """
  @impl true
  def call(conn, %{log: :debug} = opts) do
    started = System.monotonic_time()
    response = handle(conn, opts)

    log_exchange(conn.method, response.status, started)
    response
  end

  def call(conn, opts), do: handle(conn, opts)

  defp log_exchange(verb, status, started) do
    # A host formatter may output process metadata, including authenticated
    # identities. Scope the summary to its own fields, then restore the caller.
    metadata = :logger.get_process_metadata()

    try do
      :logger.unset_process_metadata()

      Logger.debug(fn ->
        duration =
          System.convert_time_unit(System.monotonic_time() - started, :native, :microsecond)

        method = if verb in ["GET", "POST", "DELETE"], do: verb, else: "OTHER"
        "MCP server request method=#{method} status=#{status} duration_us=#{duration}"
      end)
    after
      if is_map(metadata), do: :logger.set_process_metadata(metadata)
    end
  end

  defp handle(conn, %{protocol: %{sse: true}} = opts) do
    cond do
      conn.method == "GET" and get_req_header(conn, "mcp-protocol-version") == [] ->
        LegacySSE.open(conn, opts)

      conn.method == "POST" and List.last(conn.path_info) == "messages" ->
        LegacySSE.post(conn, opts, &legacy_response/3)

      true ->
        handle_streamable(conn, opts)
    end
  end

  defp handle(conn, opts), do: handle_streamable(conn, opts)

  defp legacy_response(conn, opts, {id, method, params}) do
    {_status, reply} = response(conn, opts, id, method, params, "2024-11-05")
    reply
  end

  defp handle_streamable(conn, opts) do
    case Transport.read(conn, opts.origins, opts.protocol.sessions != nil) do
      {:ok, conn, body} ->
        route(conn, opts, body)

      {:delete, conn} ->
        case Handshake.delete(conn, opts.protocol) do
          {:ok, conn} -> empty(conn, 204)
          {:error, status} -> empty(conn, status)
        end

      {:sent, conn} ->
        conn

      {:parse_error, conn} ->
        error(conn, nil, 400, -32_700, "Parse error")
    end
  end

  defp route(conn, opts, body) do
    case Handshake.route(conn, body, opts.protocol) do
      :modern ->
        serve(conn, opts, body)

      {:initialize, conn, id, rev} ->
        json(conn, 200, %{
          jsonrpc: "2.0",
          id: id,
          result: %{protocolVersion: rev, serverInfo: opts.info, capabilities: opts.capabilities}
        })

      {:handshake, conn, :accepted, _rev} ->
        empty(conn, 202)

      {:handshake, conn, {id, method, params}, rev} ->
        respond(conn, opts, id, method, params, rev)

      {:batch, conn, []} ->
        empty(conn, 202)

      {:batch, conn, requests} ->
        replies =
          Enum.map(requests, fn {id, method, params} ->
            {_status, reply} = response(conn, opts, id, method, params, "2025-03-26")
            ["event: message\ndata: ", Jason.encode_to_iodata!(reply), "\n\n"]
          end)

        conn |> put_resp_content_type("text/event-stream") |> send_resp(200, replies) |> halt()

      {:error, 400} ->
        error(conn, request_id(body), 400, -32_600, "Invalid MCP request")

      {:error, status} ->
        empty(conn, status)
    end
  end

  defp request_id(%{"id" => id}) when is_binary(id) or is_integer(id), do: id
  defp request_id(_), do: nil
  defp empty(conn, status), do: conn |> send_resp(status, "") |> halt()

  defp serve(conn, opts, body) do
    case Transport.request(conn, body) do
      {:ok, id, method, params} ->
        respond(conn, opts, id, method, params, :modern)

      {:sent, conn} ->
        conn

      {:error, id, status, code, message} ->
        error(conn, id, status, code, message)

      {:version, id, version} ->
        json(conn, 400, %{
          jsonrpc: "2.0",
          id: id,
          error: %{
            code: -32_022,
            message: "Unsupported protocol version",
            data: %{supported: [@revision], requested: version}
          }
        })
    end
  end

  defp respond(conn, opts, id, method, params, profile) do
    {status, body} = response(conn, opts, id, method, params, profile)
    json(conn, status, body)
  end

  defp response(conn, opts, id, method, params, profile) do
    timeout = timeout_for(method, params, opts)

    result =
      Execution.run(conn, timeout, operation(method), opts.protocol.handler_context, fn context ->
        dispatch(method, params, context, opts, profile)
      end)

    case result do
      :timeout ->
        {rpc_status(profile, 500),
         %{
           jsonrpc: "2.0",
           id: id,
           error: %{code: -32_603, message: "Handler timed out", data: %{type: "handler_timeout"}}
         }}

      {:ok, result} ->
        {200, %{jsonrpc: "2.0", id: id, result: wire_result(result, profile, opts)}}

      {:error, status, code, msg, data} ->
        {rpc_status(profile, status),
         %{jsonrpc: "2.0", id: id, error: %{code: code, message: msg, data: data}}}

      {:error, status, code, msg} ->
        {rpc_status(profile, status),
         %{jsonrpc: "2.0", id: id, error: %{code: code, message: msg}}}
    end
  end

  defp wire_result(result, :modern, opts),
    do: Map.merge(result, %{resultType: "complete", _meta: %{@info => opts.info}})

  defp wire_result(result, revision, _) when revision in ["2024-11-05", "2025-03-26"],
    do: Map.delete(result, :structuredContent)

  defp wire_result(result, _, _), do: result

  # A handshake client interprets a transport 404 as session loss.
  defp rpc_status(:modern, status), do: status
  defp rpc_status(_, _status), do: 200

  @doc "Milliseconds left in the current handler execution, or `:infinity`."
  def remaining_time(%Plug.Conn{assigns: assigns}),
    do: Execution.remaining(Map.get(assigns, :mcp_deadline, :infinity))

  defp timeout_for("tools/call", %{"name" => name}, opts) do
    case opts.tools do
      %{^name => %{timeout: timeout}} when not is_nil(timeout) -> timeout
      _ -> opts.handler_timeout
    end
  end

  defp timeout_for(_, _, opts), do: opts.handler_timeout

  defp operation("tools/call"), do: :call
  defp operation("tools/list"), do: :list
  defp operation("ping"), do: :ping
  defp operation("server/discover"), do: :discover
  defp operation("resources/list"), do: :list_resources
  defp operation("resources/templates/list"), do: :list_resource_templates
  defp operation("resources/read"), do: :read_resource
  defp operation("prompts/list"), do: :list_prompts
  defp operation("prompts/get"), do: :get_prompt
  defp operation(_), do: :unknown

  defp dispatch("ping", _, _, _, rev) when is_binary(rev), do: {:ok, %{}}

  defp dispatch("server/discover", _, _, opts, :modern),
    do:
      {:ok,
       %{
         supportedVersions: [@revision],
         capabilities: opts.capabilities,
         ttlMs: 0,
         cacheScope: "private"
       }}

  defp dispatch("tools/" <> _, _, _, %{capabilities: caps}, _) when not is_map_key(caps, :tools),
    do: {:error, 404, -32_601, "Method not found"}

  defp dispatch(method, params, conn, %{capabilities: %{resources: _}} = opts, profile)
       when method in ["resources/list", "resources/templates/list", "resources/read"],
       do: Catalog.dispatch(method, params, conn, opts.catalog, profile)

  defp dispatch(method, params, conn, %{capabilities: %{prompts: _}} = opts, profile)
       when method in ["prompts/list", "prompts/get"],
       do: Catalog.dispatch(method, params, conn, opts.catalog, profile)

  defp dispatch("tools/list", _, conn, opts, profile) do
    tools = Enum.filter(opts.listing, &visible?(opts.visible?, &1.name, conn))

    tools =
      if profile == "2024-11-05", do: Enum.map(tools, &Map.delete(&1, :annotations)), else: tools

    if profile == :modern,
      do: {:ok, %{tools: tools, ttlMs: 0, cacheScope: "private"}},
      else: {:ok, %{tools: tools}}
  end

  defp dispatch("tools/call", %{"name" => name} = params, conn, opts, profile)
       when is_binary(name) do
    args = Map.get(params, "arguments", %{})

    with true <- is_map(args),
         {:ok, tool} <- Map.fetch(opts.tools, name),
         true <- visible?(opts.visible?, name, conn),
         :ok <- validate_headers(profile, conn, tool.headers, args) do
      case JSV.validate(args, tool.validator) do
        {:ok, _} -> invoke(tool.handler, args, conn)
        {:error, _} -> tool_result("Invalid tool arguments", true)
      end
    else
      {:error, _, _, _} = error -> error
      _ -> invalid_params()
    end
  end

  defp dispatch("tools/call", _, _, _, _), do: invalid_params()
  defp dispatch(_, _, _, _, _), do: {:error, 404, -32_601, "Method not found"}

  defp validate_headers(:modern, conn, headers, args), do: Headers.validate(conn, headers, args)
  defp validate_headers(_rev, _, _, _), do: :ok

  defp visible?(nil, _, _), do: true
  defp visible?(check, name, conn), do: check.(name, conn) === true

  defp invoke(handler, args, conn) do
    case handler.(args, conn) do
      {:ok, text} when is_binary(text) ->
        tool_result(text, false)

      {:error, text} when is_binary(text) ->
        tool_result(text, true)

      {status, object}
      when status in [:ok, :error] and is_map(object) and not is_struct(object) ->
        structured_result(object, status == :error)

      _ ->
        internal_error()
    end
  rescue
    _ -> internal_error()
  catch
    _, _ -> internal_error()
  end

  defp structured_result(object, failed) do
    case Jason.encode(object) do
      {:ok, text} ->
        {:ok,
         %{structuredContent: object, content: [%{type: "text", text: text}], isError: failed}}

      {:error, _} ->
        internal_error()
    end
  end

  defp invalid_params, do: {:error, 400, -32_602, "Invalid request parameters"}
  defp internal_error, do: {:error, 500, -32_603, "Internal error"}

  defp tool_result(text, failed) do
    if String.valid?(text),
      do: {:ok, %{content: [%{type: "text", text: text}], isError: failed}},
      else: internal_error()
  end

  defp error(conn, id, status, code, msg),
    do: json(conn, status, %{jsonrpc: "2.0", id: id, error: %{code: code, message: msg}})

  defp json(conn, status, body),
    do:
      conn
      |> put_resp_content_type("application/json")
      |> send_resp(status, Jason.encode!(body))
      |> halt()
end
