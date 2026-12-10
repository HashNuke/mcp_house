defmodule McpHouse.Server.Protocol do
  @moduledoc false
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

  def prepare(module, opts) do
    if Keyword.has_key?(opts, :tools),
      do: raise(ArgumentError, "define the module catalog with tools/1")

    opts =
      if function_exported?(module, :tools, 1),
        do: Keyword.put(opts, :tools, module.tools(opts)),
        else: opts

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

  def dispatch(conn, %{log: :debug} = opts) do
    started = System.monotonic_time()
    response = handle(conn, opts)

    log_exchange(conn.method, response.status, started)
    response
  end

  def dispatch(conn, opts), do: handle(conn, opts)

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
