defmodule McpHouse.Server do
  @moduledoc """
  A stateless JSON-response MCP Plug for revision 2026-07-28.

  Configure `:name`, `:version`, and an ordered `:tools` list. Each tool
  supplies `:name`, `:description`, a string-keyed JSON `:input_schema`,
  and a two-argument `:handler`. The handler receives validated arguments
  and the connection (including host authentication assigns), and returns
  `{:ok, value}` or `{:error, value}`. Supply UTF-8 text or a JSON object.
  Objects appear in both structuredContent and text content.

  Optional tool `:annotations` appear in the listing. Set `:tool_visible?`
  to a function of tool name and connection to apply the host's catalog policy
  to both listing and direct invocation.

  Hosts own authentication and listener supervision. Set `:allowed_origins`
  to the exact browser origins permitted to call the endpoint. Requests
  without an Origin header are accepted.
  """
  @behaviour Plug
  import Plug.Conn
  alias McpHouse.Server.Headers
  alias McpHouse.Server.Transport

  @revision "2026-07-28"
  @info "io.modelcontextprotocol/serverInfo"

  @impl true
  def init(opts) do
    tools = Keyword.fetch!(opts, :tools)
    registry = Map.new(tools, &prepare_tool/1)
    if map_size(registry) != length(tools), do: raise(ArgumentError, "duplicate MCP tool name")

    %{
      info: %{name: Keyword.fetch!(opts, :name), version: Keyword.fetch!(opts, :version)},
      origins: Keyword.get(opts, :allowed_origins, []),
      tools: registry,
      visible?: Keyword.get(opts, :tool_visible?),
      listing: Enum.map(tools, &descriptor/1)
    }
  end

  defp descriptor(tool) do
    Map.merge(Map.take(tool, [:annotations]), %{
      name: tool.name,
      description: tool.description,
      inputSchema: tool.input_schema
    })
  end

  defp prepare_tool(%{
         name: name,
         description: desc,
         input_schema: %{"type" => "object"} = schema,
         handler: handler
       })
       when is_binary(name) and is_binary(desc) and is_function(handler, 2) do
    {name, %{headers: Headers.compile(schema), validator: JSV.build!(schema), handler: handler}}
  end

  @impl true
  def call(conn, opts) do
    case Transport.read(conn, opts.origins) do
      {:ok, conn, body} -> serve(conn, opts, body)
      {:sent, conn} -> conn
      {:parse_error, conn} -> error(conn, nil, 400, -32_700, "Parse error")
    end
  end

  defp serve(conn, opts, body) do
    case Transport.request(conn, body) do
      {:ok, id, method, params} ->
        case dispatch(method, params, conn, opts) do
          {:ok, result} ->
            json(conn, 200, %{
              jsonrpc: "2.0",
              id: id,
              result: Map.merge(result, %{resultType: "complete", _meta: %{@info => opts.info}})
            })

          {:error, status, code, msg} ->
            error(conn, id, status, code, msg)
        end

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

  defp dispatch("server/discover", _, _, _),
    do:
      {:ok,
       %{
         supportedVersions: [@revision],
         capabilities: %{tools: %{}},
         ttlMs: 0,
         cacheScope: "private"
       }}

  defp dispatch("tools/list", _, conn, opts) do
    tools = Enum.filter(opts.listing, &visible?(opts.visible?, &1.name, conn))
    {:ok, %{tools: tools, ttlMs: 0, cacheScope: "private"}}
  end

  defp dispatch("tools/call", %{"name" => name} = params, conn, opts) when is_binary(name) do
    args = Map.get(params, "arguments", %{})

    with true <- is_map(args),
         {:ok, tool} <- Map.fetch(opts.tools, name),
         true <- visible?(opts.visible?, name, conn),
         :ok <- Headers.validate(conn, tool.headers, args) do
      case JSV.validate(args, tool.validator) do
        {:ok, _} -> invoke(tool.handler, args, conn)
        {:error, _} -> tool_result("Invalid tool arguments", true)
      end
    else
      {:error, _, _, _} = error -> error
      _ -> invalid_params()
    end
  end

  defp dispatch("tools/call", _, _, _), do: invalid_params()
  defp dispatch(_, _, _, _), do: {:error, 404, -32_601, "Method not found"}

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
