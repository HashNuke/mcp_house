defmodule McpHouse.Client do
  @moduledoc """
  A client for MCP tools over Streamable HTTP, using protocol revisions 2026-07-28 and 2025-11-25.

  A connected client holds discovery information and can be shared across
  processes. Each request opens and closes its own HTTP connection.
  """

  alias McpHouse.Client.HTTP

  @revision "2026-07-28"
  @handshake_revision "2025-11-25"
  @meta_prefix "io.modelcontextprotocol/"

  @enforce_keys [:endpoint, :timeout, :client_info]
  defstruct [
    :endpoint,
    :timeout,
    :client_info,
    :protocol_version,
    :server_info,
    :capabilities,
    :session_id
  ]

  @doc """
  Discovers the server at an HTTP or HTTPS MCP endpoint.

  Set `:timeout` to a positive number of milliseconds per request (default
  30,000). Set `:client_info` to a map with string keys `"name"` and
  `"version"` to identify the host application.

  The default `:protocol_version` is `:auto`, which probes 2026-07-28 first.
  Pass a revision string to require that revision. Passing `"2025-11-25"`
  starts with the initialization handshake.
  """
  def connect(url, opts \\ []) when is_binary(url) do
    with {:ok, endpoint} <- parse_endpoint(url) do
      client = %__MODULE__{
        endpoint: endpoint,
        timeout: Keyword.get(opts, :timeout, 30_000),
        client_info:
          Keyword.get(opts, :client_info, %{"name" => "mcp_house", "version" => "0.1.0"})
      }

      connect_revision(client, Keyword.get(opts, :protocol_version, :auto))
    end
  end

  @doc """
  Lists one page of tools. Pass the previous result's `"nextCursor"` as
  `:cursor` to fetch another page.
  """
  def list_tools(%__MODULE__{} = client, opts \\ []) do
    params =
      Map.new(opts |> Keyword.take([:cursor]), fn {:cursor, cursor} -> {"cursor", cursor} end)

    request(client, "tools/list", params, [], %{})
  end

  @doc """
  Calls a tool with a map of arguments and returns the MCP result as a map.

  Tool execution errors arrive in the result's `"isError"` field. JSON-RPC
  errors return `{:error, {:rpc, error}}`. Use `:progress_token` to request
  progress notifications. The client consumes those events while waiting for
  the final tool result.
  """
  def call_tool(%__MODULE__{} = client, name, arguments, opts \\ [])
      when is_binary(name) and is_map(arguments) do
    extra_meta =
      case Keyword.fetch(opts, :progress_token) do
        {:ok, token} -> %{"progressToken" => token}
        :error -> %{}
      end

    request(
      client,
      "tools/call",
      %{"name" => name, "arguments" => arguments},
      [{"mcp-name", encode_header_value(name)}],
      extra_meta
    )
  end

  @doc """
  Terminates a server-assigned HTTP session. Returns `:ok` for stateless
  clients or when the server does not allow explicit termination.
  """
  def close(%__MODULE__{session_id: nil}), do: :ok

  def close(%__MODULE__{} = client) do
    HTTP.exchange(
      client.endpoint,
      "DELETE",
      session_headers(client),
      nil,
      :delete,
      client.timeout
    )
  end

  defp connect_revision(client, :auto) do
    case connect_revision(client, @revision) do
      {:error, {:rpc, %{"code" => code}}} when code in [-32_600, -32_601] ->
        initialize(client)

      {:error, {:http, status}} when status in [400, 405, 422] ->
        initialize(client)

      {:error, {:unsupported_protocol_version, versions}} = error ->
        if @handshake_revision in versions, do: initialize(client), else: error

      result ->
        result
    end
  end

  defp connect_revision(client, @revision) do
    with {:ok, result} <- request(client, "server/discover", %{}, [], %{}) do
      accept_discovery(client, result)
    end
  end

  defp connect_revision(client, @handshake_revision), do: initialize(client)

  defp connect_revision(_client, version),
    do: {:error, {:unsupported_protocol_version, [version]}}

  defp initialize(client) do
    client = %{client | protocol_version: @handshake_revision}

    params = %{
      "protocolVersion" => @handshake_revision,
      "clientInfo" => client.client_info,
      "capabilities" => %{}
    }

    with {:ok, result, headers} <- post(client, "initialize", params, []),
         {:ok, client} <- accept_initialization(client, result, headers),
         :ok <- post(client, "notifications/initialized", %{}, [], :notification) do
      {:ok, client}
    end
  end

  defp accept_initialization(
         client,
         %{"protocolVersion" => @handshake_revision} = result,
         headers
       ) do
    session_id = List.keyfind(headers, "mcp-session-id", 0, {nil, nil}) |> elem(1)

    {:ok,
     %{
       client
       | server_info: result["serverInfo"],
         capabilities: result["capabilities"],
         session_id: session_id
     }}
  end

  defp accept_initialization(_client, %{"protocolVersion" => version}, _headers),
    do: {:error, {:unsupported_protocol_version, [version]}}

  defp accept_initialization(_client, _result, _headers),
    do: {:error, :invalid_initialize_response}

  defp parse_endpoint(url) do
    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host, userinfo: nil, fragment: nil} = endpoint}
      when scheme in ["http", "https"] and is_binary(host) and host != "" ->
        {:ok, endpoint}

      _ ->
        {:error, :invalid_endpoint}
    end
  end

  defp accept_discovery(client, %{"supportedVersions" => versions} = result)
       when is_list(versions) do
    if @revision in versions do
      {:ok,
       %{
         client
         | protocol_version: @revision,
           server_info: get_in(result, ["_meta", @meta_prefix <> "serverInfo"]),
           capabilities: result["capabilities"]
       }}
    else
      {:error, {:unsupported_protocol_version, versions}}
    end
  end

  defp accept_discovery(_client, _result), do: {:error, :invalid_discovery_response}

  defp request(client, method, params, extra_headers, extra_meta) do
    {params, headers} = request_metadata(client, method, params, extra_headers, extra_meta)

    case post(client, method, params, headers) do
      {:ok, result, _headers} -> {:ok, result}
      {:error, {:http, 404}} when not is_nil(client.session_id) -> {:error, :session_expired}
      error -> error
    end
  end

  defp request_metadata(%{protocol_version: @handshake_revision}, _method, params, _headers, meta) do
    params = if map_size(meta) == 0, do: params, else: Map.put(params, "_meta", meta)
    {params, []}
  end

  defp request_metadata(client, method, params, extra_headers, extra_meta) do
    meta =
      Map.merge(extra_meta, %{
        (@meta_prefix <> "protocolVersion") => @revision,
        (@meta_prefix <> "clientInfo") => client.client_info,
        (@meta_prefix <> "clientCapabilities") => %{}
      })

    {Map.put(params, "_meta", meta), [{"mcp-method", method} | extra_headers]}
  end

  defp session_headers(client) do
    version = {"mcp-protocol-version", client.protocol_version || @revision}

    case client.session_id do
      nil -> [version]
      id -> [version, {"mcp-session-id", id}]
    end
  end

  defp post(client, method, params, extra_headers, response \\ nil) do
    response = response || System.unique_integer([:positive])

    headers = [
      {"accept", "application/json, text/event-stream"},
      {"content-type", "application/json"}
      | session_headers(client) ++ extra_headers
    ]

    envelope = %{"jsonrpc" => "2.0", "method" => method}
    envelope = if params == %{}, do: envelope, else: Map.put(envelope, "params", params)
    envelope = if response == :notification, do: envelope, else: Map.put(envelope, "id", response)

    with {:ok, body} <- Jason.encode(envelope) do
      HTTP.exchange(client.endpoint, "POST", headers, body, response, client.timeout)
    end
  end

  defp encode_header_value(value) do
    if Regex.match?(~r/\A[\x20-\x7e]*\z/, value) and value == String.trim(value) and
         not Regex.match?(~r/\A=\?base64\?.*\?=\z/, value) do
      value
    else
      "=?base64?" <> Base.encode64(value) <> "?="
    end
  end
end
