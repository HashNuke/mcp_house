defmodule McpHouse.Server.Transport do
  @moduledoc false
  import Plug.Conn
  alias McpHouse.Server.Headers
  alias Plug.Conn.Utils
  @revision "2026-07-28"
  @version_key "io.modelcontextprotocol/protocolVersion"
  @body_limit 1_048_576
  @caps_key "io.modelcontextprotocol/clientCapabilities"

  def read(conn, origins, delete? \\ false) do
    cond do
      not permitted_origin?(get_req_header(conn, "origin"), origins) ->
        reject(conn, 403)

      conn.method == "DELETE" and delete? ->
        {:delete, conn}

      conn.method != "POST" ->
        reject(put_resp_header(conn, "allow", if(delete?, do: "POST, DELETE", else: "POST")), 405)

      true ->
        read_message(conn, :json_reply)
    end
  end

  def read_message(conn, mode) do
    cond do
      not json_type?(get_req_header(conn, "content-type")) ->
        reject(conn, 415)

      mode == :json_reply and not accepts_json?(get_req_header(conn, "accept")) ->
        reject(conn, 406)

      true ->
        read_json(conn)
    end
  end

  def permitted_origin?([], _), do: true
  def permitted_origin?([origin], allowed), do: origin in allowed
  def permitted_origin?(_, _), do: false
  defp reject(conn, status), do: {:sent, halt(send_resp(conn, status, ""))}
  defp json_type?([type]), do: match?({:ok, "application", "json", _}, Utils.media_type(type))
  defp json_type?(_), do: false

  defp accepts_json?(headers) do
    headers
    |> Enum.flat_map(&Utils.list/1)
    |> Enum.map(&json_quality/1)
    |> Enum.max(fn -> {0, 0} end)
    |> elem(1)
    |> Kernel.>(0)
  end

  defp json_quality(range) do
    case Utils.media_type(range) do
      {:ok, "application", "json", p} -> {3, quality(p)}
      {:ok, "application", "*", p} -> {2, quality(p)}
      {:ok, "*", "*", p} -> {1, quality(p)}
      _ -> {0, 0}
    end
  end

  defp quality(params) do
    case Float.parse(Map.get(params, "q", "1")) do
      {q, ""} when q >= 0 and q <= 1 -> q
      _ -> 0
    end
  end

  defp read_json(%{body_params: %Plug.Conn.Unfetched{}} = conn) do
    case read_body(conn, length: @body_limit + 1) do
      {:ok, raw, conn} when byte_size(raw) <= @body_limit ->
        case Jason.decode(raw) do
          {:ok, body} -> {:ok, conn, body}
          _ -> {:parse_error, conn}
        end

      {tag, _, conn} when tag in [:ok, :more] ->
        reject(conn, 413)

      {:error, _} ->
        reject(conn, 400)
    end
  end

  defp read_json(conn), do: {:ok, conn, conn.body_params}

  def request(conn, %{"jsonrpc" => "2.0", "method" => method} = body)
      when is_binary(method) and not is_map_key(body, "result") and not is_map_key(body, "error") do
    case Map.fetch(body, "id") do
      {:ok, id} when is_integer(id) or is_binary(id) ->
        route(conn, id, method, Map.get(body, "params"))

      :error ->
        notification(conn, Map.get(body, "params"))

      _ ->
        invalid()
    end
  end

  def request(_, _), do: invalid()

  defp invalid,
    do:
      {:error, nil, 400, -32_600, "Body must be a single JSON-RPC request or notification object"}

  defp notification(_conn, params) when not is_map(params) and not is_nil(params), do: invalid()

  defp notification(conn, params) do
    case get_req_header(conn, "mcp-protocol-version") do
      [@revision] -> accept_notification(conn, params)
      [version] -> {:version, nil, version}
      _ -> {:error, nil, 400, -32_020, "Invalid protocol version header"}
    end
  end

  defp accept_notification(conn, params) do
    if Headers.duplicated?(conn) or conflicting_version?(params) do
      {:error, nil, 400, -32_020, "Conflicting notification routing metadata"}
    else
      reject(conn, 202)
    end
  end

  defp conflicting_version?(%{"_meta" => %{@version_key => rev}}), do: rev != @revision
  defp conflicting_version?(_), do: false

  defp route(
         conn,
         id,
         method,
         %{"_meta" => %{@version_key => version, @caps_key => caps}} = params
       )
       when is_map(caps) do
    cond do
      Headers.duplicated?(conn) ->
        {:error, id, 400, -32_020, "Routing header appears more than once"}

      get_req_header(conn, "mcp-protocol-version") != [version] or
        get_req_header(conn, "mcp-method") != [method] or not name_matches?(conn, method, params) ->
        {:error, id, 400, -32_020, "Routing headers do not match request"}

      version != @revision ->
        {:version, id, version}

      not valid_identity?(params["_meta"]["io.modelcontextprotocol/clientInfo"]) ->
        {:error, id, 400, -32_602, "Invalid clientInfo"}

      true ->
        {:ok, id, method, params}
    end
  end

  defp route(_, id, _, _),
    do: {:error, id, 400, -32_602, "Request requires #{@version_key} and #{@caps_key}"}

  defp valid_identity?(nil), do: true

  defp valid_identity?(%{"name" => name, "version" => version}),
    do: is_binary(name) and is_binary(version)

  defp valid_identity?(_), do: false

  defp name_matches?(conn, "resources/read", %{"uri" => uri}) when is_binary(uri),
    do: Enum.map(get_req_header(conn, "mcp-name"), &Headers.decode/1) == [uri]

  defp name_matches?(conn, method, %{"name" => name})
       when method in ["prompts/get", "tools/call"] and is_binary(name),
       do: Enum.map(get_req_header(conn, "mcp-name"), &Headers.decode/1) == [name]

  defp name_matches?(_, _, _), do: true
end
