defmodule McpHouse.Server.Handshake do
  @moduledoc false
  import Plug.Conn
  alias McpHouse.Server.{Headers, Sessions}
  @modern "2026-07-28"
  @legacy ~w(2025-11-25 2025-06-18 2025-03-26)
  @supported [@modern, "2024-11-05" | @legacy]

  def configure(opts) do
    versions = Keyword.get(opts, :protocol_versions, [@modern])

    unless is_list(versions) and versions != [] and
             Enum.all?(versions, &(&1 in @supported)) and versions == Enum.uniq(versions),
           do: raise(ArgumentError, "expected distinct supported protocol_versions")

    hooks = handler_context!(Keyword.get(opts, :handler_context, []))

    sessions = Sessions.config(Keyword.get(opts, :sessions), hooks)
    legacy = Enum.reject(versions, &(&1 == @modern))
    if sessions && legacy == [], do: raise(ArgumentError, "sessions require a handshake revision")

    %{
      modern: @modern in versions,
      versions: Enum.filter(legacy, &(&1 in @legacy)),
      sse: "2024-11-05" in legacy,
      sessions: sessions,
      handler_context: hooks
    }
  end

  defp handler_context!(hooks) do
    if is_list(hooks) and
         Enum.all?(hooks, &match?({c, r} when is_function(c, 0) and is_function(r, 1), &1)),
       do: hooks,
       else: raise(ArgumentError, "expected :handler_context capture/restore pairs")
  end

  def route(conn, body, config) do
    select_profile(get_req_header(conn, "mcp-protocol-version"), conn, body, config)
  end

  def sse_message(conn, body) do
    config = %{versions: ["2024-11-05"], sessions: nil}
    header = if match?(%{"method" => "initialize"}, body), do: [], else: ["2024-11-05"]
    if modern_fields?(conn, body), do: {:error, 400}, else: request(conn, body, header, config)
  end

  defp select_profile(_, _, _, %{versions: [], modern: true}), do: :modern
  defp select_profile(_, _, _, %{versions: [], modern: false}), do: {:error, 400}

  defp select_profile([@modern], conn, _, %{modern: true}) do
    if get_req_header(conn, "mcp-session-id") == [], do: :modern, else: {:error, 400}
  end

  defp select_profile([@modern], _, _, _), do: {:error, 400}

  defp select_profile(version, conn, body, config) do
    cond do
      Headers.duplicated?(conn) or length(get_req_header(conn, "mcp-session-id")) > 1 ->
        {:error, 400}

      future_modern_offer?(version, conn, body, config) ->
        :modern

      modern_fields?(conn, body) ->
        {:error, 400}

      true ->
        request(conn, body, version, config)
    end
  end

  defp future_modern_offer?([rev], conn, body, %{modern: true}) when rev not in @legacy do
    get_req_header(conn, "mcp-session-id") == [] and (modern_meta?(body) or notification?(body))
  end

  defp future_modern_offer?(_, _, _, _), do: false

  defp notification?(%{"jsonrpc" => "2.0", "method" => method} = body),
    do: is_binary(method) and not Map.has_key?(body, "id")

  defp notification?(_), do: false

  defp modern_fields?(conn, body) do
    Enum.any?(conn.req_headers, fn {name, _} -> modern_header?(name) end) or modern_meta?(body)
  end

  defp modern_header?("mcp-param-" <> _), do: true
  defp modern_header?(name), do: name in ["mcp-method", "mcp-name"]

  @modern_meta Enum.map(
                 ~w(protocolVersion clientInfo clientCapabilities logLevel),
                 &("io.modelcontextprotocol/" <> &1)
               )
  defp modern_meta?(%{"params" => %{"_meta" => meta}}) when is_map(meta),
    do: Enum.any?(@modern_meta, &Map.has_key?(meta, &1))

  defp modern_meta?(_), do: false

  def delete(conn, config) do
    if modern_fields?(conn, nil), do: {:error, 400}, else: close(conn, config)
  end

  defp close(conn, config) do
    with [rev] <- legacy_header(get_req_header(conn, "mcp-protocol-version")),
         true <- rev in config.versions do
      Sessions.run(config.sessions, :close, conn, rev)
    else
      _ -> {:error, 400}
    end
  end

  defp request(
         conn,
         %{"jsonrpc" => "2.0", "id" => id, "method" => "initialize", "params" => params} = body,
         header,
         c
       )
       when (is_integer(id) or is_binary(id)) and not is_map_key(body, "result") and
              not is_map_key(body, "error") do
    with %{
           "protocolVersion" => offer,
           "clientInfo" => %{"name" => name, "version" => v},
           "capabilities" => caps
         }
         when is_binary(offer) and is_binary(name) and is_binary(v) and is_map(caps) <- params,
         true <- header in [[], [offer]],
         [] <- get_req_header(conn, "mcp-session-id") do
      revision = if offer in c.versions, do: offer, else: hd(c.versions)

      with {:ok, conn} <- Sessions.run(c.sessions, :open, conn, revision),
           do: {:initialize, conn, id, revision}
    else
      _ -> {:error, 400}
    end
  end

  defp request(conn, body, [], config), do: request(conn, body, legacy_header([]), config)

  defp request(conn, [_ | _] = batch, ["2025-03-26"], config) do
    with true <- "2025-03-26" in config.versions,
         true <- Enum.all?(batch, &(not modern_meta?(&1))),
         true <- Enum.all?(batch, &is_map/1),
         true <-
           Enum.all?(batch, &Map.has_key?(&1, "method")) or
             Enum.all?(batch, &(not Map.has_key?(&1, "method"))),
         messages = Enum.map(batch, &classify/1),
         true <- Enum.all?(messages, &match?({:ok, _, _}, &1)),
         action = if({:ok, :initialized, :accepted} in messages, do: :initialized, else: :request),
         {:ok, conn} <- Sessions.run(config.sessions, action, conn, "2025-03-26") do
      {:batch, conn, for({:ok, _, {_, _, _} = request} <- messages, do: request)}
    else
      false -> {:error, 400}
      error -> error
    end
  end

  defp request(conn, body, [rev], config) do
    with true <- rev in config.versions,
         {:ok, action, message} <- classify(body),
         {:ok, conn} <- Sessions.run(config.sessions, action, conn, rev) do
      {:handshake, conn, message, rev}
    else
      false -> {:error, 400}
      error -> error
    end
  end

  defp request(_, _, _, _), do: {:error, 400}

  defp legacy_header([]), do: ["2025-03-26"]
  defp legacy_header(header), do: header

  defp classify(%{"jsonrpc" => "2.0", "method" => method} = msg)
       when is_binary(method) and method != "initialize" and not is_map_key(msg, "result") and
              not is_map_key(msg, "error") do
    params = Map.get(msg, "params", %{})

    case {Map.fetch(msg, "id"), is_map(params)} do
      {{:ok, id}, true} when is_binary(id) or is_integer(id) ->
        {:ok, :request, {id, method, params}}

      {:error, true} when method == "notifications/initialized" ->
        {:ok, :initialized, :accepted}

      {:error, true} ->
        {:ok, :request, :accepted}

      _ ->
        {:error, 400}
    end
  end

  defp classify(%{"jsonrpc" => "2.0", "id" => id} = msg)
       when (is_binary(id) or is_integer(id)) and not is_map_key(msg, "method") do
    case {Map.fetch(msg, "result"), Map.fetch(msg, "error")} do
      {{:ok, result}, :error} when is_map(result) ->
        {:ok, :request, :accepted}

      {:error, {:ok, %{"code" => code, "message" => message}}}
      when is_integer(code) and is_binary(message) ->
        {:ok, :request, :accepted}

      _ ->
        {:error, 400}
    end
  end

  defp classify(_), do: {:error, 400}
end
