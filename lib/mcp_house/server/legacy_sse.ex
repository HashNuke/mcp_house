defmodule McpHouse.Server.LegacySSE do
  @moduledoc false
  import Plug.Conn
  alias McpHouse.Server.{Handshake, Sessions, Transport}
  alias Plug.Conn.Utils
  @revision "2024-11-05"
  @registry McpHouse.LegacyStreams

  def open(conn, opts) do
    cond do
      not Transport.permitted_origin?(get_req_header(conn, "origin"), opts.origins) ->
        finish(conn, 403)

      not Enum.any?(
        get_req_header(conn, "accept"),
        &("text/event-stream" in Utils.list(&1))
      ) ->
        finish(conn, 406)

      true ->
        case Sessions.run(opts.protocol.sessions, :open, conn, @revision) do
          {:ok, opened} ->
            stream(conn, opts, get_resp_header(opened, "mcp-session-id"))

          {:error, status} ->
            finish(conn, status)
        end
    end
  end

  defp stream(conn, opts, store_ids) do
    id = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)

    path = Path.join(["/", conn.request_path, "messages"])
    phase = :atomics.new(1, [])
    key = {conn.host, conn.port, path, id}
    {:ok, _} = Registry.register(@registry, key, {phase, store_ids})

    try do
      conn =
        conn
        |> put_resp_content_type("text/event-stream")
        |> put_resp_header("cache-control", "no-store")
        |> send_chunked(200)

      case chunk(
             conn,
             "event: endpoint\ndata: #{path}?session_id=#{id}\n\n"
           ) do
        {:ok, conn} -> write_events(conn, opts.legacy_sse_keepalive)
        {:error, _} -> halt(conn)
      end
    after
      Registry.unregister(@registry, key)
      Sessions.run(opts.protocol.sessions, :close, with_session(conn, store_ids), @revision)
    end
  end

  defp write_events(conn, keepalive) do
    data =
      receive do
        {:legacy_reply, reply} ->
          ["event: message\ndata: ", Jason.encode_to_iodata!(reply), "\n\n"]
      after
        keepalive -> ": keepalive\n\n"
      end

    case chunk(conn, data) do
      {:ok, conn} -> write_events(conn, keepalive)
      {:error, _} -> halt(conn)
    end
  end

  def post(conn, opts, respond) do
    if Transport.permitted_origin?(get_req_header(conn, "origin"), opts.origins) do
      read_post(conn, opts, respond)
    else
      finish(conn, 403)
    end
  end

  defp read_post(conn, opts, respond) do
    case Transport.read_message(conn, :accepted) do
      {:ok, conn, body} -> deliver(fetch_query_params(conn), body, opts, respond)
      {:sent, conn} -> conn
      {:parse_error, conn} -> finish(conn, 400)
    end
  end

  defp deliver(conn, body, opts, respond) do
    with id when is_binary(id) <- conn.query_params["session_id"],
         true <- Regex.match?(~r/\A[0-9a-f]{32}\z/, id),
         [{stream, {phase, store_ids}}] <-
           Registry.lookup(@registry, {conn.host, conn.port, conn.request_path, id}),
         true <- get_req_header(conn, "mcp-session-id") == [],
         true <- get_req_header(conn, "mcp-protocol-version") == [],
         :ok <- accept_message(conn, body, opts, respond, stream, phase, store_ids) do
      finish(conn, 202)
    else
      [] -> finish(conn, 404)
      {:error, status} -> finish(conn, status)
      _ -> finish(conn, 400)
    end
  end

  defp accept_message(conn, body, opts, respond, stream, phase, store_ids) do
    action =
      if match?(%{"method" => "notifications/initialized"}, body),
        do: :initialized,
        else: :request

    with {:ok, _} <-
           Sessions.run(opts.protocol.sessions, action, with_session(conn, store_ids), @revision) do
      reply(Handshake.sse_message(conn, body), stream, phase, opts, respond)
    end
  end

  defp reply({:initialize, _, id, @revision}, stream, phase, opts, _) do
    if :atomics.compare_exchange(phase, 1, 0, 1) == :ok do
      result = %{
        protocolVersion: @revision,
        capabilities: opts.capabilities,
        serverInfo: opts.info
      }

      send(stream, {:legacy_reply, %{jsonrpc: "2.0", id: id, result: result}})
      :ok
    else
      {:error, 400}
    end
  end

  defp reply({:handshake, conn, message, @revision}, stream, phase, opts, respond) do
    if :atomics.get(phase, 1) == 1 do
      if message != :accepted, do: send(stream, {:legacy_reply, respond.(conn, opts, message)})

      :ok
    else
      {:error, 400}
    end
  end

  defp reply(_, _, _, _, _), do: {:error, 400}

  defp with_session(conn, []), do: conn
  defp with_session(conn, [id]), do: put_req_header(conn, "mcp-session-id", id)
  defp finish(conn, status), do: conn |> send_resp(status, "") |> halt()
end
