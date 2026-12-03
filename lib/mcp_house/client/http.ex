defmodule McpHouse.Client.HTTP do
  @moduledoc false

  alias McpHouse.Client.SSE
  alias Mint.HTTP
  alias Plug.Conn.Utils

  def exchange(endpoint, method, headers, body, response, timeout)
      when is_integer(timeout) and timeout > 0 do
    deadline = System.monotonic_time(:millisecond) + timeout
    scheme = if endpoint.scheme == "https", do: :https, else: :http

    case HTTP.connect(scheme, endpoint.host, endpoint.port,
           mode: :passive,
           transport_opts: [timeout: timeout, send_timeout: timeout]
         ) do
      {:ok, conn} ->
        try do
          case HTTP.request(conn, method, path(endpoint), headers, body) do
            {:ok, conn, ref} ->
              receive_response(conn, ref, response, deadline, %{
                status: nil,
                mode: nil,
                headers: [],
                buffer: ""
              })

            {:error, _conn, error} ->
              transport_error(error)
          end
        after
          HTTP.close(conn)
        end

      {:error, error} ->
        transport_error(error)
    end
  end

  defp path(%URI{path: path, query: nil}), do: path || "/"
  defp path(%URI{path: path, query: query}), do: (path || "/") <> "?" <> query

  defp receive_response(conn, ref, id, deadline, state) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      conn
      |> HTTP.recv(0, remaining)
      |> handle_receive(ref, id, deadline, state)
    else
      {:error, :timeout}
    end
  end

  defp handle_receive({:ok, conn, events}, ref, id, deadline, state) do
    case consume(events, ref, id, state) do
      {:more, state} -> receive_response(conn, ref, id, deadline, state)
      result -> result
    end
  end

  defp handle_receive({:error, _conn, error, events}, ref, id, _deadline, state) do
    case consume(events, ref, id, state) do
      {:more, _state} -> transport_error(error)
      result -> result
    end
  end

  defp consume([], _ref, _id, state), do: {:more, state}

  defp consume([event | rest], ref, id, state) do
    case handle_event(event, ref, id, state) do
      {:more, state} -> consume(rest, ref, id, state)
      result -> result
    end
  end

  defp handle_event({:status, ref, status}, ref, _id, state),
    do: {:more, %{state | status: status}}

  defp handle_event({:headers, ref, _headers}, ref, :notification, %{status: 202}),
    do: :ok

  defp handle_event({:headers, ref, _headers}, ref, :delete, %{status: status})
       when status in 200..299 or status in [404, 405],
       do: :ok

  defp handle_event({:headers, ref, headers}, ref, :headers_only, %{status: status}),
    do: {:ok, status, headers}

  defp handle_event({:headers, ref, headers}, ref, :document, state),
    do: {:more, %{state | headers: headers, mode: :document}}

  defp handle_event({:headers, ref, headers}, ref, _id, %{mode: nil} = state) do
    {_, content_type} = List.keyfind(headers, "content-type", 0, {nil, ""})

    case Utils.media_type(content_type) do
      {:ok, "text", "event-stream", _params} -> {:more, %{state | mode: :sse, headers: headers}}
      {:ok, "application", "json", _params} -> {:more, %{state | mode: :json, headers: headers}}
      _ -> {:error, {:http, state.status}}
    end
  end

  defp handle_event({:data, ref, chunk}, ref, id, %{mode: :sse} = state) do
    {messages, buffer} = SSE.feed(state.buffer, chunk)

    Enum.reduce_while(messages, {:more, %{state | buffer: buffer}}, fn message, more ->
      case decode_message(message, id, state) do
        :notification -> {:cont, more}
        result -> {:halt, result}
      end
    end)
  end

  defp handle_event({:data, ref, data}, ref, _id, state),
    do: {:more, %{state | buffer: state.buffer <> data}}

  defp handle_event({:done, ref}, ref, :document, state),
    do: {:ok, state.status, state.headers, state.buffer}

  defp handle_event({:done, ref}, ref, _id, %{mode: :sse}),
    do: {:error, :incomplete_stream}

  defp handle_event({:done, ref}, ref, id, %{mode: :json} = state) do
    case decode_message(state.buffer, id, state) do
      :notification -> {:error, :invalid_response}
      result -> result
    end
  end

  defp handle_event({:done, ref}, ref, _id, state), do: {:error, {:http, state.status}}
  defp handle_event({:error, ref, error}, ref, _id, _state), do: transport_error(error)
  defp handle_event(_event, _ref, _id, state), do: {:more, state}

  defp decode_message("", _id, %{mode: :sse}), do: :notification

  defp decode_message(data, id, %{status: status, headers: headers}) do
    case Jason.decode(data) do
      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "error" => %{"code" => -32_020} = error}}
      when status == 400 ->
        {:error, {:http_header_mismatch, error}}

      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "error" => error}} when is_map(error) ->
        {:error, {:rpc, error}}

      _ when status not in 200..299 ->
        {:error, {:http, status}}

      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "result" => result}} when is_map(result) ->
        {:ok, result, headers}

      {:ok, %{"jsonrpc" => "2.0", "method" => method} = message} when is_binary(method) ->
        if Map.has_key?(message, "id"), do: {:error, :invalid_response}, else: :notification

      _ ->
        {:error, :invalid_response}
    end
  end

  defp transport_error(%Mint.TransportError{reason: :timeout}), do: {:error, :timeout}
  defp transport_error(error), do: {:error, {:transport, error}}
end
