defmodule McpHouse.Client.HTTP do
  @moduledoc false

  alias McpHouse.Client.SSE
  alias Mint.HTTP
  alias Plug.Conn.Utils

  def exchange(endpoint, method, headers, body, response, timeout, opts \\ [])
      when is_integer(timeout) and timeout > 0 do
    deadline = System.monotonic_time(:millisecond) + timeout

    state = %{
      status: nil,
      mode: nil,
      headers: [],
      buffer: "",
      last_event_id: nil,
      retry: 1_000,
      resume: Keyword.get(opts, :resume, false),
      notify: Keyword.get(opts, :on_notification),
      authorize: Keyword.get(opts, :authorize),
      dispatched: Keyword.get(opts, :on_dispatched)
    }

    send_request(endpoint, method, headers, body, response, deadline, state)
  end

  defp send_request(endpoint, method, headers, body, response, deadline, state) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      with {:ok, credentials} <- authorization(state) do
        endpoint
        |> request_once(
          method,
          headers ++ credentials,
          body,
          response,
          deadline,
          state,
          remaining
        )
        |> maybe_resume_after_disconnect(state)
        |> maybe_resume(endpoint, headers, response, deadline, state)
      end
    else
      {:error, :timeout}
    end
  end

  defp authorization(%{authorize: nil}), do: {:ok, []}
  defp authorization(%{authorize: authorize}), do: authorize.()

  defp maybe_resume_after_disconnect({:error, {:transport, error}} = result, state) do
    if retryable_disconnect?(error) and state.last_event_id do
      stream_ended(state)
    else
      result
    end
  end

  defp maybe_resume_after_disconnect(result, _state), do: result

  defp request_once(endpoint, method, headers, body, response, deadline, state, timeout) do
    scheme = if endpoint.scheme == "https", do: :https, else: :http

    case HTTP.connect(scheme, endpoint.host, endpoint.port,
           mode: :passive,
           transport_opts: [timeout: timeout, send_timeout: timeout]
         ) do
      {:ok, conn} ->
        try do
          case HTTP.request(conn, method, path(endpoint), headers, body) do
            {:ok, conn, ref} ->
              if state.dispatched && method == "POST", do: state.dispatched.()
              receive_response(conn, ref, response, deadline, state)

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

  defp maybe_resume({:resume, event_id, retry}, endpoint, headers, response, deadline, state) do
    if retry < deadline - System.monotonic_time(:millisecond) do
      Process.sleep(retry)

      headers =
        Enum.reject(headers, fn {name, _} ->
          name in ["accept", "content-type", "last-event-id"]
        end)

      headers = [{"accept", "text/event-stream"}, {"last-event-id", event_id} | headers]

      send_request(endpoint, "GET", headers, nil, response, deadline, %{
        state
        | last_event_id: event_id,
          retry: retry
      })
    else
      {:error, :timeout}
    end
  end

  defp maybe_resume(result, _endpoint, _headers, _response, _deadline, _state), do: result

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
      {:more, state} -> receive_failure(error, state)
      result -> result
    end
  end

  defp receive_failure(error, %{mode: :sse} = state) do
    if retryable_disconnect?(error), do: stream_ended(state), else: transport_error(error)
  end

  defp receive_failure(error, _state), do: transport_error(error)

  defp retryable_disconnect?(%Mint.TransportError{reason: reason}),
    do: reason in [:closed, :econnreset, :econnaborted, :econnrefused]

  defp retryable_disconnect?(%Mint.HTTPError{reason: {:server_closed_request, _code}}), do: true
  defp retryable_disconnect?(_error), do: false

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
    {frames, buffer} = SSE.frames(state.buffer, chunk)

    Enum.reduce_while(frames, {:more, %{state | buffer: buffer}}, fn frame, {:more, current} ->
      current = %{
        current
        | last_event_id: frame.id || current.last_event_id,
          retry: frame.retry || current.retry
      }

      case stream_frame(frame.data, id, current) do
        :continue -> {:cont, {:more, current}}
        result -> {:halt, result}
      end
    end)
  end

  defp handle_event({:data, ref, data}, ref, _id, state),
    do: {:more, %{state | buffer: state.buffer <> data}}

  defp handle_event({:done, ref}, ref, :document, state),
    do: {:ok, state.status, state.headers, state.buffer}

  defp handle_event({:done, ref}, ref, _id, %{mode: :sse} = state),
    do: stream_ended(state)

  defp handle_event({:done, ref}, ref, id, %{mode: :json} = state) do
    case decode_message(state.buffer, id, state) do
      {:notification, _message} -> {:error, :invalid_response}
      result -> result
    end
  end

  defp handle_event({:done, ref}, ref, _id, state), do: {:error, {:http, state.status}}
  defp handle_event({:error, ref, error}, ref, _id, state), do: receive_failure(error, state)
  defp handle_event(_event, _ref, _id, state), do: {:more, state}

  defp stream_ended(%{resume: true, last_event_id: id, retry: retry})
       when is_binary(id) and id != "" do
    if Regex.match?(~r/\A[\x20-\x7e]+\z/, id),
      do: {:resume, id, retry},
      else: {:error, :incomplete_stream}
  end

  defp stream_ended(_state), do: {:error, :incomplete_stream}

  defp stream_frame(data, _id, _state) when data in [nil, ""], do: :continue

  defp stream_frame(data, id, state) do
    case decode_message(data, id, state) do
      {:notification, message} ->
        if state.notify, do: state.notify.(message)
        :continue

      result ->
        result
    end
  end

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
        if Map.has_key?(message, "id"),
          do: {:error, :invalid_response},
          else: {:notification, message}

      _ ->
        {:error, :invalid_response}
    end
  end

  defp transport_error(%Mint.TransportError{reason: :timeout}), do: {:error, :timeout}
  defp transport_error(error), do: {:error, {:transport, error}}
end
