defmodule McpHouse.Client.HTTP do
  @moduledoc false

  alias McpHouse.Client.{Deadline, NetworkPolicy, SSE}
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
      handle_request: Keyword.get(opts, :on_request),
      authorize: Keyword.get(opts, :authorize),
      network_policy: Keyword.get(opts, :network_policy),
      admit: Keyword.get(opts, :admit),
      request_context: Keyword.get(opts, :request_context, %{}),
      submission: Keyword.get(opts, :submission),
      capture_initialize: Keyword.get(opts, :capture_initialize, false),
      initialize_session: nil,
      dispatched: Keyword.get(opts, :on_dispatched),
      on_open: Keyword.get(opts, :on_open),
      long_lived: Keyword.get(opts, :long_lived),
      stream_ready: false,
      on_closed_before_ack: Keyword.get(opts, :on_closed_before_ack)
    }

    send_request(endpoint, method, headers, body, response, deadline, state)
  end

  defp send_request(endpoint, method, headers, body, response, deadline, state) do
    context =
      Map.merge(state.request_context, %{
        endpoint: endpoint,
        http_method: method,
        resuming?: not is_nil(state.last_event_id)
      })

    state = %{state | request_context: context}

    result =
      with :ok <- check_deadline(deadline),
           {:ok, addresses, tls_opts} <- targets(endpoint, state.network_policy, deadline),
           {:ok, wire_headers} <- prepare_headers(state, headers, deadline) do
        endpoint
        |> request_once(
          method,
          wire_headers,
          body,
          response,
          deadline,
          state,
          {addresses, tls_opts}
        )
        |> maybe_resume_after_disconnect(state)
        |> maybe_resume(endpoint, headers, response, deadline)
      end

    capture_initialize_error(result, state)
  end

  defp targets(endpoint, nil, _deadline), do: NetworkPolicy.targets(endpoint, nil)

  defp targets(endpoint, policy, deadline) do
    Deadline.run(deadline, fn -> NetworkPolicy.targets(endpoint, policy) end, {
      :error,
      {:network_policy, :policy_failed}
    })
  end

  defp prepare_headers(%{request_context: %{purpose: :cleanup}}, headers, _deadline),
    do: {:ok, headers}

  defp prepare_headers(state, headers, deadline), do: authorize(state, headers, deadline)

  defp finalize_headers(%{request_context: %{purpose: :cleanup}} = state, headers, deadline),
    do: authorize(state, headers, deadline)

  defp finalize_headers(_state, headers, _deadline), do: {:ok, headers}

  defp authorize(%{authorize: nil}, headers, _deadline), do: {:ok, headers}

  defp authorize(%{authorize: authorize, request_context: context}, headers, deadline),
    do: authorize.(context, headers, deadline)

  defp maybe_resume_after_disconnect({:error, {:transport, error}} = result, state) do
    if retryable_disconnect?(error) and state.last_event_id do
      stream_ended(state)
    else
      result
    end
  end

  defp maybe_resume_after_disconnect(result, _state), do: result

  defp request_once(endpoint, method, headers, body, response, deadline, state, targets) do
    with {:ok, conn} <- connect(endpoint, targets, deadline) do
      try do
        with {:ok, headers} <- finalize_headers(state, headers, deadline),
             :ok <- admit_request(state, deadline),
             :ok <- check_deadline(deadline) do
          send_wire_request(conn, endpoint, method, headers, body, response, deadline, state)
        end
      after
        HTTP.close(conn)
      end
    end
  end

  defp connect(endpoint, {[address | rest], tls_opts}, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0,
      do: dial(endpoint, address, rest, tls_opts, deadline, remaining),
      else: {:error, :timeout}
  end

  defp dial(endpoint, address, rest, tls_opts, deadline, remaining) do
    scheme = if endpoint.scheme == "https", do: :https, else: :http
    tls_opts = if scheme == :https, do: tls_opts, else: []

    transport_opts = [timeout: remaining, send_timeout: remaining] ++ tls_opts

    transport_opts =
      if is_tuple(address) and tuple_size(address) == 8,
        do: [inet6: true, inet4: false] ++ transport_opts,
        else: transport_opts

    opts = [mode: :passive, hostname: endpoint.host, transport_opts: transport_opts]

    case HTTP.connect(scheme, address, endpoint.port, opts) do
      {:ok, conn} -> {:ok, conn}
      {:error, error} when rest == [] -> transport_error(error)
      {:error, _error} -> connect(endpoint, {rest, tls_opts}, deadline)
    end
  end

  defp send_wire_request(conn, endpoint, method, headers, body, response, deadline, state) do
    if state.submission && method == "POST", do: :atomics.put(state.submission, 1, 1)

    case HTTP.request(conn, method, path(endpoint), headers, body) do
      {:ok, conn, ref} ->
        mark_dispatched(state, method, response)
        receive_response(conn, ref, response, deadline, state)

      {:error, _conn, error} ->
        transport_error(error)
    end
  end

  defp admit_request(%{admit: nil}, _deadline), do: :ok
  defp admit_request(%{request_context: %{purpose: :cleanup}}, _deadline), do: :ok

  defp admit_request(%{admit: admit, request_context: context}, deadline)
       when is_function(admit, 1) do
    Deadline.run(deadline, fn -> call_admission(admit, context) end, {:error, :admission_failed})
  end

  defp admit_request(_state, _deadline), do: {:error, :invalid_admission}

  defp call_admission(admit, context) do
    case admit.(context) do
      :ok -> :ok
      {:error, reason} when is_atom(reason) -> {:error, {:admission_denied, reason}}
      _ -> {:error, :invalid_admission}
    end
  rescue
    _error -> {:error, :admission_failed}
  catch
    _kind, _reason -> {:error, :admission_failed}
  end

  defp check_deadline(deadline) do
    if System.monotonic_time(:millisecond) < deadline, do: :ok, else: {:error, :timeout}
  end

  defp mark_dispatched(%{dispatched: dispatch}, "POST", id)
       when is_function(dispatch, 1) and is_integer(id),
       do: dispatch.(id)

  defp mark_dispatched(_state, _method, _response), do: :ok

  defp maybe_resume({:resume, state}, endpoint, headers, response, deadline) do
    %{last_event_id: event_id, retry: retry} = state

    if retry < deadline - System.monotonic_time(:millisecond) do
      Process.sleep(retry)

      headers =
        Enum.reject(headers, fn {name, _} ->
          name in ["accept", "content-type", "last-event-id"]
        end)

      headers = [{"accept", "text/event-stream"}, {"last-event-id", event_id} | headers]
      headers = put_initialize_session(headers, state)
      context = Map.update(state.request_context, :purpose, :resume, &resume_purpose/1)

      context =
        if state.initialize_session,
          do: Map.put(context, :session_id, state.initialize_session),
          else: context

      send_request(endpoint, "GET", headers, nil, response, deadline, %{
        state
        | status: nil,
          headers: [],
          mode: nil,
          buffer: "",
          request_context: context
      })
    else
      capture_initialize_error({:error, :timeout}, state)
    end
  end

  defp maybe_resume(result, _endpoint, _headers, _response, _deadline), do: result

  defp resume_purpose(:cleanup), do: :cleanup
  defp resume_purpose(_purpose), do: :resume

  defp path(%URI{path: path, query: nil}), do: path || "/"
  defp path(%URI{path: path, query: query}), do: (path || "/") <> "?" <> query

  defp receive_response(conn, ref, id, deadline, state) do
    remaining =
      if state.stream_ready,
        do: :infinity,
        else: deadline - System.monotonic_time(:millisecond)

    if remaining == :infinity or remaining > 0 do
      conn
      |> HTTP.recv(0, remaining)
      |> handle_receive(ref, id, deadline, state)
    else
      capture_initialize_error({:error, :timeout}, state)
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
      {:more, state} -> capture_initialize_error(receive_failure(error, state), state)
      result -> capture_initialize_error(result, state)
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
      result -> capture_initialize_error(result, state)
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
    state = track_initialize_session(state, headers)
    {_, content_type} = List.keyfind(headers, "content-type", 0, {nil, ""})

    case Utils.media_type(content_type) do
      {:ok, "text", "event-stream", _params} ->
        open_stream(%{state | mode: :sse, headers: headers})

      {:ok, "application", "json", _params} ->
        {:more, %{state | mode: :json, headers: headers}}

      _ ->
        capture_initialize_error({:error, {:http, state.status}}, %{state | headers: headers})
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
        {:more, state} -> {:cont, {:more, state}}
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
      {:server_request, _message} -> {:error, :invalid_response}
      result -> complete_response(result, state)
    end
  end

  defp handle_event({:done, ref}, ref, _id, state), do: {:error, {:http, state.status}}
  defp handle_event({:error, ref, error}, ref, _id, state), do: receive_failure(error, state)
  defp handle_event(_event, _ref, _id, state), do: {:more, state}

  def session_id(headers) do
    case for({"mcp-session-id", value} <- headers, do: value) do
      [value] -> if byte_size(value) > 0 and Regex.match?(~r/\A[\x21-\x7e]+\z/, value), do: value
      _ -> nil
    end
  end

  defp capture_initialize_error({:error, {:initialize_failed, _, _}} = result, _state), do: result

  defp capture_initialize_error(
         {:error, reason},
         %{initialize_session: id}
       )
       when is_binary(id),
       do: {:error, {:initialize_failed, reason, id}}

  defp capture_initialize_error(result, _state), do: result

  defp track_initialize_session(
         %{capture_initialize: true, status: 200, initialize_session: nil} = state,
         headers
       ),
       do: %{state | initialize_session: session_id(headers)}

  defp track_initialize_session(state, _headers), do: state

  defp put_initialize_session(headers, %{initialize_session: id}) when is_binary(id) do
    [{"mcp-session-id", id} | Enum.reject(headers, fn {name, _} -> name == "mcp-session-id" end)]
  end

  defp put_initialize_session(headers, _state), do: headers

  defp stream_ended(%{resume: true, last_event_id: id} = state)
       when is_binary(id) and id != "" do
    if Regex.match?(~r/\A[\x20-\x7e]+\z/, id),
      do: {:resume, state},
      else: {:error, :incomplete_stream}
  end

  defp stream_ended(_state), do: {:error, :incomplete_stream}

  defp stream_frame(data, _id, state) when data in [nil, ""], do: {:more, state}

  defp stream_frame(data, id, state) do
    case decode_message(data, id, state) do
      {:notification, message} -> notify(message, state)
      {:server_request, message} -> answer_request(message, state)
      result -> complete_response(result, state)
    end
  end

  defp answer_request(message, %{handle_request: handler} = state) when is_function(handler, 1) do
    case handler.(message) do
      :ok -> {:more, state}
      {:error, _reason} = error -> error
    end
  end

  defp answer_request(_message, _state), do: {:error, :invalid_response}

  defp notify(message, %{notify: {handler, context}} = state) do
    case handler.(message, context) do
      {:ok, context} ->
        {:more,
         %{state | notify: {handler, context}, stream_ready: state.long_lived == :after_ack}}

      {:error, _reason} = error ->
        error
    end
  end

  defp notify(message, state) do
    if state.notify, do: state.notify.(message)
    {:more, state}
  end

  defp open_stream(%{status: status, long_lived: mode})
       when mode in [:sse, :after_ack] and status not in 200..299,
       do: {:error, {:http, status}}

  defp open_stream(state) do
    if state.on_open, do: state.on_open.()
    {:more, %{state | stream_ready: state.long_lived == :sse}}
  end

  defp complete_response(
         {:ok, _result, _headers} = result,
         %{long_lived: :after_ack, stream_ready: false} = state
       ) do
    if state.on_closed_before_ack, do: state.on_closed_before_ack.(%{})
    result
  end

  defp complete_response(result, _state), do: result

  defp decode_message(
         data,
         id,
         %{status: status, headers: headers, submission: submission} = state
       ) do
    case Jason.decode(data) do
      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "error" => error} = message}
      when is_map(error) or not is_nil(submission) ->
        decode_rpc_error(message, error, status, submission)

      _ when status not in 200..299 ->
        {:error, {:http, status}}

      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "result" => result}} when is_map(result) ->
        {:ok, result, put_initialize_session(headers, state)}

      {:ok, %{"jsonrpc" => "2.0", "method" => method} = message} when is_binary(method) ->
        decode_server_message(message)

      _ ->
        {:error, :invalid_response}
    end
  end

  defp decode_rpc_error(message, error, status, nil) when is_map(message),
    do: rpc_error(error, status)

  defp decode_rpc_error(
         message,
         %{"code" => code, "message" => detail} = error,
         status,
         _submission
       )
       when is_integer(code) and is_binary(detail) and not is_map_key(message, "result"),
       do: rpc_error(error, status)

  defp decode_rpc_error(_message, _error, _status, _submission),
    do: {:error, :invalid_response}

  defp rpc_error(%{"code" => -32_020} = error, 400), do: {:error, {:http_header_mismatch, error}}
  defp rpc_error(error, _status), do: {:error, {:rpc, error}}

  defp decode_server_message(message) do
    case Map.fetch(message, "id") do
      {:ok, id} when is_integer(id) or is_binary(id) -> {:server_request, message}
      :error -> {:notification, message}
      _ -> {:error, :invalid_response}
    end
  end

  defp transport_error(%Mint.TransportError{reason: :timeout}), do: {:error, :timeout}
  defp transport_error(error), do: {:error, {:transport, error}}
end
