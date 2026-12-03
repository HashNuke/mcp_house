defmodule McpHouse.Client.HTTP do
  @moduledoc false

  alias McpHouse.Client.{Deadline, Limits, NetworkPolicy, SSE}
  alias McpHouse.Client.HTTP.{Dial, Pool}
  alias Mint.HTTP
  alias Plug.Conn.Utils

  def exchange(endpoint, method, headers, body, response, timeout, opts \\ [])
      when is_integer(timeout) and timeout > 0 do
    deadline = Keyword.get_lazy(opts, :deadline, fn -> Deadline.from_timeout(timeout) end)

    state = %{
      pool_key: pool_key(opts[:connection_ref], endpoint, opts[:long_lived]),
      reused: false,
      fresh_only: false,
      status: nil,
      mode: nil,
      headers: [],
      buffer: "",
      limits: Keyword.get(opts, :limits, %Limits{}),
      response_bytes: 0,
      stream_bytes: 0,
      idle_deadline: nil,
      deadline: deadline,
      last_event_id: nil,
      retry: 1_000,
      resume: Keyword.get(opts, :resume, false),
      notify: Keyword.get(opts, :on_notification),
      handle_request: Keyword.get(opts, :on_request),
      bounded_callbacks: Keyword.get(opts, :bounded_callbacks, false),
      authorize: Keyword.get(opts, :authorize),
      headers_phase: Keyword.get(opts, :request_headers_phase, :after_dns),
      prepare_request: Keyword.get(opts, :prepare_request),
      network_policy: Keyword.get(opts, :network_policy),
      admit: Keyword.get(opts, :admit),
      request_context: Keyword.get(opts, :request_context, %{}),
      submission: Keyword.get(opts, :submission),
      wire_attempt: Keyword.get(opts, :wire_attempt),
      capture_initialize: Keyword.get(opts, :capture_initialize, false),
      initialize_session: nil,
      dispatched: Keyword.get(opts, :on_dispatched),
      on_open: Keyword.get(opts, :on_open),
      long_lived: Keyword.get(opts, :long_lived),
      header_deadline: nil,
      stream_ready: false,
      on_frame: opts[:on_frame],
      batches: opts[:batches],
      on_closed_before_ack: Keyword.get(opts, :on_closed_before_ack)
    }

    send_request(
      endpoint,
      method,
      [{"accept-encoding", "identity"} | headers],
      body,
      response,
      deadline,
      state
    )
  end

  defp pool_key(nil, _, _), do: nil
  defp pool_key(_, _, mode) when not is_nil(mode), do: nil
  defp pool_key(ref, endpoint, _), do: {ref, endpoint.scheme, endpoint.host, endpoint.port}

  defp send_request(endpoint, method, headers, body, response, deadline, state) do
    context =
      Map.merge(state.request_context, %{
        endpoint: endpoint,
        http_method: method,
        deadline: deadline,
        resuming?: state.request_context[:purpose] == :resume or not is_nil(state.last_event_id)
      })

    state = %{state | request_context: context}

    result =
      with :ok <- check_deadline(deadline),
           :ok <- check_size(body_size(body), state.limits, :request_bytes),
           {:ok, wire_headers, targets} <- prepare_attempt(endpoint, state, headers, deadline) do
        endpoint
        |> request_once(
          method,
          wire_headers,
          body,
          response,
          deadline,
          state,
          targets
        )
        |> maybe_resume_after_disconnect(state)
      end

    if result == :retry_fresh do
      send_request(endpoint, method, headers, body, response, deadline, %{
        state
        | fresh_only: true
      })
    else
      result
      |> capture_initialize_error(state)
      |> maybe_resume(endpoint, headers, response, deadline)
    end
  end

  defp prepare_attempt(endpoint, state, headers, deadline) do
    dns_deadline = Deadline.cap(deadline, state.limits.dns_timeout)

    with {:ok, tls_opts} <- endpoint_options(endpoint, state.network_policy, dns_deadline) do
      dns_remaining = Deadline.remaining(dns_deadline)

      with :ok <- admission(state.prepare_request, state.request_context, deadline),
           {:ok, prepared} <- prepare_before_dns(state, headers, deadline),
           {:ok, addresses} <- addresses(endpoint, state, Deadline.cap(deadline, dns_remaining)),
           {:ok, wire} <- prepare_after_dns(state, prepared, deadline) do
        {:ok, wire, {addresses, tls_opts}}
      end
    end
  end

  defp endpoint_options(_endpoint, nil, _deadline), do: {:ok, []}

  defp endpoint_options(endpoint, policy, deadline) do
    policy_call(deadline, fn -> NetworkPolicy.endpoint_options(endpoint, policy) end)
  end

  defp addresses(
         endpoint,
         %{network_policy: nil, limits: %{dns_timeout: nil, connect_timeout: nil}},
         _deadline
       ),
       do: {:ok, [endpoint.host]}

  defp addresses(endpoint, state, deadline) do
    policy_call(deadline, fn -> NetworkPolicy.addresses(endpoint, state.network_policy) end)
  end

  defp policy_call(deadline, fun),
    do: Deadline.run(deadline, fun, {:error, {:network_policy, :policy_failed}})

  defp prepare_before_dns(%{request_context: %{purpose: :cleanup}}, headers, _deadline),
    do: {:ok, headers}

  defp prepare_before_dns(%{headers_phase: :before_dns} = state, headers, deadline),
    do: authorize(state, headers, deadline)

  defp prepare_before_dns(_state, headers, _deadline), do: {:ok, headers}

  defp prepare_after_dns(%{request_context: %{purpose: :cleanup}}, headers, _deadline),
    do: {:ok, headers}

  defp prepare_after_dns(%{headers_phase: :before_dns}, headers, _deadline), do: {:ok, headers}
  defp prepare_after_dns(state, headers, deadline), do: authorize(state, headers, deadline)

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
    connect_deadline = Deadline.cap(deadline, state.limits.connect_timeout)

    dial = fn -> checkout_or_connect(endpoint, targets, connect_deadline, state) end

    exchange = fn {conn, reused} ->
      exchange_socket(conn, endpoint, method, headers, body, response, deadline, %{
        state
        | reused: reused
      })
    end

    if state.bounded_callbacks or not is_nil(state.network_policy) or state.limits != %Limits{} do
      Dial.run(connect_deadline, dial, exchange)
    else
      with {:ok, conn} <- dial.(), do: exchange.(conn)
    end
  end

  defp checkout_or_connect(endpoint, {addresses, _} = targets, deadline, state) do
    key = unless state.fresh_only, do: state.pool_key

    case Pool.checkout(key, addresses, deadline) do
      {:ok, conn} ->
        {:ok, {conn, true}}

      :miss ->
        with {:ok, conn} <- connect(endpoint, targets, deadline, state.limits.connect_timeout),
             do: {:ok, {conn, false}}
    end
  end

  defp exchange_socket(conn, endpoint, method, headers, body, response, deadline, state) do
    with_socket(conn, state, fn ->
      with :ok <- stream_buffer(conn, endpoint.scheme, state.long_lived),
           {:ok, headers} <- finalize_headers(state, headers, deadline),
           :ok <- admit_request(state, deadline),
           :ok <- set_send_timeout(conn, endpoint.scheme, deadline, state.reused) do
        send_wire_request(conn, endpoint, method, headers, body, response, deadline, state)
      end
    end)
  end

  defp with_socket(conn, state, exchange) do
    case exchange.() do
      {:complete, latest, result} ->
        Pool.checkin(state.pool_key, latest, state.limits.keepalive_timeout, state.deadline)
        result

      result ->
        HTTP.close(conn)
        result
    end
  catch
    kind, reason ->
      HTTP.close(conn)
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  defp stream_buffer(_, _, nil), do: :ok
  defp stream_buffer(conn, scheme, _), do: set_socket_options(conn, scheme, buffer: 131_072)

  defp set_send_timeout(conn, scheme, deadline, reused?) do
    case Deadline.remaining(deadline) do
      0 ->
        {:error, :timeout}

      remaining ->
        case set_socket_options(conn, scheme, send_timeout: remaining) do
          {:error, {:transport, _}} when reused? -> :retry_fresh
          result -> result
        end
    end
  end

  defp set_socket_options(conn, scheme, opts) do
    transport = if scheme == "https", do: :ssl, else: :inet

    case transport.setopts(HTTP.get_socket(conn), opts) do
      :ok -> :ok
      {:error, reason} -> transport_error(%Mint.TransportError{reason: reason})
    end
  end

  defp connect(endpoint, {[address | rest], tls_opts}, deadline, phase_limit) do
    case Deadline.remaining(deadline) do
      0 ->
        {:error, :timeout}

      remaining ->
        timeout = if phase_limit, do: max(div(remaining, length(rest) + 1), 1), else: remaining

        case dial(endpoint, address, tls_opts, timeout) do
          {:error, _} when rest != [] ->
            connect(endpoint, {rest, tls_opts}, deadline, phase_limit)

          result ->
            result
        end
    end
  end

  defp dial(endpoint, address, tls_opts, timeout) do
    scheme = if endpoint.scheme == "https", do: :https, else: :http
    tls_opts = if scheme == :https, do: tls_opts, else: []

    transport_opts =
      [timeout: timeout, send_timeout: timeout, send_timeout_close: true] ++ tls_opts

    transport_opts =
      case address do
        {_, _, _, _} -> [inet6: false] ++ transport_opts
        {_, _, _, _, _, _, _, _} -> [inet6: true, inet4: false] ++ transport_opts
        _hostname -> transport_opts
      end

    opts = [mode: :passive, hostname: endpoint.host, transport_opts: transport_opts]

    case HTTP.connect(scheme, address, endpoint.port, opts) do
      {:ok, conn} ->
        {:ok, HTTP.put_private(conn, :peer_address, peer_address(conn, scheme, address))}

      {:error, error} ->
        transport_error(error)
    end
  end

  defp peer_address(conn, scheme, fallback) do
    transport = if scheme == :https, do: :ssl, else: :inet

    case transport.peername(HTTP.get_socket(conn)) do
      {:ok, {ip, _}} -> ip
      _ -> fallback
    end
  end

  defp send_wire_request(conn, endpoint, method, headers, body, response, deadline, state) do
    wire_id =
      case response do
        {:accepted, id} -> id
        id -> id
      end

    mark_write_attempt(state, method, wire_id)

    case HTTP.request(conn, method, path(endpoint), headers, body) do
      {:ok, conn, ref} ->
        mark_dispatched(state, method, wire_id)

        state =
          if method == "GET" and response not in [:document, :headers_only],
            do: %{
              state
              | header_deadline: Deadline.cap(deadline, state.limits.stream_handshake_timeout)
            },
            else: state

        receive_response(conn, ref, response, deadline, state)

      {:error, _conn, error} when state.reused ->
        if stale_write?(error), do: :retry_fresh, else: transport_error(error)

      {:error, _conn, error} ->
        transport_error(error)
    end
  end

  defp mark_write_attempt(state, "POST", id) when is_integer(id) do
    if state.submission, do: :atomics.put(state.submission, 1, 1)
    if state.wire_attempt, do: :atomics.put(state.wire_attempt, 1, id)
  end

  defp mark_write_attempt(_state, _method, _id), do: :ok

  defp admit_request(%{request_context: %{purpose: :cleanup}}, _deadline), do: :ok

  defp admit_request(state, deadline), do: admission(state.admit, state.request_context, deadline)

  defp admission(nil, _context, _deadline), do: :ok

  defp admission(admit, context, deadline) when is_function(admit, 1) do
    Deadline.run(deadline, fn -> call_admission(admit, context) end, {:error, :admission_failed})
  end

  defp admission(_invalid, _context, _deadline), do: {:error, :invalid_admission}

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
    deadline = if response == :subscription, do: current_deadline(state), else: deadline

    case Deadline.sleep(deadline, retry) do
      :ok ->
        resume_request(state, endpoint, headers, response, deadline, event_id)

      error ->
        capture_initialize_error(error, state)
    end
  end

  defp maybe_resume(result, _endpoint, _headers, _response, _deadline), do: result

  defp resume_request(state, endpoint, headers, response, deadline, event_id) do
    headers =
      Enum.reject(headers, fn {name, _} ->
        name in ["accept", "content-type", "last-event-id"]
      end)

    headers = [{"accept", "text/event-stream"} | headers]
    headers = if event_id in [nil, ""], do: headers, else: [{"last-event-id", event_id} | headers]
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
        response_bytes: 0,
        request_context: context,
        stream_ready: false,
        deadline: deadline,
        on_open: nil
    })
  end

  defp resume_purpose(:cleanup), do: :cleanup
  defp resume_purpose(_purpose), do: :resume

  defp path(%URI{path: path, query: nil}), do: path || "/"
  defp path(%URI{path: path, query: query}), do: (path || "/") <> "?" <> query

  defp receive_response(conn, ref, id, deadline, state) do
    read_deadline = current_deadline(state)

    case Deadline.remaining(read_deadline) do
      0 ->
        capture_initialize_error({:error, :timeout}, state)

      remaining ->
        result = HTTP.recv(conn, 0, remaining)

        if Deadline.remaining(read_deadline) > 0,
          do: handle_receive(result, ref, id, deadline, state),
          else: expired_read(result, ref, state)
    end
  end

  defp expired_read({:error, conn, _error, events}, ref, state),
    do: expired_read({:ok, conn, events}, ref, state)

  # The peer may have allocated a session in this read. Keep its ID for DELETE
  # without delivering an expired response or running any stream callbacks.
  defp expired_read({:ok, _conn, events}, ref, %{capture_initialize: true, mode: nil} = state) do
    state =
      Enum.reduce_while(events, state, fn
        {:status, ^ref, status}, acc ->
          {:cont, %{acc | status: status}}

        {:headers, ^ref, headers}, %{status: 200} = acc ->
          {:halt, track_initialize_session(acc, headers)}

        _, acc ->
          {:cont, acc}
      end)

    capture_initialize_error({:error, :timeout}, state)
  end

  defp expired_read(_result, _ref, state), do: capture_initialize_error({:error, :timeout}, state)

  defp handle_receive({:ok, conn, events}, ref, id, deadline, state) do
    case consume(events, ref, id, state) do
      {:more, state} ->
        receive_response(conn, ref, id, deadline, state)

      result ->
        if state.pool_key && HTTP.open?(conn) && {:done, ref} in events,
          do: {:complete, conn, result},
          else: result
    end
  end

  defp handle_receive({:error, _conn, error, events}, ref, id, _deadline, state) do
    case consume(events, ref, id, state) do
      {:more, state} -> capture_initialize_error(receive_failure(error, state), state)
      result -> capture_initialize_error(result, state)
    end
  end

  defp receive_failure(error, %{reused: true, status: nil, request_context: context}) do
    if context[:rpc_method] != "tools/call" and retryable_disconnect?(error),
      do: :retry_fresh,
      else: transport_error(error)
  end

  defp receive_failure(error, %{mode: :sse} = state) do
    if retryable_disconnect?(error), do: stream_ended(state), else: transport_error(error)
  end

  defp receive_failure(error, _state), do: transport_error(error)

  defp stale_write?(%Mint.HTTPError{reason: reason})
       when reason in [:closed, :closed_for_writing, :unprocessed], do: true

  defp stale_write?(%Mint.TransportError{reason: :epipe}), do: true
  defp stale_write?(error), do: retryable_disconnect?(error)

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

  defp handle_event({:headers, ref, _headers}, ref, _id, %{status: status} = state)
       when status in 100..199 and status != 101, do: {:more, state}

  defp handle_event({:headers, ref, _headers}, ref, {:accepted, _}, %{status: 202}), do: :ok

  defp handle_event({:headers, ref, _headers}, ref, :notification, %{status: 202}),
    do: :ok

  defp handle_event({:headers, ref, _headers}, ref, :delete, %{status: status})
       when status in 200..299 or status in [404, 405],
       do: :ok

  defp handle_event({:headers, ref, headers}, ref, :headers_only, %{status: status}),
    do: {:ok, status, headers}

  defp handle_event({:headers, ref, headers}, ref, :document, state),
    do: response_mode(headers, :document, state)

  defp handle_event({:headers, ref, _headers}, ref, id, %{
         status: 404,
         request_context: %{session_id: session}
       })
       when is_integer(id) and is_binary(session),
       do: {:error, {:http, 404}}

  defp handle_event({:headers, ref, _headers}, ref, :subscription, %{status: status})
       when status != 200, do: {:error, {:http, status}}

  defp handle_event({:headers, ref, headers}, ref, id, %{mode: nil} = state) do
    state = track_initialize_session(%{state | header_deadline: nil}, headers)
    {_, content_type} = List.keyfind(headers, "content-type", 0, {nil, ""})

    case Utils.media_type(content_type) do
      {:ok, "text", "event-stream", _params} ->
        with {:more, state} <- response_mode(headers, :sse, state), do: open_stream(state)

      _ when id == :subscription ->
        {:error, :invalid_response}

      {:ok, "application", "json", _params} ->
        response_mode(headers, :json, state)

      _ ->
        capture_initialize_error({:error, {:http, state.status}}, %{state | headers: headers})
    end
  end

  defp handle_event({:data, ref, chunk}, ref, id, %{mode: :sse} = state) do
    with {:ok, state} <- count_response_bytes(state, chunk),
         {:ok, state} <- count_stream_bytes(state, chunk),
         {:ok, frames, pending} <-
           SSE.bounded_frames(state.buffer, chunk, state.limits.sse_frame_bytes) do
      consume_frames(frames, id, %{state | buffer: pending, idle_deadline: idle_deadline(state)})
    end
  end

  defp handle_event({:data, ref, data}, ref, _id, state) do
    with {:ok, state} <- count_response_bytes(state, data),
         {:ok, state} <- count_resumed_bytes(state, data) do
      {:more, %{state | buffer: state.buffer <> data}}
    end
  end

  defp handle_event({:done, ref}, ref, :document, state),
    do: {:ok, state.status, state.headers, state.buffer}

  defp handle_event({:done, ref}, ref, _id, %{mode: :sse} = state),
    do: stream_ended(state)

  defp handle_event({:done, ref}, ref, id, %{mode: :json} = state) do
    decoded = Jason.decode(state.buffer)

    result =
      case decoded do
        {:ok, batch} when is_list(batch) and state.batches == true ->
          decoded_frame(decoded, id, state)

        _ ->
          decode_message(decoded, id, state)
      end

    case result do
      {:more, _} -> {:error, :invalid_response}
      {:notification, _message} -> {:error, :invalid_response}
      {:server_request, _message} -> {:error, :invalid_response}
      result -> complete_response(result, state)
    end
  end

  defp handle_event({:done, ref}, ref, _id, state), do: {:error, {:http, state.status}}
  defp handle_event({:error, ref, error}, ref, _id, state), do: receive_failure(error, state)
  defp handle_event(_event, _ref, _id, state), do: {:more, state}

  defp response_mode(headers, mode, state) do
    case for({"content-encoding", encoding} <- headers, do: String.downcase(encoding, :ascii)) do
      values when values in [[], ["identity"]] -> {:more, %{state | headers: headers, mode: mode}}
      _ -> capture_initialize_error({:error, :unsupported_content_encoding}, state)
    end
  end

  defp body_size(nil), do: 0
  defp body_size(body), do: byte_size(body)

  defp check_size(size, limits, key) do
    if size <= Map.fetch!(limits, key), do: :ok, else: {:error, {:size_limit, key}}
  end

  defp count_response_bytes(state, data) do
    size = state.response_bytes + byte_size(data)

    with :ok <- check_size(size, state.limits, :response_bytes),
         do: {:ok, %{state | response_bytes: size}}
  end

  defp count_stream_bytes(state, data) do
    size = state.stream_bytes + byte_size(data)

    with :ok <- check_size(size, state.limits, :sse_stream_bytes),
         do: {:ok, %{state | stream_bytes: size}}
  end

  defp count_resumed_bytes(%{request_context: %{resuming?: true}} = state, data),
    do: count_stream_bytes(state, data)

  defp count_resumed_bytes(state, _data), do: {:ok, state}

  defp consume_frames(frames, :legacy_stream, state) do
    Enum.reduce_while(frames, {:more, state}, fn frame, acc ->
      case state.on_frame.(frame) do
        :ok -> {:cont, acc}
        error -> {:halt, error}
      end
    end)
  end

  defp consume_frames(frames, id, state) do
    Enum.reduce_while(frames, {:more, state}, fn frame, {:more, current} ->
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

  defp stream_ended(
         %{resume: true, long_lived: :sse, stream_ready: true, last_event_id: id} = state
       )
       when id in [nil, ""],
       do: {:resume, state}

  defp stream_ended(%{resume: true, last_event_id: id} = state)
       when is_binary(id) and id != "" do
    if Regex.match?(~r/\A[\x20-\x7e]+\z/, id),
      do: {:resume, state},
      else: {:error, :incomplete_stream}
  end

  defp stream_ended(_state), do: {:error, :incomplete_stream}

  defp stream_frame(data, _id, state) when data in [nil, ""], do: {:more, state}

  defp stream_frame(data, id, state), do: decoded_frame(Jason.decode(data), id, state)

  defp decoded_frame({:ok, [_ | _] = batch}, id, %{batches: true} = state) do
    # Deliver side messages before releasing the caller with its correlated reply.
    {replies, events} =
      Enum.split_with(batch, &(is_map(&1) and &1["id"] == id and not Map.has_key?(&1, "method")))

    Enum.reduce_while(events ++ replies, {:more, state}, fn message, {:more, current} ->
      case single_frame({:ok, message}, id, current) do
        {:more, _} = more -> {:cont, more}
        result -> {:halt, result}
      end
    end)
  end

  defp decoded_frame(decoded, id, state), do: single_frame(decoded, id, state)

  defp single_frame(decoded, id, state) do
    case decode_message(decoded, id, state) do
      {:notification, message} -> notify(message, state)
      {:server_request, message} -> answer_request(message, state)
      result -> complete_response(result, state)
    end
  end

  defp answer_request(message, %{handle_request: handler} = state) when is_function(handler, 3) do
    context =
      if state.initialize_session,
        do: Map.put(state.request_context, :session_id, state.initialize_session),
        else: state.request_context

    case handler.(message, context, current_deadline(state)) do
      :ok -> {:more, state}
      {:error, _reason} = error -> error
    end
  end

  defp answer_request(_message, _state), do: {:error, :invalid_response}

  defp notify(message, %{notify: {handler, context}} = state) do
    case stream_callback(state, fn -> handler.(message, context) end) do
      {:ok, context} ->
        {:more,
         %{state | notify: {handler, context}, stream_ready: state.long_lived == :after_ack}}

      {:error, _reason} = error ->
        error
    end
  end

  defp notify(message, state) do
    optional_stream_callback(state, state.notify, [message], {:more, state})
  end

  defp open_stream(%{status: status, long_lived: mode})
       when mode in [:sse, :after_ack] and status not in 200..299,
       do: {:error, {:http, status}}

  defp open_stream(state) do
    opened = %{
      state
      | stream_ready: state.long_lived == :sse,
        idle_deadline: idle_deadline(state)
    }

    optional_stream_callback(state, state.on_open, [], {:more, opened})
  end

  defp idle_deadline(state), do: Deadline.from_timeout(state.limits.stream_idle_timeout)
  defp current_deadline(%{stream_ready: true, idle_deadline: deadline}), do: deadline
  defp current_deadline(%{header_deadline: deadline}) when is_integer(deadline), do: deadline
  defp current_deadline(%{deadline: deadline}), do: deadline

  defp optional_stream_callback(_state, nil, _args, result), do: result

  defp optional_stream_callback(state, callback, args, result) do
    stream_callback(state, fn ->
      apply(callback, args)
      result
    end)
  end

  defp stream_callback(%{bounded_callbacks: true} = state, callback),
    do: Deadline.run(current_deadline(state), callback, {:error, :stream_callback_failed})

  defp stream_callback(_state, callback), do: callback.()

  defp complete_response(
         {:ok, _result, _headers} = result,
         %{long_lived: :after_ack, stream_ready: false} = state
       ) do
    optional_stream_callback(state, state.on_closed_before_ack, [%{}], result)
  end

  defp complete_response(result, _state), do: result

  defp decode_message(
         decoded,
         id,
         %{status: status, headers: headers, submission: submission} = state
       ) do
    case decoded do
      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "error" => error} = message}
      when is_map(error) or not is_nil(submission) ->
        decode_rpc_error(message, error, status, submission)

      _ when status not in 200..299 ->
        {:error, {:http, status}}

      {:ok, %{"jsonrpc" => "2.0", "id" => ^id, "result" => _, "method" => _}}
      when not is_nil(submission) ->
        {:error, :invalid_response}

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
       when is_integer(code) and is_binary(detail) and not is_map_key(message, "result") and
              not is_map_key(message, "method"),
       do: correlated_rpc_error(error, status)

  defp decode_rpc_error(_message, _error, _status, _submission),
    do: {:error, :invalid_response}

  defp rpc_error(%{"code" => -32_020} = error, 400), do: {:error, {:http_header_mismatch, error}}
  defp rpc_error(error, _status), do: {:error, {:rpc, error}}

  defp correlated_rpc_error(%{"code" => -32_020} = error, 400),
    do: {:error, {:http_header_mismatch, error}}

  defp correlated_rpc_error(error, _status), do: {:error, {:correlated_rpc, error}}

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
