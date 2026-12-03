defmodule McpHouse.Client.Stdio do
  @moduledoc false

  unless Code.ensure_loaded?(:exec) do
    @compile {:no_warn_undefined, :exec}
  end

  use GenServer

  def start(executable, arguments, limit \\ 16_777_216) do
    case Application.ensure_all_started(:erlexec) do
      {:ok, _apps} -> GenServer.start(__MODULE__, {self(), executable, arguments, limit})
      {:error, reason} -> {:error, {:stdio_start, reason}}
    end
  end

  def exchange(server, body, response, timeout, notify \\ nil, dispatched \\ nil) do
    monitor = Process.monitor(server)
    recipient = :erlang.alias()
    token = if is_function(notify, 1), do: progress_token(body)

    try do
      request = {:exchange, body, response, timeout, recipient, token, dispatched}

      case GenServer.call(server, request, :infinity) do
        :pending -> receive_response(server, monitor, recipient, notify)
        result -> result
      end
    catch
      :exit, {:noproc, _call} -> {:error, :stdio_closed}
      :exit, {:normal, _call} -> {:error, :stdio_closed}
    after
      :erlang.unalias(recipient)
      Process.demonitor(monitor, [:flush])
      flush_responses(recipient)
    end
  end

  defp receive_response(server, monitor, recipient, notify) do
    receive do
      {^recipient, {:notification, message}} ->
        notify.(message)
        receive_response(server, monitor, recipient, notify)

      {^recipient, {:response, result}} ->
        result

      {:DOWN, ^monitor, :process, ^server, _reason} ->
        {:error, :stdio_closed}
    end
  end

  defp flush_responses(recipient) do
    receive do
      {^recipient, _response} -> flush_responses(recipient)
    after
      0 -> :ok
    end
  end

  defp progress_token(body) do
    case Jason.decode(body) do
      {:ok, %{"params" => %{"_meta" => %{"progressToken" => token}}}} -> token
      _ -> nil
    end
  end

  def handle_peer_requests(server, handler, revision \\ nil) do
    GenServer.call(server, {:handle_requests, handler, revision})
  catch
    :exit, {:noproc, _call} -> {:error, :stdio_closed}
    :exit, {:normal, _call} -> {:error, :stdio_closed}
  end

  def close(server) do
    GenServer.stop(server)
  catch
    :exit, :noproc -> :ok
    :exit, {:noproc, _call} -> :ok
  end

  @impl true
  def init({owner, executable, arguments, limit}) do
    Process.flag(:trap_exit, true)
    options = [:stdin, :stdout, :kill_group, {:group, 0}, {:kill_timeout, 1}]

    case :exec.run_link([executable | arguments], options) do
      {:ok, child, os_pid} ->
        {:ok,
         %{
           child: child,
           os_pid: os_pid,
           owner: Process.monitor(owner),
           buffer: [],
           bytes: 0,
           limit: limit,
           pending: %{},
           request_handler: nil,
           batches: false,
           response_workers: %{}
         }}

      {:error, reason} ->
        {:stop, {:stdio_start, reason}}
    end
  end

  @impl true
  def handle_call({:handle_requests, handler, revision}, _from, state),
    do: {:reply, :ok, %{state | request_handler: handler, batches: revision == "2025-03-26"}}

  def handle_call(
        {:exchange, body, response, timeout, recipient, token, dispatched},
        {caller, _tag},
        state
      ) do
    with true <- Process.alive?(caller),
         :ok <- authorize_dispatch(dispatched, response),
         :ok <- :exec.send(state.child, body <> "\n") do
      if response == :notification do
        {:reply, :ok, state}
      else
        timer = Process.send_after(self(), {:timeout, response}, timeout)
        pending = Map.put(state.pending, response, {recipient, timer, token})
        {:reply, :pending, %{state | pending: pending}}
      end
    else
      :skip -> {:reply, {:error, :cancelled}, state}
      false -> {:reply, {:error, :cancelled}, state}
      {:error, _reason} -> {:reply, {:error, :stdio_closed}, state}
    end
  end

  defp authorize_dispatch(nil, _response), do: :ok
  defp authorize_dispatch(dispatched, response), do: dispatched.(response)

  @impl true
  def handle_info({:stdout, os_pid, data}, %{os_pid: os_pid} = state) do
    consume(:binary.split(data, "\n", [:global]), state)
  end

  def handle_info({:EXIT, child, status}, %{child: child} = state) do
    pending = finish_pending(state.pending, {:error, {:stdio_exit, exit_status(status)}})
    {:stop, :normal, %{state | child: nil, pending: pending}}
  end

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{owner: monitor} = state),
    do: {:stop, :normal, state}

  def handle_info({:peer_response, id, worker, {:ok, response}}, state) do
    if state.response_workers[id] == worker, do: :exec.send(state.child, response <> "\n")
    {:noreply, state}
  end

  def handle_info({:peer_response, _id, _worker, {:error, _error}}, state), do: {:noreply, state}

  def handle_info({:DOWN, _monitor, :process, worker, _reason}, state) do
    workers = Map.reject(state.response_workers, fn {_id, pid} -> pid == worker end)
    {:noreply, %{state | response_workers: workers}}
  end

  def handle_info({:timeout, id}, state) do
    {:noreply, %{state | pending: reply(state.pending, id, {:error, :timeout})}}
  end

  @impl true
  def terminate(_reason, state) do
    finish_pending(state.pending, {:error, :stdio_closed})
    Enum.each(Map.values(state.response_workers), &Process.exit(&1, :kill))
    if state.child, do: shutdown(state.child)
    :ok
  end

  defp consume([part | _], state) when byte_size(part) + state.bytes > state.limit do
    pending = finish_pending(state.pending, {:error, {:size_limit, :response_bytes}})
    {:stop, :normal, %{state | pending: pending}}
  end

  defp consume([""], state), do: {:noreply, state}

  defp consume([part], state),
    do: {:noreply, %{state | buffer: [part | state.buffer], bytes: state.bytes + byte_size(part)}}

  defp consume([part | rest], state) do
    line = state.buffer |> Enum.reverse([part]) |> IO.iodata_to_binary()
    consume(rest, deliver(line, %{state | buffer: [], bytes: 0}))
  end

  defp shutdown(child) do
    :exec.send(child, :eof)

    receive do
      {:EXIT, ^child, _status} -> :ok
    after
      200 ->
        :exec.stop(child)

        receive do
          {:EXIT, ^child, _status} -> :ok
        after
          2_000 -> :ok
        end
    end
  end

  defp exit_status(:normal), do: 0

  defp exit_status({:exit_status, status}) do
    case :exec.status(status) do
      {:status, code} -> code
      {:signal, signal, _core_dump} -> signal
    end
  end

  defp exit_status(status), do: status

  defp deliver(line, state) do
    case Jason.decode(line) do
      {:ok, batch} when state.batches and is_list(batch) ->
        Enum.reduce(batch, state, &deliver_message/2)

      {:ok, message} ->
        deliver_message(message, state)

      _ ->
        state
    end
  end

  defp deliver_message(message, state) do
    case message do
      %{"jsonrpc" => "2.0", "id" => id, "result" => result} when is_map(result) ->
        %{state | pending: reply(state.pending, id, {:ok, result, []})}

      %{"jsonrpc" => "2.0", "id" => id, "error" => error} when is_map(error) ->
        %{state | pending: reply(state.pending, id, {:error, {:rpc, error}})}

      %{"jsonrpc" => "2.0", "id" => id, "method" => method} = message
      when (is_integer(id) or is_binary(id)) and is_binary(method) ->
        answer_request(state, message)

      %{"method" => "notifications/cancelled", "params" => %{"requestId" => id}} ->
        cancel_peer_request(state, id)

      %{"method" => "notifications/progress", "params" => %{"progressToken" => token}} = message
      when not is_nil(token) ->
        forward_progress(state, message, token)

      _ ->
        state
    end
  end

  defp forward_progress(state, message, token) do
    for {_id, {recipient, _timer, ^token}} <- state.pending do
      send(recipient, {recipient, {:notification, message}})
    end

    state
  end

  defp answer_request(%{request_handler: nil} = state, _message), do: state

  defp answer_request(state, %{"id" => id} = message) do
    transport = self()
    handler = state.request_handler

    {:ok, worker} =
      Task.Supervisor.start_child(McpHouse.Client.Operations, fn ->
        send(transport, {:peer_response, id, self(), handler.(message)})
      end)

    Process.monitor(worker)
    %{state | response_workers: Map.put(state.response_workers, id, worker)}
  end

  defp cancel_peer_request(state, id) do
    {worker, remaining} = Map.pop(state.response_workers, id)
    if worker, do: Process.exit(worker, :kill)
    %{state | response_workers: remaining}
  end

  defp reply(pending, id, result) do
    case Map.pop(pending, id) do
      {{recipient, timer, _token}, remaining} ->
        Process.cancel_timer(timer)
        send(recipient, {recipient, {:response, result}})
        remaining

      {nil, remaining} ->
        remaining
    end
  end

  defp finish_pending(pending, result) do
    Enum.reduce(Map.keys(pending), pending, &reply(&2, &1, result))
  end
end
