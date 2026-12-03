defmodule McpHouse.Client.Stdio do
  @moduledoc false

  use GenServer

  def start(executable, arguments) do
    case Application.ensure_all_started(:erlexec) do
      {:ok, _apps} -> GenServer.start(__MODULE__, {self(), executable, arguments})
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

  def close(server) do
    GenServer.stop(server)
  catch
    :exit, :noproc -> :ok
    :exit, {:noproc, _call} -> :ok
  end

  @impl true
  def init({owner, executable, arguments}) do
    Process.flag(:trap_exit, true)
    options = [:stdin, :stdout, :kill_group, {:group, 0}, {:kill_timeout, 1}]

    case :exec.run_link([executable | arguments], options) do
      {:ok, child, os_pid} ->
        {:ok,
         %{child: child, os_pid: os_pid, owner: Process.monitor(owner), buffer: "", pending: %{}}}

      {:error, reason} ->
        {:stop, {:stdio_start, reason}}
    end
  end

  @impl true
  def handle_call(
        {:exchange, body, response, timeout, recipient, token, dispatched},
        {caller, _tag},
        state
      ) do
    with true <- Process.alive?(caller),
         :ok <- authorize_dispatch(dispatched),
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

  defp authorize_dispatch(nil), do: :ok
  defp authorize_dispatch(dispatched), do: dispatched.()

  @impl true
  def handle_info({:stdout, os_pid, data}, %{os_pid: os_pid} = state) do
    {buffer, lines} = List.pop_at(:binary.split(state.buffer <> data, "\n", [:global]), -1)
    pending = Enum.reduce(lines, state.pending, &deliver/2)
    {:noreply, %{state | buffer: buffer, pending: pending}}
  end

  def handle_info({:EXIT, child, status}, %{child: child} = state) do
    pending = finish_pending(state.pending, {:error, {:stdio_exit, exit_status(status)}})
    {:stop, :normal, %{state | child: nil, pending: pending}}
  end

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{owner: monitor} = state),
    do: {:stop, :normal, state}

  def handle_info({:timeout, id}, state) do
    {:noreply, %{state | pending: reply(state.pending, id, {:error, :timeout})}}
  end

  @impl true
  def terminate(_reason, state) do
    finish_pending(state.pending, {:error, :stdio_closed})
    if state.child, do: shutdown(state.child)
    :ok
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

  defp deliver(line, pending) do
    case Jason.decode(line) do
      {:ok, %{"jsonrpc" => "2.0", "id" => id, "result" => result}} when is_map(result) ->
        reply(pending, id, {:ok, result, []})

      {:ok, %{"jsonrpc" => "2.0", "id" => id, "error" => error}} when is_map(error) ->
        reply(pending, id, {:error, {:rpc, error}})

      {:ok,
       %{"method" => "notifications/progress", "params" => %{"progressToken" => token}} = message}
      when not is_nil(token) ->
        for {_id, {recipient, _timer, ^token}} <- pending do
          send(recipient, {recipient, {:notification, message}})
        end

        pending

      _ ->
        pending
    end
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
