defmodule McpHouse.Client.Stdio do
  @moduledoc false

  use GenServer

  def start(executable, arguments) do
    case Application.ensure_all_started(:erlexec) do
      {:ok, _apps} -> GenServer.start(__MODULE__, {self(), executable, arguments})
      {:error, reason} -> {:error, {:stdio_start, reason}}
    end
  end

  def exchange(server, body, response, timeout) do
    GenServer.call(server, {:exchange, body, response, timeout}, :infinity)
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
  def handle_call({:exchange, body, response, timeout}, from, state) do
    case :exec.send(state.child, body <> "\n") do
      :ok when response == :notification ->
        {:reply, :ok, state}

      :ok ->
        timer = Process.send_after(self(), {:timeout, response}, timeout)
        pending = Map.put(state.pending, response, {from, timer})
        {:noreply, %{state | pending: pending}}

      {:error, _reason} ->
        {:reply, {:error, :stdio_closed}, state}
    end
  end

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

      _ ->
        pending
    end
  end

  defp reply(pending, id, result) do
    case Map.pop(pending, id) do
      {{from, timer}, remaining} ->
        Process.cancel_timer(timer)
        GenServer.reply(from, result)
        remaining

      {nil, remaining} ->
        remaining
    end
  end

  defp finish_pending(pending, result) do
    Enum.reduce(Map.keys(pending), pending, &reply(&2, &1, result))
  end
end
