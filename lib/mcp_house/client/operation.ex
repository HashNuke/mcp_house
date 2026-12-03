defmodule McpHouse.Client.Operation do
  @moduledoc """
  A client operation owned by the process that started it.
  """

  use GenServer

  @opaque t :: %__MODULE__{server: pid()}
  defstruct [:server]

  @doc false
  def start(run, on_cancel, order \\ :async) do
    {:ok, server} = GenServer.start(__MODULE__, {self(), run, on_cancel, order})
    %__MODULE__{server: server}
  end

  @doc false
  def start_setup(acquire, setup) do
    {:ok, server} = GenServer.start(__MODULE__, {:setup, self(), acquire, setup})
    %__MODULE__{server: server}
  end

  @doc "Collects the operation's terminal result. A wait timeout leaves it running."
  def await(%__MODULE__{server: server}, timeout \\ 5_000) do
    GenServer.call(server, {:await, timeout}, :infinity)
  catch
    :exit, {:noproc, _call} -> {:error, :operation_closed}
    :exit, {:normal, _call} -> {:error, :operation_closed}
  end

  @doc "Stops the operation and sends the protocol cancellation signal when applicable."
  def cancel(%__MODULE__{server: server}) do
    GenServer.call(server, :cancel, :infinity)
  catch
    :exit, {:noproc, _call} -> :ok
    :exit, {:normal, _call} -> :ok
  end

  @impl true
  def init({:setup, owner, acquire, setup}) do
    {:ok, new_state(owner), {:continue, {:setup, acquire, setup}}}
  end

  def init({owner, run, cancel, order}) do
    {:ok, start_worker(new_state(owner), run, cancel, order)}
  end

  @impl true
  def handle_continue({:setup, acquire, setup}, state) do
    case acquire.() do
      {:ok, release} ->
        controller = self()
        continue? = fn -> GenServer.call(controller, :continue_setup) end

        task =
          Task.Supervisor.async_nolink(McpHouse.Client.Operations, fn -> setup.(continue?) end)

        {:noreply, %{state | task: task, phase: :setup, release: release}}

      {:error, _reason} = error ->
        finish(state, error)
    end
  end

  defp new_state(owner) do
    %{
      owner: Process.monitor(owner),
      task: nil,
      cancel: nil,
      result: nil,
      waiter: nil,
      armed: false,
      cleanup: nil,
      release: nil,
      phase: :running,
      setup_stop: nil
    }
  end

  defp start_worker(state, run, cancel, order) do
    operation = self()
    arm = fn -> arm(operation, order) end

    task =
      Task.Supervisor.async_nolink(McpHouse.Client.Operations, fn -> run_operation(run, arm) end)

    %{state | task: task, cancel: cancel, armed: is_function(run, 0), phase: :running}
  end

  defp arm(operation, :serialized) do
    GenServer.call(operation, :arm)
  catch
    :exit, {:noproc, _call} -> :skip
    :exit, {:normal, _call} -> :skip
  end

  defp arm(operation, :async) do
    send(operation, :operation_dispatched)
    :ok
  end

  defp run_operation(run, arm) when is_function(run, 1), do: run.(arm)
  defp run_operation(run, _arm), do: run.()

  @impl true
  def handle_call({:await, _timeout}, _from, %{result: {:finished, result}} = state),
    do: {:stop, :normal, result, state}

  def handle_call({:await, 0}, _from, state), do: {:reply, {:error, :await_timeout}, state}

  def handle_call({:await, _timeout}, _from, %{waiter: {_from_pid, _timer}} = state),
    do: {:reply, {:error, :already_awaiting}, state}

  def handle_call({:await, timeout}, from, state) do
    timer = if timeout != :infinity, do: Process.send_after(self(), {:expire, from}, timeout)
    {:noreply, %{state | waiter: {from, timer}}}
  end

  def handle_call(:arm, _from, %{task: nil} = state), do: {:reply, :skip, state}
  def handle_call(:arm, _from, state), do: {:reply, :ok, %{state | armed: true}}

  def handle_call(:continue_setup, _from, state),
    do: {:reply, is_nil(state.setup_stop), state}

  def handle_call(:cancel, _from, %{phase: :setup} = state),
    do: {:reply, :ok, %{state | setup_stop: :cancelled}}

  def handle_call(:cancel, _from, %{task: nil} = state), do: {:reply, :ok, state}

  def handle_call(:cancel, from, state) do
    case Task.yield(state.task, 0) do
      {:ok, result} ->
        GenServer.reply(from, :ok)
        finish(state, result)

      {:exit, reason} ->
        GenServer.reply(from, :ok)
        finish(state, {:error, {:operation_exit, reason}})

      nil ->
        {outcome, terminal} = cancel_pending(state)
        {cleanup, state} = cleanup(state)
        GenServer.reply(from, if(outcome == :ok, do: cleanup, else: outcome))
        finish_waiter(state, cleanup_result(terminal, cleanup))
    end
  end

  @impl true
  def handle_info({ref, result}, %{task: %Task{ref: ref}, phase: :setup} = state) do
    Process.demonitor(ref, [:flush])
    setup_finished(state, result)
  end

  def handle_info({ref, result}, %{task: %Task{ref: ref}} = state) do
    Process.demonitor(ref, [:flush])
    finish(state, result)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{task: %Task{ref: ref}} = state),
    do: finish(state, {:error, {:operation_exit, reason}})

  def handle_info(
        {:DOWN, monitor, :process, _pid, _reason},
        %{owner: monitor, phase: :setup} = state
      ),
      do: {:noreply, %{state | owner: nil, setup_stop: :cancelled}}

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{owner: monitor} = state) do
    if state.task, do: cancel_pending(state)
    {_result, state} = cleanup(state)
    {:stop, :normal, state}
  end

  def handle_info({:expire, from}, %{waiter: {from, _timer}} = state) do
    GenServer.reply(from, {:error, :await_timeout})
    {:noreply, %{state | waiter: nil}}
  end

  def handle_info(:operation_dispatched, state), do: {:noreply, %{state | armed: true}}

  def handle_info(_message, state), do: {:noreply, state}

  defp cancel_pending(%{armed: false} = state) do
    terminal = stop_worker(state.task)

    receive do
      :operation_dispatched -> {notify_cancelled(state), terminal}
    after
      0 -> {:ok, terminal}
    end
  end

  defp cancel_pending(state) do
    outcome = notify_cancelled(state)
    {outcome, stop_worker(state.task)}
  end

  defp notify_cancelled(state) do
    state.cancel.()
  rescue
    error -> {:error, {:cancel_failed, error}}
  end

  defp stop_worker(task) do
    case Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      _ -> {:error, :cancelled}
    end
  end

  defp setup_finished(%{setup_stop: nil} = state, {:ok, run, cleanup}) do
    {:noreply, start_worker(%{state | cleanup: cleanup}, run, fn -> :ok end, :async)}
  end

  defp setup_finished(state, {:ok, _run, cleanup}) do
    finish(%{state | cleanup: cleanup}, {:error, :cancelled})
  end

  defp setup_finished(state, {:error, _reason} = error), do: finish(state, error)

  defp finish(state, result) do
    {cleanup, state} = cleanup(state)
    finish_waiter(state, cleanup_result(result, cleanup))
  end

  defp cleanup(state) do
    result = run_cleanup(state.cleanup)
    if state.release, do: state.release.()
    {result, %{state | cleanup: nil, release: nil}}
  end

  defp run_cleanup(nil), do: :ok

  defp run_cleanup(cleanup) do
    case cleanup.() do
      :ok -> :ok
      {:error, reason} -> {:error, {:operation_cleanup_failed, reason}}
    end
  rescue
    _error -> {:error, :operation_cleanup_failed}
  end

  defp cleanup_result(result, :ok), do: result
  defp cleanup_result(_result, {:error, _reason} = error), do: error

  defp finish_waiter(%{owner: nil} = state, _result),
    do: {:stop, :normal, %{state | task: nil, waiter: nil}}

  defp finish_waiter(%{waiter: {from, timer}} = state, result) do
    if timer, do: Process.cancel_timer(timer)
    GenServer.reply(from, result)
    {:stop, :normal, %{state | task: nil, waiter: nil}}
  end

  defp finish_waiter(state, result),
    do: {:noreply, %{state | task: nil, result: {:finished, result}, cancel: nil}}
end
