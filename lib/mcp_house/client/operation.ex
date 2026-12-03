defmodule McpHouse.Client.Operation do
  @moduledoc """
  A handle for an asynchronous tool call, session stream or subscription.

  `McpHouse.Client.start_tool_call/4` returns this handle directly.
  `McpHouse.Client.open_session_stream/2` and `McpHouse.Client.subscribe/4` return it
  in an `{:ok, operation}` tuple.
  The process that starts the operation owns its lifetime. Use `await/2`
  to collect its result and `cancel/1` to request cancellation. These
  functions are also available through `McpHouse.Client`.
  """

  use GenServer

  @typedoc "A handle returned when a client operation starts."
  @opaque t :: %__MODULE__{server: pid()}
  defstruct [:server, :format_result]

  @doc false
  def start(run, on_cancel, order \\ :async, format_result \\ nil, ttl \\ 60_000) do
    {:ok, server} = GenServer.start(__MODULE__, {self(), run, on_cancel, order, ttl})
    %__MODULE__{server: server, format_result: format_result}
  end

  @doc false
  def start_setup(acquire, setup, ttl \\ 60_000) do
    {:ok, server} = GenServer.start(__MODULE__, {:setup, self(), acquire, setup, ttl})
    %__MODULE__{server: server}
  end

  @doc """
  Collects the operation's terminal result.

  The timeout is in milliseconds and defaults to 5,000. Pass `:infinity`
  to wait without a limit. A wait timeout returns `{:error, :await_timeout}`
  and leaves the operation running. Collect a terminal result once, within the
  configured `:result_ttl` after completion. Later awaits return `{:error, :operation_closed}`.
  """
  def await(%__MODULE__{server: server, format_result: format}, timeout \\ 5_000) do
    result = GenServer.call(server, {:await, timeout}, :infinity)
    if format, do: format.(result), else: result
  catch
    :exit, {:noproc, _call} -> {:error, :operation_closed}
    :exit, {:normal, _call} -> {:error, :operation_closed}
  end

  @doc """
  Requests cancellation and sends a protocol cancellation signal when applicable.

  Returns `:ok` for a successful cancellation or an already closed
  operation. Cancellation can return an error if sending the notification
  or cleaning up the stream fails. Use `await/2` to collect the terminal
  result.
  """
  def cancel(%__MODULE__{server: server}) do
    GenServer.call(server, :cancel, :infinity)
  catch
    :exit, {:noproc, _call} -> :ok
    :exit, {:normal, _call} -> :ok
  end

  @impl true
  def init({:setup, owner, acquire, setup, ttl}) do
    {:ok, new_state(owner, ttl), {:continue, {:setup, acquire, setup}}}
  end

  def init({owner, run, cancel, order, ttl}) do
    {:ok, start_worker(new_state(owner, ttl), run, cancel, order)}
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

  defp new_state(owner, ttl) do
    %{
      ttl: ttl,
      owner: Process.monitor(owner),
      task: nil,
      cancel: nil,
      result: nil,
      waiter: nil,
      armed: false,
      cleanup: nil,
      release: nil,
      phase: :running,
      setup_stop: nil,
      wire_id: nil,
      order: :async,
      cancel_task: nil,
      cancel_from: nil
    }
  end

  defp start_worker(state, run, cancel, order) do
    operation = self()
    arm = fn id -> arm(operation, order, id) end

    task =
      Task.Supervisor.async_nolink(McpHouse.Client.Operations, fn -> run_operation(run, arm) end)

    %{
      state
      | task: task,
        cancel: cancel,
        armed: is_function(run, 0),
        phase: :running,
        order: order
    }
  end

  defp arm(operation, :serialized, id) do
    GenServer.call(operation, {:arm, id})
  catch
    :exit, {:noproc, _call} -> :skip
    :exit, {:normal, _call} -> :skip
  end

  defp arm(operation, :async, id) do
    send(operation, {:operation_dispatched, id})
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

  def handle_call({:arm, _id}, _from, %{task: nil} = state), do: {:reply, :skip, state}

  def handle_call({:arm, id}, _from, state),
    do: {:reply, :ok, %{state | armed: true, wire_id: id}}

  def handle_call(:continue_setup, _from, state),
    do: {:reply, is_nil(state.setup_stop), state}

  def handle_call(:cancel, _from, %{phase: :setup} = state),
    do: {:reply, :ok, %{state | setup_stop: :cancelled}}

  def handle_call(:cancel, from, %{order: :serialized, task: %Task{}} = state) do
    cancel_serialized(state, from)
  end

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

  def handle_info(
        {:DOWN, monitor, :process, _pid, _reason},
        %{owner: monitor, order: :serialized, task: %Task{}} = state
      ) do
    cancel_serialized(%{state | owner: nil}, nil)
  end

  def handle_info({:DOWN, monitor, :process, _pid, _reason}, %{owner: monitor} = state) do
    if state.task, do: cancel_pending(state)
    {_result, state} = cleanup(state)
    {:stop, :normal, state}
  end

  def handle_info({:expire, from}, %{waiter: {from, _timer}} = state) do
    GenServer.reply(from, {:error, :await_timeout})
    {:noreply, %{state | waiter: nil}}
  end

  def handle_info({ref, outcome}, %{cancel_task: %Task{ref: ref}} = state) do
    Process.demonitor(ref, [:flush])
    finish_serialized_cancel(state, outcome)
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{cancel_task: %Task{ref: ref}} = state) do
    finish_serialized_cancel(state, {:error, {:cancel_failed, reason}})
  end

  def handle_info({:operation_dispatched, id}, state),
    do: {:noreply, %{state | armed: true, wire_id: id}}

  def handle_info(:release_result, %{result: {:finished, _}} = state), do: {:stop, :normal, state}

  def handle_info(_message, state), do: {:noreply, state}

  defp cancel_serialized(state, from) do
    terminal = stop_worker(state.task)

    if state.armed and terminal == {:error, :cancelled} do
      start_cancel_task(state, from)
    else
      if from, do: GenServer.reply(from, :ok)
      finish(state, terminal)
    end
  end

  defp start_cancel_task(state, from) do
    task =
      Task.Supervisor.async_nolink(McpHouse.Client.Operations, fn -> notify_cancelled(state) end)

    {:noreply, %{state | task: nil, phase: :cancelling, cancel_task: task, cancel_from: from}}
  catch
    :exit, reason ->
      finish_serialized_cancel(%{state | cancel_from: from}, {:error, {:cancel_failed, reason}})
  end

  defp finish_serialized_cancel(state, outcome) do
    if state.cancel_from, do: GenServer.reply(state.cancel_from, outcome)
    finish(%{state | cancel_task: nil, cancel_from: nil}, {:error, :cancelled})
  end

  defp cancel_pending(%{armed: false} = state) do
    terminal = stop_worker(state.task)

    outcome =
      receive do
        {:operation_dispatched, id} -> notify_cancelled(%{state | wire_id: id})
      after
        0 -> cancel_unconfirmed(state, terminal)
      end

    # Here the worker had already stopped before we sent the notification.
    {if(outcome == :legacy_cancel_sent, do: :ok, else: outcome), terminal}
  end

  defp cancel_pending(state) do
    outcome = notify_cancelled(state)
    terminal = stop_worker(state.task)

    if outcome == :legacy_cancel_sent,
      do: {:ok, legacy_cancel_result(terminal)},
      else: {outcome, terminal}
  end

  # The 2025 HTTP transport may reply to the active request before the
  # notification POST returns. Both arrivals represent the same cancellation.
  defp legacy_cancel_result({:error, {:rpc, %{"code" => -32_800}}}), do: {:error, :cancelled}

  defp legacy_cancel_result({:error, {:remote_error, {:rpc, %{"code" => -32_800}}}}),
    do: {:error, :cancelled}

  defp legacy_cancel_result(result), do: result

  defp cancel_unconfirmed(%{cancel: cancel} = state, {:error, :cancelled})
       when is_function(cancel, 1),
       do: notify_cancelled(state)

  defp cancel_unconfirmed(_state, _terminal), do: :ok

  defp notify_cancelled(state) do
    if is_function(state.cancel, 1), do: state.cancel.(state.wire_id), else: state.cancel.()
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

  defp finish_waiter(state, result) do
    if state.ttl != :infinity, do: Process.send_after(self(), :release_result, state.ttl)
    {:noreply, %{state | task: nil, result: {:finished, result}, cancel: nil}}
  end
end
