defmodule McpHouse.Server.Execution do
  @moduledoc false
  alias Plug.Conn

  def timeout!(value, name \\ :handler_timeout)
  def timeout!(:infinity, _name), do: :infinity
  def timeout!(ms, _name) when is_integer(ms) and ms in 1..4_294_967_295, do: ms

  def timeout!(_, name),
    do: raise(ArgumentError, "#{name} must be positive milliseconds or :infinity")

  def run(conn, timeout, operation, hooks, callback) do
    started = System.monotonic_time()
    result = execute(conn, timeout, hooks, callback)

    :telemetry.execute(
      [:mcp_house, :server, :execution],
      %{duration: System.monotonic_time() - started},
      %{operation: operation, outcome: outcome(result)}
    )

    result
  end

  defp outcome(:timeout), do: :timeout
  defp outcome({:ok, %{isError: true}}), do: :tool_error
  defp outcome({:ok, _}), do: :ok
  defp outcome(_), do: :error

  defp execute(conn, :infinity, _hooks, callback),
    do: safe_call(callback, Conn.assign(conn, :mcp_deadline, :infinity))

  defp execute(conn, ms, hooks, callback) do
    deadline = System.monotonic_time(:millisecond) + ms
    owner = self()
    tag = make_ref()

    work =
      with_context(hooks, fn ->
        safe_call(callback, Conn.assign(conn, :mcp_deadline, deadline))
      end)

    {guard, monitor} = spawn_monitor(fn -> supervise(owner, tag, deadline, work) end)

    receive do
      {^tag, result} ->
        Process.demonitor(monitor, [:flush])
        result

      {:DOWN, ^monitor, :process, ^guard, _} ->
        failure()
    end
  catch
    _, _ -> failure()
  end

  @doc """
  Captures the current caller chain, Logger metadata and hook values for a worker.

      iex> owner = self()
      iex> work = McpHouse.Server.Execution.with_context([], fn -> hd(Process.get(:"$callers")) end)
      iex> Task.await(Task.async(work)) == owner
      true
  """
  def with_context(hooks, callback) do
    callers = [self() | Process.get(:"$callers", [])]
    metadata = :logger.get_process_metadata()
    captured = Enum.map(hooks, fn {capture, restore} -> {restore, capture.()} end)

    fn ->
      Process.put(:"$callers", callers)
      if is_map(metadata), do: :logger.set_process_metadata(metadata)
      Enum.each(captured, fn {restore, value} -> restore.(value) end)
      callback.()
    end
  end

  defp supervise(owner, tag, deadline, fun) do
    Process.flag(:trap_exit, true)
    parent = Process.monitor(owner)
    guard = self()
    {worker, monitor} = :erlang.spawn_opt(fn -> send(guard, {tag, fun.()}) end, [:link, :monitor])

    result =
      receive do
        {^tag, answer} -> if remaining(deadline) == 0, do: :timeout, else: answer
        {:DOWN, ^parent, :process, ^owner, _} -> :abandoned
        {:DOWN, ^monitor, :process, ^worker, _} -> :worker_failed
      after
        remaining(deadline) -> :timeout
      end

    finish(result, worker, monitor)

    unless result == :abandoned do
      send(owner, {tag, if(result == :worker_failed, do: failure(), else: result)})
    end
  end

  defp finish(:worker_failed, _, _), do: :ok

  defp finish(result, worker, monitor) do
    if result in [:timeout, :abandoned] do
      Process.unlink(worker)
      Process.exit(worker, :kill)
    end

    receive do
      {:DOWN, ^monitor, :process, ^worker, _} -> :ok
    end
  end

  @doc """
  Runs a store callback in a monitored worker until its monotonic deadline.

      iex> deadline = System.monotonic_time(:millisecond) + 1000
      iex> McpHouse.Server.Execution.store_call(deadline, [], fn -> :ok end)
      :ok
  """
  def store_call(deadline, hooks, callback) do
    owner = self()
    tag = make_ref()
    work = with_context(hooks, callback)

    {worker, monitor} =
      spawn_monitor(fn ->
        worker = self()
        spawn_link(fn -> watch(owner, worker, deadline) end)
        result = work.()
        if remaining(deadline) > 0, do: send(owner, {tag, result})
      end)

    await_exit(worker, monitor, deadline)

    # Signals from the worker are ordered. After DOWN, its reply is either
    # already in our mailbox or will never arrive.
    receive do
      {^tag, result} -> result
    after
      0 -> {:error, :unavailable}
    end
  catch
    _, _ -> {:error, :unavailable}
  end

  defp await_exit(worker, monitor, deadline) do
    receive do
      {:DOWN, ^monitor, :process, ^worker, _} -> :ok
    after
      remaining(deadline) ->
        Process.exit(worker, :kill)

        receive do
          {:DOWN, ^monitor, :process, ^worker, _} -> :ok
        end
    end
  end

  # Only pids and the deadline cross into the watcher. It can stop a blocked
  # callback even if the request has been killed or suspended.
  defp watch(owner, worker, deadline) do
    parent = Process.monitor(owner)
    child = Process.monitor(worker)

    receive do
      {:DOWN, ^parent, :process, ^owner, _} -> Process.exit(worker, :kill)
      {:DOWN, ^child, :process, ^worker, _} -> :ok
    after
      remaining(deadline) -> Process.exit(worker, :kill)
    end
  end

  def remaining(:infinity), do: :infinity
  def remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp safe_call(fun, conn) do
    fun.(conn)
  rescue
    _ -> failure()
  catch
    _, _ -> failure()
  end

  defp failure, do: {:error, 500, -32_603, "Internal error"}
end
