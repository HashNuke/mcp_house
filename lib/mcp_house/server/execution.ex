defmodule McpHouse.Server.Execution do
  @moduledoc false
  alias Plug.Conn

  def timeout!(:infinity), do: :infinity
  def timeout!(ms) when is_integer(ms) and ms in 1..4_294_967_295, do: ms

  def timeout!(_),
    do: raise(ArgumentError, "handler_timeout must be positive milliseconds or :infinity")

  def run(conn, timeout, operation, callback) do
    started = System.monotonic_time()
    result = execute(conn, timeout, callback)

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

  defp execute(conn, :infinity, callback),
    do: safe_call(callback, Conn.assign(conn, :mcp_deadline, :infinity))

  defp execute(conn, ms, callback) do
    deadline = System.monotonic_time(:millisecond) + ms
    owner = self()
    callers = [owner | Process.get(:"$callers", [])]
    tag = make_ref()

    {guard, monitor} =
      spawn_monitor(fn ->
        supervise(owner, tag, deadline, fn ->
          Process.put(:"$callers", callers)
          safe_call(callback, Conn.assign(conn, :mcp_deadline, deadline))
        end)
      end)

    receive do
      {^tag, result} ->
        Process.demonitor(monitor, [:flush])
        result

      {:DOWN, ^monitor, :process, ^guard, _} ->
        failure()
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
    if result in [:timeout, :abandoned], do: Process.exit(worker, :kill)

    receive do
      {:DOWN, ^monitor, :process, ^worker, _} -> :ok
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
