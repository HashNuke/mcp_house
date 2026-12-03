defmodule McpHouse.Client.Deadline do
  @moduledoc false

  def from_timeout(timeout), do: System.monotonic_time(:millisecond) + timeout
  def remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  def cap(deadline, nil), do: deadline
  def cap(deadline, timeout), do: min(deadline, from_timeout(timeout))

  def sleep(deadline, delay) do
    if delay < remaining(deadline) do
      Process.sleep(delay)
      :ok
    else
      {:error, :timeout}
    end
  end

  def run(deadline, callback, failure) do
    case remaining(deadline) do
      0 -> {:error, :timeout}
      _ -> run_callback(deadline, callback, failure)
    end
  end

  defp run_callback(deadline, callback, failure) do
    tag = make_ref()
    owner = self()

    {guard, monitor} =
      spawn_monitor(fn -> guard_callback(owner, deadline, tag, callback) end)

    receive do
      {:DOWN, ^monitor, :process, ^guard, {^tag, result}} ->
        if remaining(deadline) > 0, do: result, else: {:error, :timeout}

      {:DOWN, ^monitor, :process, ^guard, _reason} ->
        failure
    after
      remaining(deadline) ->
        Process.demonitor(monitor, [:flush])
        {:error, :timeout}
    end
  end

  # Operation.cancel/1 can terminate the caller while it is waiting here.
  # The guard owns the worker and enforces the deadline even in that case.
  defp guard_callback(owner, deadline, tag, callback) do
    Process.flag(:trap_exit, true)
    owner_monitor = Process.monitor(owner)
    worker = spawn_link(fn -> exit({tag, callback.()}) end)

    receive do
      {:DOWN, ^owner_monitor, :process, ^owner, _reason} ->
        Process.exit(worker, :kill)

      {:EXIT, ^worker, result} ->
        exit(result)
    after
      remaining(deadline) ->
        Process.exit(worker, :kill)
        exit({tag, {:error, :timeout}})
    end
  end
end
