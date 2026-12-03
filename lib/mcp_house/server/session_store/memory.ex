defmodule McpHouse.Server.SessionStore.Memory do
  @moduledoc """
  Host-supervised, node-local session store. Add
  `{McpHouse.Server.SessionStore.Memory, name: MyApp.Sessions}`
  to the host supervision tree. A restart
  forgets all sessions. Configure `:sweep_interval` in milliseconds to change
  how often expired records are reclaimed; expiry is enforced at every access.
  """
  use GenServer
  alias McpHouse.Server.Execution
  @behaviour McpHouse.Server.SessionStore

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, Keyword.take(opts, [:name]))

  @doc """
  Opens a session, optionally bounding the wait for the store's reply.

      iex> {:ok, store} = McpHouse.Server.SessionStore.Memory.start_link([])
      iex> {:ok, id} = McpHouse.Server.SessionStore.Memory.open(store, "app", "alice", "v1", 5000, 10000, 1000)
      iex> is_binary(id)
      true
  """
  @impl McpHouse.Server.SessionStore
  def open(ref, namespace, principal, revision, idle, lifetime, timeout \\ :infinity),
    do: call(ref, {:open, namespace, principal, revision, idle, lifetime}, timeout)

  @doc """
  Admits a request, optionally bounding the wait for the store's reply.

      iex> {:ok, store} = McpHouse.Server.SessionStore.Memory.start_link([])
      iex> McpHouse.Server.SessionStore.Memory.admit(store, "app", "missing", "alice", "v1", :request, 1000)
      {:error, :not_found}
  """
  @impl McpHouse.Server.SessionStore
  def admit(ref, namespace, id, principal, revision, action, timeout \\ :infinity),
    do: call(ref, {action, {namespace, id}, principal, revision}, timeout)

  @doc """
  Closes a session, optionally bounding the wait for the store's reply.

      iex> {:ok, store} = McpHouse.Server.SessionStore.Memory.start_link([])
      iex> McpHouse.Server.SessionStore.Memory.close(store, "app", "missing", "alice", "v1", 1000)
      {:error, :not_found}
  """
  @impl McpHouse.Server.SessionStore
  def close(ref, namespace, id, principal, revision, timeout \\ :infinity),
    do: call(ref, {:close, {namespace, id}, principal, revision}, timeout)

  defp call(ref, message, :infinity), do: request(ref, message, :infinity)

  defp call(ref, message, ms) when is_atom(ref) or (is_pid(ref) and node(ref) == node()),
    do: request(ref, message, ms)

  # Registry lookup and distributed signaling can block before GenServer.call
  # starts its receive timer.
  defp call(ref, message, ms) do
    deadline = System.monotonic_time(:millisecond) + ms

    Execution.store_call(deadline, [], fn ->
      request(ref, message, Execution.remaining(deadline))
    end)
  end

  defp request(ref, message, timeout) do
    GenServer.call(ref, message, timeout)
  catch
    :exit, _ -> {:error, :unavailable}
  end

  @impl GenServer
  def init(opts) do
    interval = Keyword.get(opts, :sweep_interval, 60_000)

    if not (is_integer(interval) and interval > 0),
      do: raise(ArgumentError, "expected positive sweep_interval")

    Process.send_after(self(), :sweep, interval)

    {:ok,
     %{
       table: :ets.new(:sessions, [:set, :private]),
       clock: Keyword.get(opts, :clock, fn -> System.monotonic_time(:millisecond) end),
       interval: interval
     }}
  end

  @impl GenServer
  def handle_call({:open, ns, owner, rev, idle, lifetime}, _from, state) do
    now = state.clock.()
    id = Base.url_encode64(:crypto.strong_rand_bytes(32), padding: false)

    true =
      :ets.insert_new(
        state.table,
        {{ns, id}, owner, rev, idle, now + lifetime, now + min(idle, lifetime), :initializing}
      )

    {:reply, {:ok, id}, state}
  end

  def handle_call({op, key, owner, rev}, _from, state) do
    now = state.clock.()

    reply =
      case :ets.lookup(state.table, key) do
        [{_, _, _, _, _, expiry, _}] when expiry <= now ->
          :ets.delete(state.table, key)
          {:error, :not_found}

        [{_, ^owner, ^rev, _, _, _, _}] when op == :close ->
          :ets.delete(state.table, key)
          :ok

        [{_, ^owner, ^rev, idle, limit, expiry, phase}] ->
          next_phase = if op == :initialized, do: :ready, else: phase
          next_expiry = min(now + idle, limit)

          if next_expiry != expiry or next_phase != phase do
            :ets.update_element(state.table, key, [{6, next_expiry}, {7, next_phase}])
          end

          :ok

        [{_, ^owner, _, _, _, _, _}] ->
          {:error, :wrong_revision}

        _ ->
          {:error, :not_found}
      end

    {:reply, reply, state}
  end

  @impl GenServer
  def handle_info(:sweep, state) do
    :ets.select_delete(state.table, [
      {{:_, :_, :_, :_, :_, :"$1", :_}, [{:"=<", :"$1", state.clock.()}], [true]}
    ])

    Process.send_after(self(), :sweep, state.interval)
    {:noreply, state}
  end
end
