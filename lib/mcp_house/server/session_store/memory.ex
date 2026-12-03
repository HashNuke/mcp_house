defmodule McpHouse.Server.SessionStore.Memory do
  @moduledoc """
  Host-supervised, node-local session store. Add `{__MODULE__, name: MyApp.Sessions}`
  to the host supervision tree (using this module's full name). A restart
  forgets all sessions. Configure `:sweep_interval` in milliseconds to change
  how often expired records are reclaimed; expiry is enforced at every access.
  """
  use GenServer
  @behaviour McpHouse.Server.SessionStore

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts, Keyword.take(opts, [:name]))

  @impl McpHouse.Server.SessionStore
  def open(ref, namespace, principal, revision, idle, lifetime),
    do: call(ref, {:open, namespace, principal, revision, idle, lifetime})

  @impl McpHouse.Server.SessionStore
  def admit(ref, namespace, id, principal, revision, action),
    do: call(ref, {action, {namespace, id}, principal, revision})

  @impl McpHouse.Server.SessionStore
  def close(ref, namespace, id, principal, revision),
    do: call(ref, {:close, {namespace, id}, principal, revision})

  defp call(ref, message) do
    GenServer.call(ref, message, :infinity)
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

        [{_, ^owner, ^rev, idle, limit, _, phase}] ->
          phase = if op == :initialized, do: :ready, else: phase
          :ets.update_element(state.table, key, [{6, min(now + idle, limit)}, {7, phase}])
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
