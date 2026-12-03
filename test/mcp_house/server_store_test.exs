Code.require_file("../support/sqlite_session_store.exs", __DIR__)
Code.require_file("../../priv/session_store_contract.exs", __DIR__)

defmodule McpHouse.Server.MemoryStoreTest do
  use ExUnit.Case, async: true
  use McpHouse.Server.SessionStore.Contract
  alias McpHouse.Server.SessionStore.Memory
  doctest Memory

  setup do
    clock = :atomics.new(1, [])
    ref = start_supervised!({Memory, clock: fn -> :atomics.get(clock, 1) end})
    %{store: {Memory, ref}, advance: &:atomics.add(clock, 1, &1)}
  end

  @tag timeout: 10_000
  test "a queued admission returns its committed outcome", %{store: {_, ref}} do
    {:ok, id} = Memory.open(ref, "A", "a", "v", 10, 25)
    :ok = :sys.suspend(ref)
    task = Task.async(fn -> Memory.admit(ref, "A", id, "a", "v", :request) end)

    try do
      assert Task.yield(task, 5_100) == nil
    after
      :sys.resume(ref)
    end

    assert Task.await(task) == :ok
  end

  test "sweeps expired records even without another access", %{store: {_, ref}, advance: advance} do
    {:ok, _} = Memory.open(ref, "A", "a", "v", 5, 15)
    {:ok, _} = Memory.open(ref, "A", "b", "v", 15, 15)
    advance.(5)
    send(ref, :sweep)
    assert :ets.info(:sys.get_state(ref).table, :size) == 1
  end

  def whereis_name(owner) do
    send(owner, {:resolving, self()})
    Process.sleep(:infinity)
  end

  test "the native Memory timeout includes custom name resolution" do
    owner = self()

    task =
      Task.async(fn ->
        Memory.close({:via, __MODULE__, owner}, "ns", "id", "owner", "v", 500)
      end)

    assert_receive {:resolving, worker}, 2000
    refute worker == task.pid
    assert {:error, :unavailable} = Task.await(task, 2000)
    refute Process.alive?(worker)
  end

  test "a stopped store reports an outage", %{store: {_, ref}} do
    GenServer.stop(ref)
    assert {:error, :unavailable} = Memory.open(ref, "A", "alice", "v1", 10, 25)
  end
end

defmodule McpHouse.Server.SharedStoreTest do
  use ExUnit.Case, async: true
  @moduletag :python
  @moduletag :tmp_dir
  use McpHouse.Server.SessionStore.Contract
  alias McpHouse.Test.SQLiteStore

  setup %{tmp_dir: dir} do
    db = Path.join(dir, "sessions.db")
    :ok = SQLiteStore.create(db)
    %{store: {SQLiteStore, db}, advance: &SQLiteStore.advance(db, &1)}
  end

  test "a second BEAM node can admit and close the original node's session", %{store: {mod, db}} do
    {:ok, id} = mod.open(db, "a", "alice", "v1", 100, 500)
    {:ok, peer, _node} = :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2"]})

    try do
      :ok = :peer.call(peer, :code, :add_paths, [:code.get_path()])
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:elixir])

      fixture = Path.expand("../support/sqlite_session_store.exs", __DIR__)
      :peer.call(peer, Code, :require_file, [fixture], 15_000)

      assert :ok = :peer.call(peer, mod, :admit, [db, "a", id, "alice", "v1", :request])
      assert :ok = :peer.call(peer, mod, :close, [db, "a", id, "alice", "v1"])
      assert {:error, :not_found} = mod.admit(db, "a", id, "alice", "v1", :request)
    after
      :peer.stop(peer)
    end
  end
end
