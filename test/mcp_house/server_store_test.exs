Code.require_file("../../priv/session_store_contract.exs", __DIR__)

defmodule McpHouse.Server.MemoryStoreTest do
  use ExUnit.Case, async: true
  use McpHouse.Server.SessionStore.Contract
  alias McpHouse.Server.SessionStore.Memory

  setup do
    clock = :atomics.new(1, [])
    ref = start_supervised!({Memory, clock: fn -> :atomics.get(clock, 1) end})
    %{store: {Memory, ref}, advance: &:atomics.add(clock, 1, &1)}
  end

  test "a stopped store reports an outage", %{store: {_, ref}} do
    GenServer.stop(ref)
    assert {:error, :unavailable} = Memory.open(ref, "A", "alice", "v1", 10, 25)
  end
end
