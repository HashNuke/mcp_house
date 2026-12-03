alias McpHouse.Client.Operation
gc = fn -> Enum.each(Process.list(), &:erlang.garbage_collect/1) end
gc.()
before = :erlang.memory(:binary)

ops =
  for _ <- 1..128 do
    Operation.start(fn -> {:ok, :crypto.strong_rand_bytes(65_536)} end, fn -> :ok end)
  end

# Wait past the default retention interval while the owner remains alive.
Process.sleep(61_000)
gc.()
IO.puts("controllers after 61 s | #{Enum.count(ops, &Process.alive?(&1.server))}")
IO.puts("retained binary bytes | #{:erlang.memory(:binary) - before}")
Enum.each(ops, &Operation.await/1)
