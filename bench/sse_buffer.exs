Code.require_file("support/legacy_peer.exs", __DIR__)
{connect, _} = McpHouse.Bench.LegacyPeer.open()
{:ok, warm} = connect.()
gc = fn -> Enum.each(Process.list(), &:erlang.garbage_collect/1) end
gc.()
before = :erlang.memory(:binary)

clients =
  for _ <- 1..8 do
    {:ok, c} = connect.()
    c
  end

gc.()
IO.puts("binary bytes per idle stream | #{div(:erlang.memory(:binary) - before, 8)}")

{us, _} =
  :timer.tc(fn ->
    for _ <- 1..16 do
      {:ok, %{"content" => [%{"text" => text}]}} = McpHouse.Client.call_tool(warm, "large", %{})
      1_048_576 = byte_size(text)
    end
  end)

IO.puts("1 MiB frames per second | #{Float.round(16_000_000 / us, 1)}")
Enum.each([warm | clients], &McpHouse.Client.close/1)
