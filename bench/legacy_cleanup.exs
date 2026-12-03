Code.require_file("support/legacy_peer.exs", __DIR__)
{connect, table} = McpHouse.Bench.LegacyPeer.open()
{:ok, client} = connect.()
1 = Registry.count(McpHouse.LegacyStreams)
1 = :ets.info(table, :size)

{us, :ok} =
  :timer.tc(fn ->
    :ok = McpHouse.Client.close(client)

    Enum.reduce_while(1..1500, :timeout, fn _, _ ->
      if Registry.count(McpHouse.LegacyStreams) == 0 and :ets.info(table, :size) == 0,
        do: {:halt, :ok},
        else: {:cont, Process.sleep(10)}
    end)
  end)

IO.puts("disconnect to registry and store cleanup ms | #{div(us, 1000)}")
