defmodule McpHouse.Bench.LegacyPeer do
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "large",
        description: "large",
        input_schema: %{"type" => "object"},
        handler: fn _, _ -> {:ok, :binary.copy("a", 1_048_576)} end
      }
    ]

  alias McpHouse.Client
  alias McpHouse.Server.SessionStore.Memory

  def open do
    {:ok, store} = Memory.start_link([])
    sessions = [namespace: "bench", principal: fn _ -> "owner" end, store: {Memory, store}]

    {:ok, listener} =
      Bandit.start_link(
        plug:
          {__MODULE__,
           [
             name: "bench",
             version: "1",
             protocol_versions: ["2024-11-05"],
             sessions: sessions
           ]},
        port: 0,
        ip: {127, 0, 0, 1},
        startup_log: false
      )

    {:ok, {_, port}} = ThousandIsland.listener_info(listener)

    connect = fn ->
      Client.connect("http://127.0.0.1:#{port}/mcp",
        protocol_version: "2024-11-05",
        limits: [
          sse_frame_bytes: 2_100_000,
          sse_stream_bytes: 100_000_000,
          response_bytes: 100_000_000
        ]
      )
    end

    {connect, :sys.get_state(store).table}
  end
end
