# Run: MIX_ENV=test mix run bench/client_stdio_framing.exs
#
# Measures how long the stdio client takes to receive one JSON-RPC line as
# the line grows. A peer answers initialize with a single large line; linear
# framing should roughly double the time when the size doubles.
# Requires python3 and the optional erlexec dependency.
defmodule McpHouse.ClientStdioFramingBenchmark do
  alias McpHouse.Client

  @peer Path.expand("support/stdio_large_line_peer.py", __DIR__)
  @sizes_mib [1, 8, 16, 32, 64]

  def run do
    # Warm up erlexec and the Python interpreter outside the samples.
    receive_line(1)

    IO.puts("line MiB | ms | ratio to previous size")

    Enum.reduce(@sizes_mib, nil, fn mib, previous ->
      ms = receive_line(mib * 1_048_576)
      ratio = if previous, do: Float.round(ms / max(previous, 1), 1), else: "-"
      IO.puts("#{mib} | #{ms} | #{ratio}")
      ms
    end)
  end

  defp receive_line(bytes) do
    {us, {:ok, client}} =
      :timer.tc(fn ->
        Client.connect_stdio("python3", ["-I", @peer, Integer.to_string(bytes)],
          protocol_version: "2025-11-25",
          limits: [response_bytes: 68_000_000],
          timeout: 600_000
        )
      end)

    Client.close(client)
    div(us, 1000)
  end
end

McpHouse.ClientStdioFramingBenchmark.run()
