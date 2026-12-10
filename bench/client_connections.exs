# Run: MIX_ENV=test mix run bench/client_connections.exs
#
# Measures how many TCP connections McpHouse.Client opens for a run of
# tools/call requests and what each call costs, over loopback HTTP and HTTPS.
# The baselines send the same wire messages through Mint directly: once over a
# single keep-alive connection and once over a fresh connection per call.
defmodule McpHouse.ClientConnectionsBenchmark do
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "echo",
        description: "Echo",
        input_schema: %{"type" => "object"},
        handler: fn args, _conn -> {:ok, args} end
      }
    ]

  alias McpHouse.Client

  @modern "2026-07-28"
  @calls 300

  def run do
    {:ok, _} = Agent.start_link(fn -> MapSet.new() end, name: __MODULE__.Peers)

    IO.puts("calls=#{@calls} Elixir=#{System.version()} OTP=#{System.otp_release()}")
    IO.puts("lane | TCP connections | us/call")

    Enum.each([:http, :https], &run_scheme/1)
  end

  defp run_scheme(scheme) do
    {port, client_opts, mint_opts} = start_server(scheme)
    host = if scheme == :https, do: "localhost", else: "127.0.0.1"
    {:ok, client} = Client.connect("#{scheme}://#{host}:#{port}/mcp", client_opts)

    lane("#{scheme} McpHouse.Client", fn ->
      for i <- 1..@calls, do: {:ok, _} = Client.call_tool(client, "echo", %{"i" => i})
    end)

    lane("#{scheme} Mint keep-alive", fn ->
      {:ok, conn} = Mint.HTTP.connect(scheme, host, port, mint_opts)
      Enum.reduce(1..@calls, conn, &mint_call(&2, &1))
    end)

    lane("#{scheme} Mint fresh conn per call", fn ->
      for i <- 1..@calls, do: fresh_call(scheme, host, port, mint_opts, i)
    end)
  end

  defp lane(name, fun) do
    Agent.update(__MODULE__.Peers, fn _ -> MapSet.new() end)
    {us, _} = :timer.tc(fun)
    peers = Agent.get(__MODULE__.Peers, &MapSet.size/1)
    IO.puts("#{name} | #{peers} | #{Float.round(us / @calls, 1)}")
  end

  defp start_server(scheme) do
    config = __MODULE__.init(name: "bench", version: "1")

    plug = fn conn, _ ->
      Agent.update(__MODULE__.Peers, &MapSet.put(&1, Plug.Conn.get_peer_data(conn).port))
      __MODULE__.call(conn, config)
    end

    base = [plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false]

    {bandit, client_opts, mint_opts} =
      case scheme do
        :http ->
          {[scheme: :http] ++ base, [], [mode: :passive]}

        :https ->
          %{server_config: server, client_config: client} = tls_chain()

          policy = [
            cacerts: client[:cacerts],
            resolver: fn _host -> {:ok, [{127, 0, 0, 1}]} end,
            allow_address: fn _uri, _address -> true end
          ]

          {[
             scheme: :https,
             thousand_island_options: [
               transport_options: [cert: server[:cert], key: server[:key]]
             ]
           ] ++ base, [network_policy: policy],
           [mode: :passive, transport_opts: [cacerts: client[:cacerts], verify: :verify_peer]]}
      end

    {:ok, listener} = Bandit.start_link(bandit)
    {:ok, {_, port}} = ThousandIsland.listener_info(listener)
    {port, client_opts, mint_opts}
  end

  # A throwaway CA and a leaf certificate for "localhost", generated in memory.
  # TLS 1.3 rejects the default SHA-1 certificate signatures, so use SHA-256.
  defp tls_chain do
    key = {:namedCurve, :secp256r1}
    san = [{:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"localhost"]}]
    root = [key: key, digest: :sha256]
    peer = [key: key, digest: :sha256, extensions: san]

    :public_key.pkix_test_data(%{
      server_chain: %{root: root, intermediates: [], peer: peer},
      client_chain: %{root: [key: key], intermediates: [], peer: [key: key]}
    })
  end

  defp fresh_call(scheme, host, port, mint_opts, i) do
    {:ok, conn} = Mint.HTTP.connect(scheme, host, port, mint_opts)
    conn |> mint_call(i) |> Mint.HTTP.close()
  end

  defp mint_call(conn, i) do
    body =
      Jason.encode!(%{
        jsonrpc: "2.0",
        id: i,
        method: "tools/call",
        params: %{
          name: "echo",
          arguments: %{i: i},
          _meta: %{
            "io.modelcontextprotocol/protocolVersion" => @modern,
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }
        }
      })

    headers = [
      {"content-type", "application/json"},
      {"accept", "application/json"},
      {"mcp-protocol-version", @modern},
      {"mcp-method", "tools/call"},
      {"mcp-name", "echo"}
    ]

    {:ok, conn, ref} = Mint.HTTP.request(conn, "POST", "/mcp", headers, body)
    await_done(conn, ref)
  end

  defp await_done(conn, ref) do
    {:ok, conn, responses} = Mint.HTTP.recv(conn, 0, 5_000)

    if Enum.any?(responses, &match?({:done, ^ref}, &1)),
      do: conn,
      else: await_done(conn, ref)
  end
end

McpHouse.ClientConnectionsBenchmark.run()
