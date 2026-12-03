defmodule McpHouse.ClientNetworkPolicyTest do
  # These checks compare real DNS and TLS handshake deadlines on loopback.
  use ExUnit.Case, async: false

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.OAuth

  defmodule StalledTLS do
    use ThousandIsland.Handler

    @impl true
    def handle_data(<<22, _hello::binary>>, _socket, {owner, ref} = state) do
      send(owner, {ref, :client_hello, self()})
      {:continue, state}
    end

    def handle_data(_other, _socket, state), do: {:continue, state}

    @impl true
    def handle_close(_socket, {owner, ref}), do: send(owner, {ref, :closed, self()})
  end

  test "dials the approved address while keeping the original HTTP authority" do
    {port, owner} = endpoint()
    url = "http://mcp.invalid:#{port}/mcp"

    policy = [
      allow_loopback_http: true,
      resolver: fn "mcp.invalid" -> {:ok, [{127, 0, 0, 1}]} end
    ]

    assert {:ok, client} = Client.connect(url, network_policy: policy)
    assert {:ok, %{"tools" => []}} = Client.list_tools(client)
    authority = "mcp.invalid:#{port}"
    assert_received {^owner, "server/discover", [^authority]}
    assert_received {^owner, "tools/list", [^authority]}
  end

  test "rechecks changed DNS answers and denies nonloopback plaintext before dialing" do
    {port, owner} = endpoint()
    agent = start_supervised!({Agent, fn -> [{127, 0, 0, 1}] end})
    url = "http://mcp.invalid:#{port}/mcp"

    policy = [
      allow_loopback_http: true,
      resolver: fn _host -> {:ok, Agent.get(agent, & &1)} end
    ]

    assert {:ok, client} = Client.connect(url, network_policy: policy)
    Agent.update(agent, fn _old -> [{10, 0, 0, 1}] end)

    assert {:error, {:network_policy, :address_denied}} = Client.list_tools(client)
    assert_received {^owner, "server/discover", _host}
    refute_received {^owner, "tools/list", _host}
  end

  test "revoked credentials stop a stateful POST, GET and DELETE before name resolution" do
    owner = self()
    tls = tls_config()
    address = {127, 0, 0, 1}
    denied = :atomics.new(1, [])

    port =
      listen(
        [scheme: :https, ip: address, thousand_island_options: [transport_options: tls]],
        fn conn ->
          send(owner, {:wire, conn.method})
          {:ok, body, conn} = read_body(conn)

          case Jason.decode!(body) do
            %{"method" => "initialize"} = request ->
              conn
              |> put_resp_header("mcp-session-id", "one")
              |> reply(request, %{"protocolVersion" => "2025-11-25", "capabilities" => %{}})

            %{"method" => "notifications/initialized"} ->
              send_resp(conn, 202, "")
          end
        end
      )

    policy = [
      resolver: fn "mcp.invalid" ->
        send(owner, :dns)
        {:ok, [address]}
      end,
      allow_address: fn _, ip -> ip == address end,
      cacerts: tls[:cacerts]
    ]

    ordinary = fn ctx ->
      send(owner, {:ordinary, ctx.http_method})
      if :atomics.get(denied, 1) == 1, do: {:error, :revoked}, else: {:ok, []}
    end

    cleanup = fn
      %{purpose: :cleanup} = ctx ->
        send(owner, {:cleanup, ctx.http_method})
        {:error, :revoked}

      _ ->
        :ok
    end

    assert {:ok, client} =
             Client.connect("https://mcp.invalid:#{port}/mcp",
               protocol_version: "2025-11-25",
               network_policy: policy,
               request_headers_phase: :before_dns,
               request_headers: ordinary,
               prepare_request: cleanup,
               cleanup_headers: fn _ ->
                 send(owner, :claim)
                 {:ok, []}
               end
             )

    for _ <- 1..2 do
      assert_receive {:ordinary, "POST"}
      assert_receive :dns
      assert_receive {:wire, "POST"}
    end

    :atomics.put(denied, 1, 1)
    assert {:error, {:credentials_denied, :revoked}} = Client.list_tools(client)
    assert {:ok, stream} = Client.open_session_stream(client)
    assert {:error, {:credentials_denied, :revoked}} = Client.await(stream)
    assert {:error, {:admission_denied, :revoked}} = Client.close(client)
    assert_received {:ordinary, "POST"}
    assert_received {:ordinary, "GET"}
    assert_received {:cleanup, "DELETE"}
    refute_received :dns
    refute_received {:wire, _}
    refute_received :claim
  end

  test "rejects a mixed DNS answer with an unapproved address before reading credentials" do
    owner = self()

    policy = [
      resolver: fn _host ->
        {:ok, [{93, 184, 215, 14}, {0, 0, 0, 0, 0, 65_535, 32_512, 1}]}
      end
    ]

    bearer = fn -> send(owner, :read_bearer) end

    assert {:error, {:network_policy, :address_denied}} =
             Client.connect("https://mcp.invalid/mcp",
               network_policy: policy,
               bearer_token: bearer
             )

    refute_received :read_bearer
  end

  test "a host can extend the default public address check for one HTTPS destination" do
    alias McpHouse.Client.NetworkPolicy
    private = {10, 0, 0, 2}
    public = {0x2606, 0x4700, 0, 0, 0, 0, 0, 0x1111}
    resolver = fn _ -> {:ok, [public, private]} end

    policy = [
      resolver: resolver,
      allow_address: fn uri, ip ->
        NetworkPolicy.public_address?(ip) or (uri.host == "internal.example" and ip == private)
      end
    ]

    assert {:ok, [^public, ^private], []} =
             NetworkPolicy.targets(URI.parse("https://internal.example"), policy)

    assert {:error, {:network_policy, :address_denied}} =
             NetworkPolicy.targets(URI.parse("https://other.example"), policy)

    refute NetworkPolicy.public_address?({-1, 0, 0, 1})
    refute NetworkPolicy.public_address?({0x2001, 0xDB8, 0, 0, 0, 0, 0, 1})
  end

  test "rejects a disallowed endpoint before resolution" do
    owner = self()

    policy = [
      allow_endpoint: fn uri -> uri.host == "approved.invalid" end,
      resolver: fn _host ->
        send(owner, :resolved)
        {:ok, [{127, 0, 0, 1}]}
      end
    ]

    assert {:error, {:network_policy, :endpoint_denied}} =
             Client.connect("https://disallowed.invalid/mcp", network_policy: policy)

    refute_received :resolved
  end

  test "terminates a resolver that outlives the request budget" do
    owner = self()

    resolver = fn _host ->
      send(owner, {:resolving, self()})
      Process.sleep(250)
      {:ok, [{127, 0, 0, 1}]}
    end

    assert {:error, :timeout} =
             Client.connect("https://mcp.invalid/mcp",
               network_policy: [resolver: resolver],
               timeout: 50
             )

    assert_received {:resolving, pid}
    monitor = Process.monitor(pid)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _}
    refute Process.alive?(pid)
  end

  test "a DNS phase timeout terminates its resolver before the operation expires" do
    owner = self()

    resolver = fn _host ->
      send(owner, {:dns, self()})
      Process.sleep(:infinity)
    end

    task =
      Task.async(fn ->
        Client.connect("https://mcp.invalid/mcp",
          network_policy: [resolver: resolver],
          limits: [dns_timeout: 100],
          timeout: 15_000
        )
      end)

    assert_receive {:dns, pid}, 2_000
    ref = Process.monitor(pid)
    assert {:error, :timeout} = Task.await(task, 2_000)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 2_000
  end

  test "a slow first address leaves time to dial the next vetted address" do
    tls = tls_config()

    {port, marker} =
      endpoint(
        scheme: :https,
        ip: {127, 0, 0, 1},
        thousand_island_options: [transport_options: tls]
      )

    ipv6 = {0, 0, 0, 0, 0, 0, 0, 1}

    {^port, peer} = stalled_tls(port)

    policy = [
      resolver: fn _ -> {:ok, [ipv6, {127, 0, 0, 1}]} end,
      allow_address: fn _, _ -> true end,
      cacerts: tls[:cacerts]
    ]

    task =
      Task.async(fn ->
        Client.connect("https://mcp.invalid:#{port}/mcp",
          network_policy: policy,
          limits: [connect_timeout: 5_000]
        )
      end)

    monitor = monitor_handshake(peer)
    assert {:ok, _client} = Task.await(task, 7_000)
    assert_received {^marker, "server/discover", _authority}
    assert_receive {:DOWN, ^monitor, :process, _, _}, 1_000
  end

  test "dial preparation contains thrown and exited failures without leaking exit messages" do
    alias McpHouse.Client.{Deadline, HTTP.Dial}
    Process.flag(:trap_exit, true)

    for connect <- [fn -> throw(:private_detail) end, fn -> exit(:private_detail) end] do
      assert {:error, :connect_failed} =
               Dial.run(Deadline.from_timeout(500), connect, fn _ ->
                 flunk("unexpected request")
               end)
    end

    refute_receive {:EXIT, _, _}
  end

  test "a stalled TLS handshake consumes only the connect phase and closes the socket" do
    {port, peer} = stalled_tls()

    policy = [cacerts: tls_config()[:cacerts], allow_address: fn _, _ -> true end]

    task =
      Task.async(fn ->
        Client.connect("https://[::1]:#{port}/mcp",
          network_policy: policy,
          limits: [connect_timeout: 1_000],
          timeout: 30_000
        )
      end)

    monitor = monitor_handshake(peer)
    assert {:error, :timeout} = Task.await(task, 5_000)
    assert_receive {:DOWN, ^monitor, :process, _, _}, 5_000
  end

  test "the connect budget covers certificate preparation before the socket is opened" do
    [ca | _] = tls_config()[:cacerts]
    policy = [cacerts: List.duplicate(ca, 8_000), allow_address: fn _, _ -> true end]

    {:ok, listener} =
      :gen_tcp.listen(0, [:binary, active: false, packet: :http_bin, ip: {127, 0, 0, 1}])

    {:ok, port} = :inet.port(listener)

    task =
      Task.async(fn ->
        Client.connect("https://127.0.0.1:#{port}/mcp",
          network_policy: policy,
          limits: [connect_timeout: 15],
          timeout: 3_000
        )
      end)

    assert {:error, :timeout} = Task.await(task, 450)
    assert_no_tls_dial(listener)
    :gen_tcp.close(listener)
  end

  defp assert_no_tls_dial(listener) do
    case :gen_tcp.accept(listener, 50) do
      {:error, :timeout} ->
        :ok

      {:ok, socket} ->
        # A local HTTP probe can reach the port independently of the TLS client.
        assert {:ok, {:http_request, :GET, {:abs_path, "/"}, _version}} =
                 :gen_tcp.recv(socket, 0, 1_000)

        :gen_tcp.close(socket)
        assert_no_tls_dial(listener)
    end
  end

  @tag :tmp_dir
  test "DNS-only limits retain the outer budget while loading system trust", %{tmp_dir: dir} do
    [ca | _] = tls_config()[:cacerts]
    pem = :public_key.pem_encode([{:Certificate, ca, :not_encrypted}])
    path = Path.join(dir, "bundle.pem")
    File.write!(path, :binary.copy(pem, 8_000))

    # System trust is VM-global and cached on first use.
    {:ok, peer, _} = :peer.start_link(%{connection: :standard_io, args: [~c"+S", ~c"2"]})

    try do
      :ok = :peer.call(peer, :code, :add_paths, [:code.get_path()])
      # Boot is fixture setup. Only the calls below exercise the DNS and request budgets.
      {:ok, _} = :peer.call(peer, :application, :ensure_all_started, [:mcp_house], :infinity)

      :ok =
        :peer.call(peer, :application, :set_env, [
          :public_key,
          :cacerts_path,
          String.to_charlist(path)
        ])

      url = "https://127.0.0.1:1/mcp"
      opts = [timeout: 100, limits: [dns_timeout: 50]]

      for {module, function, extra} <- [
            {Client, :connect, [protocol_version: "2025-11-25"]},
            {OAuth, :discover, [issuer: "https://127.0.0.1:1"]}
          ] do
        :peer.call(peer, :public_key, :cacerts_clear, [])

        assert {:error, :timeout} =
                 :peer.call(peer, module, function, [url, opts ++ extra], 5_000)
      end
    after
      :peer.stop(peer)
    end
  end

  test "malformed trust material returns a sanitized dial failure to the caller" do
    caller = self()

    {pid, ref} =
      spawn_monitor(fn ->
        result =
          Client.connect("https://127.0.0.1:1/mcp",
            network_policy: [
              allow_address: fn _, _ -> true end,
              cacerts: [<<0>>]
            ]
          )

        send(caller, {:result, result})
      end)

    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 1_000
    assert_received {:result, {:error, :connect_failed}}
  end

  test "owner death during a bounded TLS dial closes the pending socket" do
    {port, peer} = stalled_tls()

    owner =
      spawn(fn ->
        Client.connect("https://[::1]:#{port}/mcp", limits: [connect_timeout: 30_000])
      end)

    assert_receive {^peer, :client_hello, handler}, 5_000
    owner_monitor = Process.monitor(owner)
    Process.exit(owner, :kill)
    assert_receive {:DOWN, ^owner_monitor, :process, ^owner, :killed}, 5_000
    assert_receive {^peer, :closed, ^handler}, 5_000
  end

  test "cancelling an operation also terminates its active resolver" do
    {port, marker} = endpoint()
    owner = self()
    blocked = start_supervised!({Agent, fn -> false end})

    resolver = fn _host ->
      if Agent.get(blocked, & &1) do
        send(owner, {:resolving, self()})
        Process.sleep(:infinity)
      else
        {:ok, [{127, 0, 0, 1}]}
      end
    end

    assert {:ok, client} =
             Client.connect("http://mcp.invalid:#{port}/mcp",
               network_policy: [allow_loopback_http: true, resolver: resolver]
             )

    Agent.update(blocked, fn _old -> true end)
    operation = Client.start_tool_call(client, "mutating", %{})
    assert_receive {:resolving, pid}, 2_000
    monitor = Process.monitor(pid)
    assert :ok = Client.cancel(operation)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _}, 2_000
    refute_received {^marker, "tools/call", _authority}
  end

  test "keeps the original hostname for TLS validation and SNI when dialing IPv6" do
    owner = self()
    ipv6_loopback = {0, 0, 0, 0, 0, 0, 0, 1}
    tls = tls_config()

    sni = fn host ->
      send(owner, {:sni, host})
      []
    end

    {port, marker} =
      endpoint([
        :inet6,
        scheme: :https,
        ip: ipv6_loopback,
        thousand_island_options: [transport_options: [sni_fun: sni] ++ tls]
      ])

    policy = [
      resolver: fn _host -> {:ok, [ipv6_loopback]} end,
      allow_address: fn _endpoint, address -> address == ipv6_loopback end,
      cacerts: tls[:cacerts]
    ]

    assert {:ok, client} =
             Client.connect("https://mcp.invalid:#{port}/mcp", network_policy: policy)

    assert_received {:sni, ~c"mcp.invalid"}
    assert_received {:client_port, ^marker, before_port}
    assert {:ok, %{"tools" => []}} = Client.list_tools(client)
    assert_received {:client_port, ^marker, ^before_port}
    authority = "mcp.invalid:#{port}"
    assert_received {^marker, "server/discover", [^authority]}

    assert {:error, {:transport, %Mint.TransportError{}}} =
             Client.connect("https://wrong.invalid:#{port}/mcp", network_policy: policy)

    assert_received {:sni, ~c"wrong.invalid"}
    refute_received {^marker, "server/discover", _host}
  end

  test "applies the same destination policy to the first OAuth discovery request" do
    {port, owner} = endpoint()
    url = "http://127.0.0.1:#{port}/mcp"

    assert {:error, {:network_policy, :https_required}} =
             OAuth.discover(url, issuer: "https://issuer.invalid", network_policy: [])

    refute_received {^owner, _method, _host}
  end

  test "rechecks the destination for an SSE resume GET and session DELETE" do
    owner = self()
    address = start_supervised!({Agent, fn -> {127, 0, 0, 1} end})

    port =
      listen([], fn conn ->
        send(owner, {:method, conn.method})
        {:ok, body, conn} = read_body(conn)
        request = Jason.decode!(body)

        case request["method"] do
          "initialize" ->
            conn
            |> put_resp_header("mcp-session-id", "network-policy")
            |> reply(request, %{"protocolVersion" => "2025-11-25"})

          "notifications/initialized" ->
            send_resp(conn, 202, "")

          "tools/call" ->
            Agent.update(address, fn _old -> {192, 168, 0, 1} end)
            conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
            {:ok, conn} = chunk(conn, "id: has-cursor\nretry: 0\n\n")
            conn
        end
      end)

    policy = [
      allow_loopback_http: true,
      resolver: fn _host ->
        current = Agent.get(address, & &1)
        send(owner, {:dns, current})
        {:ok, [current]}
      end
    ]

    assert {:ok, client} =
             Client.connect("http://mcp.invalid:#{port}/mcp",
               protocol_version: "2025-11-25",
               network_policy: policy
             )

    expected_error = {:network_policy, :address_denied}

    assert {:error, {:outcome_unknown, ^expected_error}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    assert_received {:dns, {192, 168, 0, 1}}
    assert {:error, ^expected_error} = Client.close(client)
    assert_received {:dns, {192, 168, 0, 1}}

    for _ <- 1..3, do: assert_received({:method, "POST"})
    refute_receive {:method, _other_method}
  end

  test "retains destination validation for OAuth token refresh" do
    owner = self()
    tls = tls_config()
    token_url = "https://token.invalid/token"

    resolver = fn
      "mcp.invalid" ->
        {:ok, [{127, 0, 0, 1}]}

      "token.invalid" ->
        send(owner, :resolved_token_host)
        {:ok, [{192, 168, 2, 1}]}
    end

    port =
      listen(
        [scheme: :https, ip: {127, 0, 0, 1}, thousand_island_options: [transport_options: tls]],
        fn conn ->
          issuer = "https://mcp.invalid:#{conn.port}"

          case conn.request_path do
            "/mcp" ->
              send_resp(conn, 401, "")

            "/.well-known/oauth-protected-resource/mcp" ->
              json(conn, %{"resource" => issuer <> "/mcp", "authorization_servers" => [issuer]})

            "/.well-known/oauth-authorization-server" ->
              json(conn, %{
                "issuer" => issuer,
                "authorization_endpoint" => issuer <> "/authorize",
                "token_endpoint" => token_url,
                "code_challenge_methods_supported" => ["S256"]
              })
          end
        end
      )

    issuer = "https://mcp.invalid:#{port}"

    policy = [
      resolver: resolver,
      allow_address: fn _uri, address -> address == {127, 0, 0, 1} end,
      cacerts: tls[:cacerts]
    ]

    assert {:ok, oauth} = OAuth.discover(issuer <> "/mcp", issuer: issuer, network_policy: policy)
    assert {:error, {:network_policy, :address_denied}} = OAuth.refresh(oauth, "client", "secret")
    assert_received :resolved_token_host
  end

  defp stalled_tls(port \\ 0) do
    ref = make_ref()

    peer =
      start_supervised!(
        {ThousandIsland,
         port: port,
         num_acceptors: 1,
         transport_options: [:inet6, ip: {0, 0, 0, 0, 0, 0, 0, 1}, ipv6_v6only: true],
         handler_module: StalledTLS,
         handler_options: {self(), ref}}
      )

    {:ok, {_ip, port}} = ThousandIsland.listener_info(peer)
    {port, ref}
  end

  defp monitor_handshake(peer) do
    assert_receive {^peer, :client_hello, handler}, 3_000
    Process.monitor(handler)
  end

  defp tls_config do
    key_opts = [key: {:rsa, 2048, 65_537}, digest: :sha256]
    san = {:Extension, {2, 5, 29, 17}, false, [dNSName: ~c"mcp.invalid"]}
    :public_key.pkix_test_data(%{root: key_opts, peer: key_opts ++ [extensions: [san]]})
  end

  defp endpoint(opts \\ []) do
    owner = self()
    marker = make_ref()

    port =
      listen(opts, fn conn ->
        {:ok, body, conn} = read_body(conn)
        request = Jason.decode!(body)
        method = request["method"]
        authority = get_req_header(conn, "host") ++ get_req_header(conn, ":authority")
        authority = if authority == [], do: ["#{conn.host}:#{conn.port}"], else: authority
        send(owner, {:client_port, marker, get_peer_data(conn).port})
        send(owner, {marker, method, authority})

        result =
          case method do
            "server/discover" -> %{"supportedVersions" => ["2026-07-28"]}
            "tools/list" -> %{"tools" => []}
          end

        reply(conn, request, result)
      end)

    {port, marker}
  end

  defp listen(opts, handler) do
    plug = fn
      %{method: "GET", request_path: "/"} = conn, _opts -> send_resp(conn, 404, "")
      conn, _opts -> handler.(conn)
    end

    defaults = [plug: plug, port: 0, startup_log: false]
    opts = if opts == [], do: [ip: {127, 0, 0, 1}], else: opts
    server = start_supervised!({Bandit, opts ++ defaults})

    {:ok, {_ip, port}} = ThousandIsland.listener_info(server)
    port
  end

  defp reply(conn, request, result) do
    json(conn, %{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})
  end

  defp json(conn, body) do
    conn |> put_resp_content_type("application/json") |> send_resp(200, Jason.encode!(body))
  end
end
