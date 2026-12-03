defmodule McpHouse.ClientNetworkPolicyTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.OAuth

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
    assert_receive {:resolving, pid}
    monitor = Process.monitor(pid)
    assert :ok = Client.cancel(operation)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _}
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

    assert {:ok, _client} =
             Client.connect("https://mcp.invalid:#{port}/mcp", network_policy: policy)

    assert_received {:sni, ~c"mcp.invalid"}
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
    plug = fn conn, _opts -> handler.(conn) end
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
