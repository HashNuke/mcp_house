defmodule McpHouse.ClientCredentialsTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  test "a preflight denial can stop an anonymous request before DNS" do
    owner = self()

    assert {:error, {:admission_denied, :retired}} =
             Client.connect("http://mcp.invalid/mcp",
               prepare_request: fn %{purpose: :operation} -> {:error, :retired} end,
               network_policy: [
                 allow_loopback_http: true,
                 resolver: fn _ ->
                   send(owner, :dns)
                   {:error, :offline}
                 end
               ]
             )

    refute_received :dns
  end

  test "opt-in credential denial follows endpoint approval and precedes DNS" do
    owner = self()
    url = "https://mcp.invalid/mcp"

    provider = fn %{http_method: "POST"} ->
      send(owner, :headers)
      {:error, :revoked}
    end

    policy = [
      allow_endpoint: fn _ ->
        send(owner, :approved)
        true
      end,
      resolver: fn _ ->
        send(owner, :dns)
        {:error, :unreachable}
      end
    ]

    opts = [network_policy: policy, request_headers: provider, request_headers_phase: :before_dns]

    assert {:error, {:credentials_denied, :revoked}} = Client.connect(url, opts)
    assert_received :approved
    assert_received :headers
    refute_received :dns

    denied = Keyword.put(policy, :allow_endpoint, fn _ -> false end)

    assert {:error, {:network_policy, :endpoint_denied}} =
             Client.connect(url, Keyword.put(opts, :network_policy, denied))

    refute_received :headers
    refute_received :dns
  end

  test "cleanup preflight can withhold DELETE before a single-use grant is claimed" do
    {url, marker} = endpoint()
    owner = self()
    permission = make_ref()

    {:ok, client} =
      Client.connect(url,
        protocol_version: "2025-11-25",
        prepare_request: fn
          %{http_method: "DELETE", cleanup_context: ^permission} -> {:error, :revoked}
          _ -> :ok
        end,
        cleanup_headers: fn _ ->
          send(owner, :claimed)
          {:ok, []}
        end
      )

    assert {:error, {:admission_denied, :revoked}} = Client.close(client, context: permission)
    refute_received :claimed
    refute_received {^marker, "DELETE", _}
  end

  test "reuses scoped OAuth headers and checks admission for each tool request" do
    {url, marker} = endpoint()
    owner = self()
    allowed = start_supervised!({Agent, fn -> true end})

    snapshot = [{"authorization", "Bearer oauth-test-snapshot"}, {"X-Tenant", "tenant"}]

    provider = fn context ->
      send(owner, {:credentials, context})
      {:ok, snapshot}
    end

    admit = fn %{rpc_method: method} ->
      if method == "tools/call" and not Agent.get(allowed, & &1),
        do: {:error, :revoked},
        else: :ok
    end

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               headers: [{"X-App", "phoenix"}],
               request_headers: provider,
               admit: admit
             )

    assert {:ok, %{"content" => []}} = Client.call_tool(client, "mutating", %{})

    assert_received {:credentials,
                     %{rpc_method: "tools/call", purpose: :operation, session_id: "session"}}

    assert_received {^marker, "tools/call", headers}
    assert {"authorization", "Bearer oauth-test-snapshot"} in headers
    assert {"x-tenant", "tenant"} in headers
    assert {"x-app", "phoenix"} in headers

    Agent.update(allowed, fn _old -> false end)

    assert {:error, {:not_submitted, {:admission_denied, :revoked}}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    refute_receive {^marker, "tools/call", _headers}
    refute inspect(client) =~ "oauth-test-snapshot"
  end

  test "rejects reserved, duplicate and malformed custom headers before writing" do
    {url, marker} = endpoint()

    for pair <- [{"Mcp-Session-Id", "forged"}, {"Host", "wrong"}, {"X-Custom", "line\r\nbreak"}] do
      assert {:error, :invalid_credential_headers} = Client.connect(url, headers: [pair])
    end

    assert {:error, :invalid_credential_headers} =
             Client.connect(url, headers: [{"X-Custom", "value"}, {"x-custom", "other"}])

    assert {:error, :invalid_credential_headers} =
             Client.connect(url,
               headers: [{"Authorization", "Basic hidden"}],
               bearer_token: "bearer"
             )

    refute_receive {^marker, _method, _headers}
  end

  test "a larger aggregate budget carries saved bearer and custom fields intact" do
    {url, marker} = endpoint()
    token = String.duplicate("x", 8192)
    fields = [{"mcp-example", "first\tsecond"}, {"x-large", String.duplicate("y", 8192)}]

    assert {:ok, _} =
             Client.connect(url, bearer_token: token, headers: fields, header_max_bytes: 32_768)

    assert_received {^marker, "server/discover", wire}
    assert {"authorization", "Bearer " <> token} in wire
    assert Enum.all?(fields, &(&1 in wire))
  end

  test "a host can budget exactly 32 maximal saved fields at the wire" do
    {url, marker} = endpoint()
    value = String.duplicate("x", 8192)
    fields = for i <- 1..32, do: {String.pad_leading(to_string(i), 128, "h"), value}
    budget = 32 * (128 + 8192 + 4)

    assert {:error, :invalid_credential_headers} =
             Client.connect(url, headers: fields, header_max_bytes: budget - 1)

    assert {:ok, _client} = Client.connect(url, headers: fields, header_max_bytes: budget)
    assert_received {^marker, "server/discover", wire}
    assert Enum.all?(fields, &(&1 in wire))
  end

  test "protocol fields are reserved even when absent from the current wire headers" do
    {url, marker} = endpoint()

    for name <-
          ~w(Accept Accept-Encoding Content-Type Content-Length Host Last-Event-ID MCP-Method
                   MCP-Name MCP-Session-ID MCP-Protocol-Version MCP-Param-Example) do
      assert {:error, :invalid_credential_headers} =
               Client.connect(url, protocol_version: "2025-11-25", headers: [{name, "override"}])
    end

    refute_received {^marker, _, _}
  end

  test "uses a separate cleanup grant and never calls the live provider for DELETE" do
    {url, marker} = endpoint()
    owner = self()

    live = fn context ->
      send(owner, {:live, context.purpose})
      {:ok, [{"authorization", "Bearer live"}]}
    end

    opts = [protocol_version: "2025-11-25", request_headers: live]
    assert {:ok, client} = Client.connect(url, opts)
    assert {:error, :cleanup_grant_required} = Client.close(client)
    refute_receive {^marker, "DELETE", _headers}
    refute_received {:live, :cleanup}

    for denial <- [:expired, :revoked] do
      assert {:ok, client} =
               Client.connect(
                 url,
                 Keyword.put(opts, :cleanup_headers, fn _ ->
                   {:error, denial}
                 end)
               )

      assert {:error, {:cleanup_denied, ^denial}} = Client.close(client)
      refute_received {^marker, "DELETE", _headers}
    end

    cleanup = fn %{purpose: :cleanup, http_method: "DELETE", session_id: "session"} ->
      {:ok, [{"authorization", "Bearer snapshot"}]}
    end

    assert {:ok, client} = Client.connect(url, Keyword.put(opts, :cleanup_headers, cleanup))
    assert :ok = Client.close(client)
    assert_received {^marker, "DELETE", headers}
    assert {"authorization", "Bearer snapshot"} in headers
    refute_received {:live, :cleanup}
  end

  test "close forwards a one-use context to its configured cleanup provider within the caller budget" do
    {url, marker} = endpoint()
    permission = make_ref()
    owner = self()
    used = :atomics.new(1, [])

    grant = fn
      %{cleanup_context: ^permission, deadline: deadline, http_method: "DELETE"} ->
        send(owner, {:close_budget, deadline - System.monotonic_time(:millisecond)})

        if :atomics.add_get(used, 1, 1) == 1,
          do: {:ok, [{"authorization", "Bearer close"}]},
          else: {:error, :used}

      _ ->
        {:error, :denied}
    end

    {:ok, client} = Client.connect(url, protocol_version: "2025-11-25", cleanup_headers: grant)
    assert {:error, {:cleanup_denied, :denied}} = Client.close(client, context: make_ref())
    assert :ok = Client.close(client, context: permission, timeout: 500)
    assert_received {:close_budget, remaining}
    assert remaining in 1..500
    assert {:error, {:cleanup_denied, :used}} = Client.close(client, context: permission)
    assert_received {^marker, "DELETE", headers}
    assert {"authorization", "Bearer close"} in headers
    refute_received {^marker, "DELETE", _}
  end

  test "explicit close context requires a cleanup provider and ordinary close retains its budget" do
    {url, marker} = endpoint()
    {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    assert {:error, :cleanup_grant_required} = Client.close(client, context: :claim)
    refute_received {^marker, "DELETE", _}

    owner = self()

    {:ok, client} =
      Client.connect(url,
        protocol_version: "2025-11-25",
        timeout: 500,
        limits: [cleanup_timeout: 2_500],
        cleanup_headers: fn context ->
          send(owner, {:budget, context.deadline - System.monotonic_time(:millisecond)})
          {:ok, []}
        end
      )

    assert :ok = Client.close(client)
    assert_received {:budget, budget}
    assert budget > 500
  end

  test "redacts malformed or failed header providers before submission" do
    {url, marker} = endpoint()
    secret = "unlogged-test-secret"

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for {provider, expected} <- [
              {fn -> raise secret end, :credentials_failed},
              {fn -> {:error, secret} end, :credentials_failed},
              {fn -> {:ok, [{"x-secret", secret}]} end, :invalid_credential_headers}
            ] do
          request_headers = fn
            %{rpc_method: "tools/call"} -> provider.()
            _context -> {:ok, []}
          end

          assert {:ok, client} =
                   Client.connect(url, header_max_bytes: 10, request_headers: request_headers)

          assert {:error, {:not_submitted, ^expected}} =
                   Client.call_tool(client, "mutating", %{}, submission_errors: true)
        end
      end)

    refute log =~ secret
    refute_received {^marker, "tools/call", _headers}
  end

  test "an interrupted unsubscribe uses the cleanup grant for the resume GET" do
    {url, marker} = endpoint()
    owner = self()

    live = fn context ->
      send(owner, {:live, context.purpose})
      {:ok, [{"authorization", "Bearer live"}]}
    end

    grant = fn %{purpose: :cleanup, http_method: method} ->
      send(owner, {:grant, method})
      {:ok, [{"authorization", "Bearer saved"}]}
    end

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               request_headers: live,
               prepare_request: fn context ->
                 send(owner, {:preflight, context.http_method, context.resuming?})
                 :ok
               end,
               cleanup_headers: grant
             )

    assert {:ok, subscription} =
             Client.subscribe(
               client,
               %{"resourceSubscriptions" => ["file:///watched"]},
               fn _ -> :ok end,
               on_ready: fn _filter -> send(owner, :ready) end
             )

    assert_receive :ready, 1_000
    assert :ok = Client.cancel(subscription)
    assert_received {:grant, "POST"}
    assert_received {:grant, "POST"}
    assert_received {:grant, "GET"}
    assert_received {:preflight, "GET", true}
    assert_received {^marker, "resumed cleanup", headers}
    assert {"authorization", "Bearer saved"} in headers
    assert_received {^marker, "cleanup ping reply", ping_headers}
    assert {"authorization", "Bearer saved"} in ping_headers
    refute_received {:live, :resume}
  end

  test "uses an existing cleanup grant if readiness fails after allocating a session" do
    {url, marker} = endpoint()

    admit = fn
      %{rpc_method: "notifications/initialized"} -> {:error, :revoked}
      _context -> :ok
    end

    cleanup = fn %{purpose: :cleanup, session_id: "session"} -> {:ok, []} end

    assert {:error, {:admission_denied, :revoked}} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               admit: admit,
               cleanup_headers: cleanup
             )

    assert_received {^marker, "initialize", _headers}
    assert_received {^marker, "DELETE", headers}
    assert {"mcp-session-id", "session"} in headers
    refute_received {^marker, "notifications/initialized", _headers}
  end

  test "automatic retirement runs non-consuming preflight without an explicit grant" do
    {url, marker} = endpoint(:invalid_initialize)
    owner = self()

    assert {:error, :invalid_response} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               prepare_request: fn
                 %{http_method: "DELETE", session_id: "session"} = ctx ->
                   send(owner, {:retiring, ctx[:cleanup_context]})
                   {:error, :grant_required}

                 _ ->
                   :ok
               end,
               cleanup_headers: fn _ ->
                 send(owner, :claimed)
                 {:ok, []}
               end
             )

    assert_received {:retiring, nil}
    refute_received :claimed
    refute_received {^marker, "DELETE", _}
  end

  test "attempts retirement of a session ID received with an invalid initialize body" do
    {url, marker} = endpoint(:invalid_initialize)
    cleanup = fn %{purpose: :cleanup, session_id: "session"} -> {:ok, []} end

    assert {:error, :invalid_response} =
             Client.connect(url, protocol_version: "2025-11-25", cleanup_headers: cleanup)

    assert_received {^marker, "DELETE", headers}
    assert {"mcp-session-id", "session"} in headers
    refute_received {^marker, "notifications/initialized", _headers}
  end

  test "uses the allocated session ID when resuming an interrupted initialize" do
    for {outcome, expected} <- [{:resume_initialize, :ok}, {:fail_resume, :error}] do
      {url, marker} = endpoint(outcome)
      cleanup = fn %{purpose: :cleanup, session_id: "session"} -> {:ok, []} end

      result = Client.connect(url, protocol_version: "2025-11-25", cleanup_headers: cleanup)
      assert_received {^marker, "resume initialize", headers}
      assert {"mcp-session-id", "session"} in headers

      case expected do
        :ok ->
          assert {:ok, _client} = result
          assert_received {^marker, "notifications/initialized", headers}
          assert {"mcp-session-id", "session"} in headers
          refute_received {^marker, "DELETE", _headers}

        :error ->
          assert {:error, {:http, 404}} = result
          assert_received {^marker, "DELETE", headers}
          assert {"mcp-session-id", "session"} in headers
      end
    end
  end

  defp endpoint(scenario \\ :default) do
    marker = make_ref()
    owner = self()

    plug = fn
      %{method: "DELETE"} = conn, _opts ->
        send(owner, {marker, "DELETE", conn.req_headers})
        send_resp(conn, 204, "")

      %{method: "GET"} = conn, _opts ->
        handle_stream(conn, owner, marker, scenario)

      conn, _opts ->
        {:ok, body, conn} = read_body(conn)
        request = Jason.decode!(body)
        method = Map.get(request, "method", "cleanup ping reply")
        send(owner, {marker, method, conn.req_headers})

        case method do
          "initialize" ->
            conn |> put_resp_header("mcp-session-id", "session") |> initialize(request, scenario)

          "server/discover" ->
            reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})

          "notifications/initialized" ->
            send_resp(conn, 202, "")

          "tools/call" ->
            reply(conn, request, %{"content" => []})

          "resources/subscribe" ->
            reply(conn, request, %{})

          "resources/unsubscribe" ->
            ping = ~s(data: {"jsonrpc":"2.0","id":"cleanup-ping","method":"ping"}\n\n)
            event_stream(conn, ping <> "id: cleanup-#{request["id"]}\nretry: 0\n\n")

          "cleanup ping reply" ->
            assert request == %{"jsonrpc" => "2.0", "id" => "cleanup-ping", "result" => %{}}
            send_resp(conn, 202, "")
        end
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    {"http://127.0.0.1:#{port}/mcp", marker}
  end

  defp initialize(conn, _request, :invalid_initialize),
    do: conn |> put_resp_content_type("application/json") |> send_resp(200, "{")

  defp initialize(conn, request, scenario) when scenario in [:resume_initialize, :fail_resume],
    do: event_stream(conn, "id: init-#{request["id"]}\nretry: 0\n\n")

  defp initialize(conn, request, _scenario) do
    reply(conn, request, %{
      "protocolVersion" => "2025-11-25",
      "capabilities" => %{"resources" => %{"subscribe" => true}}
    })
  end

  defp handle_stream(conn, owner, marker, scenario) do
    case get_req_header(conn, "last-event-id") do
      ["init-" <> id] ->
        send(owner, {marker, "resume initialize", conn.req_headers})

        if scenario == :fail_resume do
          send_resp(conn, 404, "")
        else
          event_result(conn, id, %{"protocolVersion" => "2025-11-25"})
        end

      ["cleanup-" <> id] ->
        send(owner, {marker, "resumed cleanup", conn.req_headers})
        event_result(conn, id, %{})

      [] ->
        conn = event_stream(conn, ": ready\n\n")
        Process.sleep(250)
        conn
    end
  end

  defp event_result(conn, id, result) do
    result = Jason.encode!(%{jsonrpc: "2.0", id: String.to_integer(id), result: result})
    event_stream(conn, "data: #{result}\n\n")
  end

  defp event_stream(conn, payload) do
    conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
    {:ok, conn} = chunk(conn, payload)
    conn
  end

  defp reply(conn, request, result) do
    body = Jason.encode!(%{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})
    conn |> put_resp_content_type("application/json") |> send_resp(200, body)
  end
end
