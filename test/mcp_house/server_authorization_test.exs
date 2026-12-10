defmodule McpHouse.ServerAuthorizationTest do
  alias McpHouse.Test.ConfigurableServer
  use ExUnit.Case, async: true

  alias McpHouse.Server.Authorization
  import Plug.Conn
  import Plug.Test

  defmodule ProtectedMount do
    @behaviour Plug
    @impl true
    def init(_),
      do:
        ConfigurableServer.init(
          name: "protected",
          version: "1",
          fixture_tools: [
            %{
              name: "whoami",
              description: "Return the verified principal",
              input_schema: %{"type" => "object"},
              handler: fn _, conn -> {:ok, conn.assigns.mcp_principal} end
            }
          ]
        )

    @impl true
    def call(%{request_path: path} = conn, server)
        when path in ["/mcp", "/.well-known/oauth-protected-resource/mcp"] do
      # Bandit assigns a fresh loopback port to each test listener.
      auth = McpHouse.ServerAuthorizationTest.opts("http://127.0.0.1:#{conn.port}/mcp")
      conn = Authorization.call(conn, auth)
      if conn.halted, do: conn, else: ConfigurableServer.call(conn, server)
    end

    def call(conn, _), do: Plug.Conn.send_resp(conn, 404, "")
  end

  @tag :python
  test "Python discovers the protected resource and calls a principal-bound tool" do
    pid = start_supervised!({Bandit, plug: ProtectedMount, ip: {127, 0, 0, 1}, port: 0})
    {:ok, {_, port}} = ThousandIsland.listener_info(pid)

    sdk =
      System.get_env("MCP_PYTHON_SDK_PATH", Path.expand("../../vendor/mcp-python-sdk", __DIR__))

    script = Path.expand("../support/python_mcp_authorization.py", __DIR__)

    {output, status} =
      System.cmd(
        Path.join(sdk, ".venv/bin/python"),
        [script, "http://127.0.0.1:#{port}/mcp", sdk],
        stderr_to_stdout: true
      )

    assert status == 0, output
  end

  def opts(resource) do
    Authorization.init(
      resource: resource,
      authorization_servers: ["https://issuer.example"],
      scopes_supported: ["read", "write"],
      verify: fn
        "good", _conn -> {:ok, "alice"}
        "empty", _conn -> {:insufficient_scope, []}
        "bad-scopes", _conn -> {:insufficient_scope, ["bad scope"]}
        "nil", _conn -> {:ok, nil}
        "limited", _conn -> {:insufficient_scope, ["write"]}
        _, _conn -> :invalid_token
      end
    )
  end

  test "only public metadata bypasses authentication" do
    config = opts("https://mcp.example/mcp")
    path = "/.well-known/oauth-protected-resource/mcp"
    metadata = Authorization.call(conn(:get, path), config)
    assert metadata.halted

    assert Jason.decode!(metadata.resp_body) == %{
             "resource" => "https://mcp.example/mcp",
             "authorization_servers" => ["https://issuer.example"],
             "bearer_methods_supported" => ["header"],
             "scopes_supported" => ["read", "write"]
           }

    for request <- [conn(:post, path), conn(:get, "/mcp"), conn(:delete, "/mcp")] do
      rejected = Authorization.call(request, config)
      assert rejected.status == 401 and rejected.halted

      assert get_resp_header(rejected, "www-authenticate") ==
               [~s(Bearer resource_metadata="https://mcp.example#{path}")]
    end
  end

  test "binds the verified principal and distinguishes invalid tokens from insufficient scope" do
    config = opts("https://mcp.example/mcp")

    run = fn headers ->
      request = %{conn(:post, "/mcp") | req_headers: headers}
      Authorization.call(request, config)
    end

    allowed = run.([{"authorization", "bEaReR good"}])
    refute allowed.halted
    assert allowed.assigns.mcp_principal == "alice"

    for token <- ["wrong", "nil"] do
      assert %{status: 401, halted: true} =
               rejected = run.([{"authorization", "Bearer #{token}"}])

      assert hd(get_resp_header(rejected, "www-authenticate")) =~ ~s(error="invalid_token")
    end

    for headers <- [
          [{"authorization", "Bearer good"}, {"authorization", "Bearer wrong"}],
          [{"authorization", "Bearer"}],
          [{"authorization", "Bearer a b"}]
        ] do
      assert %{status: 400, halted: true} = rejected = run.(headers)
      assert hd(get_resp_header(rejected, "www-authenticate")) =~ ~s(error="invalid_request")
    end

    assert %{status: 401} = unsupported = run.([{"authorization", "Basic abc"}])
    refute hd(get_resp_header(unsupported, "www-authenticate")) =~ "error="

    for token <- ["empty", "bad-scopes"] do
      assert %{status: 403} = denied = run.([{"authorization", "Bearer #{token}"}])
      assert hd(get_resp_header(denied, "www-authenticate")) =~ ~s(error="insufficient_scope")
      refute hd(get_resp_header(denied, "www-authenticate")) =~ "scope="
    end

    assert %{status: 403, halted: true} = rejected = run.([{"authorization", "Bearer limited"}])

    assert hd(get_resp_header(rejected, "www-authenticate")) =~
             ~s(error="insufficient_scope", scope="write")
  end

  test "rejects invalid endpoints and options before mounting" do
    base = [
      resource: "https://mcp.example/",
      authorization_servers: ["https://issuer.example"],
      verify: fn _, _ -> :invalid_token end
    ]

    for overrides <- [
          [resource: "http://remote.example"],
          [resource: "https://host/mcp?q=1"],
          [resource: "https://h/#frag"],
          [resource: "https://a@h/mcp"],
          [authorization_servers: []],
          [verify: fn -> nil end],
          [scopes_supported: ["invalid scope"]]
        ] do
      assert_raise ArgumentError, fn -> Authorization.init(Keyword.merge(base, overrides)) end
    end

    config = Authorization.init(base)
    conn = Authorization.call(conn(:get, "/.well-known/oauth-protected-resource"), config)
    refute Map.has_key?(Jason.decode!(conn.resp_body), "scopes_supported")
  end
end
