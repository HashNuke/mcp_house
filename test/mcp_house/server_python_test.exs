defmodule McpHouse.ServerPythonTest do
  use ExUnit.Case, async: true

  defmodule Router do
    use Plug.Router

    plug(:authenticate)
    plug(:match)
    plug(:dispatch)

    forward("/mcp",
      to: McpHouse.Server,
      init_opts: [
        name: "reference echo",
        version: "1",
        tools: [
          %{
            name: "echo",
            description: "Return the supplied text",
            input_schema: %{
              "type" => "object",
              "properties" => %{"text" => %{"type" => "string"}},
              "required" => ["text"]
            },
            handler: &__MODULE__.echo/2
          },
          %{
            name: "search",
            description: "Search the supplied region",
            input_schema: %{
              "type" => "object",
              "properties" => %{"region" => %{"type" => "string", "x-mcp-header" => "Region"}}
            },
            handler: &__MODULE__.search/2
          }
        ]
      ]
    )

    forward("/session",
      to: McpHouse.Server,
      init_opts: [
        name: "session server",
        version: "1",
        protocol_versions: ["2025-11-25"],
        sessions: [
          namespace: "test",
          principal: &__MODULE__.principal/1,
          store: {McpHouse.Server.SessionStore.Memory, __MODULE__.Sessions}
        ],
        tools: [
          %{
            name: "echo",
            description: "Echo",
            input_schema: %{"type" => "object"},
            handler: &__MODULE__.echo/2
          }
        ]
      ]
    )

    defp authenticate(conn, _) do
      if Plug.Conn.get_req_header(conn, "authorization") == ["Bearer test-client"] do
        Plug.Conn.assign(conn, :client_id, "client")
      else
        conn
      end
    end

    def principal(conn), do: conn.assigns[:client_id]
    def search(args, _conn), do: {:ok, args}

    def echo(%{"text" => text}, _conn), do: {:ok, text}
  end

  setup do
    start_supervised!({McpHouse.Server.SessionStore.Memory, name: Router.Sessions})
    pid = start_supervised!({Bandit, plug: Router, ip: {127, 0, 0, 1}, port: 0})
    {:ok, {_ip, port}} = ThousandIsland.listener_info(pid)

    sdk =
      System.get_env("MCP_PYTHON_SDK_PATH", Path.expand("../../vendor/mcp-python-sdk", __DIR__))

    {:ok, sdk: sdk, url: "http://127.0.0.1:#{port}"}
  end

  @tag :python
  test "Python discovers the mounted server and calls its echo tool", %{sdk: sdk, url: url} do
    run_python(sdk, "python_mcp_server_probe.py", [url <> "/mcp"])
  end

  @tag :python
  test "Python auto-negotiates a principal-bound session and closes it", %{sdk: sdk, url: url} do
    run_python(sdk, "python_mcp_handshake.py", [url <> "/session"])
  end

  for revision <- ~w(2024-11-05 2025-03-26 2025-06-18 2025-11-25) do
    @tag :python
    @tag revision: revision
    test "Python negotiates #{revision} on a restricted mount", %{sdk: sdk, revision: revision} do
      opts = [
        name: "legacy",
        version: "1",
        protocol_versions: [revision],
        tools: [
          %{
            name: "echo",
            description: "Echo",
            input_schema: %{"type" => "object"},
            handler: &Router.echo/2
          }
        ]
      ]

      owner = self()

      opts =
        if revision == "2024-11-05" do
          tag = make_ref()

          :ok =
            :telemetry.attach(
              tag,
              [:mcp_house, :server, :session],
              &__MODULE__.observe_close/4,
              owner
            )

          on_exit(fn -> :telemetry.detach(tag) end)

          opts
          |> Keyword.put(:legacy_sse_keepalive, 120)
          |> Keyword.put(:sessions,
            store: {McpHouse.Server.SessionStore.Memory, Router.Sessions},
            namespace: "sse",
            principal: fn conn ->
              if conn.method == "GET", do: send(owner, {:stream, self()})
              "test"
            end
          )
        else
          opts
        end

      pid =
        start_supervised!({Bandit, plug: {McpHouse.Server, opts}, ip: {127, 0, 0, 1}, port: 0},
          id: :legacy
        )

      {:ok, {_, port}} = ThousandIsland.listener_info(pid)
      run_python(sdk, "python_mcp_handshake.py", ["http://127.0.0.1:#{port}/mcp", revision])

      if revision == "2024-11-05" do
        assert_receive {:stream, pid}
        assert_receive {:closed, ^pid}, 340
        assert Registry.keys(McpHouse.LegacyStreams, pid) == []
        assert :ets.info(:sys.get_state(Router.Sessions).table, :size) == 0
      end
    end
  end

  @tag :python_server_contract
  test "Python SDK server wire tests pass against the mounted Plug", %{sdk: sdk, url: url} do
    run_python(sdk, "python_mcp_server_contract.py", [sdk, url])
  end

  def observe_close(_, _, %{operation: :close, outcome: :ok}, owner),
    do: send(owner, {:closed, self()})

  def observe_close(_, _, _, _), do: :ok

  defp run_python(sdk, filename, args) do
    script = Path.expand("../support/" <> filename, __DIR__)

    {output, status} =
      System.cmd(Path.join(sdk, ".venv/bin/python"), [script | args], stderr_to_stdout: true)

    assert status == 0, output
  end
end
