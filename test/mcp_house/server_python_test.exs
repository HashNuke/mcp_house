defmodule McpHouse.ServerPythonTest do
  use ExUnit.Case, async: true

  @moduletag :python

  defmodule Router do
    use Plug.Router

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
          }
        ]
      ]
    )

    def echo(%{"text" => text}, _conn), do: {:ok, text}
  end

  setup do
    pid = start_supervised!({Bandit, plug: Router, ip: {127, 0, 0, 1}, port: 0})
    {:ok, {_ip, port}} = ThousandIsland.listener_info(pid)

    sdk =
      System.get_env("MCP_PYTHON_SDK_PATH", Path.expand("../../vendor/mcp-python-sdk", __DIR__))

    {:ok, sdk: sdk, url: "http://127.0.0.1:#{port}"}
  end

  test "Python discovers the mounted server and calls its echo tool", %{sdk: sdk, url: url} do
    run_python(sdk, "python_mcp_server_probe.py", [url <> "/mcp"])
  end

  test "Python SDK server wire tests pass against the mounted Plug", %{sdk: sdk, url: url} do
    run_python(sdk, "python_mcp_server_contract.py", [sdk, url])
  end

  defp run_python(sdk, filename, args) do
    script = Path.expand("../support/" <> filename, __DIR__)

    {output, status} =
      System.cmd(Path.join(sdk, ".venv/bin/python"), [script | args], stderr_to_stdout: true)

    assert status == 0, output
  end
end
