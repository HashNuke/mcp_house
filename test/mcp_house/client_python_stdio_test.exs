defmodule McpHouse.ClientPythonStdioTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../../mcp-python-sdk", __DIR__)

  for revision <- ["2026-07-28", "2025-11-25"] do
    @tag revision: revision
    test "lists and calls tools over reference stdio with #{revision}", %{revision: revision} do
      python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
      script = Path.expand("../support/python_mcp_stdio.py", __DIR__)

      assert {:ok, client} =
               Client.connect_stdio(python, ["-B", script], protocol_version: revision)

      assert client.protocol_version == revision
      assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
      assert Enum.any?(tools, &(&1["name"] == "echo"))

      owner = self()

      assert {:ok, %{"content" => [%{"type" => "text", "text" => "stdio"}]}} =
               Client.call_tool(client, "echo", %{"text" => "stdio"},
                 on_progress: &send(owner, {:progress, &1["progress"]})
               )

      assert_received {:progress, progress}
      assert progress == 1

      assert :ok = Client.close(client)
      assert {:error, :stdio_closed} = Client.list_tools(client)
    end
  end
end
