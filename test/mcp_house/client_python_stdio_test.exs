defmodule McpHouse.ClientPythonStdioTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)

  for revision <- ~w(2026-07-28 2025-11-25 2025-06-18 2025-03-26 2024-11-05) do
    @tag revision: revision
    test "lists and calls tools over reference stdio with #{revision}", %{revision: revision} do
      python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
      script = Path.expand("../support/python_mcp_stdio.py", __DIR__)

      assert {:ok, client} =
               Client.connect_stdio(python, ["-B", script],
                 protocol_version: revision,
                 on_elicitation: fn _params ->
                   %{"action" => "accept", "content" => %{"name" => "stdio"}}
                 end
               )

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

      if revision >= "2025-06-18" do
        assert {:ok, %{"content" => [%{"text" => "accepted stdio"}]}} =
                 Client.call_tool(client, "ask", %{})
      end

      assert :ok = Client.close(client)
      assert {:error, :stdio_closed} = Client.list_tools(client)
    end
  end

  test "an oversized reference SDK tool response closes stdio" do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_stdio.py", __DIR__)

    assert {:ok, client} =
             Client.connect_stdio(python, ["-B", script],
               protocol_version: "2025-11-25",
               limits: [response_bytes: 4096]
             )

    assert {:error, {:size_limit, :response_bytes}} =
             Client.call_tool(client, "echo", %{"text" => String.duplicate("x", 8192)})

    assert :ok = Client.close(client)
  end

  @tag :tmp_dir
  test "modern stdio cancels the active round after elicitation", %{tmp_dir: directory} do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_stdio.py", __DIR__)

    assert {:ok, client} =
             Client.connect_stdio(python, ["-B", script],
               protocol_version: "2026-07-28",
               on_elicitation: fn _params ->
                 %{"action" => "accept", "content" => %{"name" => "Ada"}}
               end
             )

    marker = Path.join(directory, "cancelled")
    owner = self()

    operation =
      Client.start_tool_call(client, "wait_after_input", %{"trace" => marker},
        on_progress: &send(owner, {:progress, &1["message"]})
      )

    assert_receive {:progress, "continuation started"}, 2_000
    assert :ok = Client.cancel(operation)
    assert {:error, :cancelled} = Client.await(operation)
    assert await_marker(marker, 100) == {:ok, "accept"}
    assert :ok = Client.close(client)
  end

  defp await_marker(path, attempts) do
    case File.read(path) do
      {:error, :enoent} when attempts > 0 ->
        Process.sleep(10)
        await_marker(path, attempts - 1)

      result ->
        result
    end
  end
end
