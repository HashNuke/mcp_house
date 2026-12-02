defmodule McpHouse.ClientPythonTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../../mcp-python-sdk", __DIR__)

  for mode <- ["json", "sse"], revision <- ["2026-07-28", "2025-11-25"] do
    @tag mode: mode, revision: revision
    test "calls the reference server with #{revision} in #{mode} mode", %{
      mode: mode,
      revision: revision
    } do
      {port, %{"url" => url, "exchange" => exchange}} = start_peer(mode, revision)
      reference_call = List.last(exchange)
      assert reference_call["headers"]["mcp-protocol-version"] == revision
      assert reference_call["request"]["params"]["arguments"] == %{"text" => "reference echo"}
      assert reference_call["response"] =~ "reference echo"

      expected_type = if mode == "json", do: "application/json", else: "text/event-stream"
      assert reference_call["content_type"] == expected_type

      assert {:ok, client} = Client.connect(url)
      assert client.protocol_version == revision
      assert is_binary(client.session_id) == (revision == "2025-11-25")
      assert client.server_info["name"] == "McpHouse reference peer"

      assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
      echo = Enum.find(tools, &(&1["name"] == "echo"))
      assert echo["inputSchema"]["properties"]["text"]["type"] == "string"
      assert echo["inputSchema"]["required"] == ["text"]

      assert {:ok, %{"content" => [%{"type" => "text", "text" => "hello from Elixir"}]}} =
               Client.call_tool(client, "echo", %{"text" => "hello from Elixir"},
                 progress_token: "echo"
               )

      assert %{"echo_content_type" => ^expected_type} = read_peer_message(port)

      assert {:ok, %{"isError" => true}} = Client.call_tool(client, "fail", %{})
      assert :ok = Client.close(client)

      if client.session_id do
        assert {:error, :session_expired} = Client.list_tools(client)
      end
    end
  end

  defp start_peer(mode, revision) do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_peer.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, [script, mode, revision]}
      ])

    {port, read_peer_message(port)}
  end

  defp read_peer_message(port) do
    receive do
      {^port, {:data, {:eol, line}}} -> Jason.decode!(line)
      {^port, {:exit_status, status}} -> flunk("Python MCP peer exited with status #{status}")
    after
      10_000 -> flunk("Timed out waiting for the Python MCP peer")
    end
  end
end
