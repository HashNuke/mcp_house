defmodule McpHouse.ClientPythonSubscriptionsTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)

  for revision <- ["2026-07-28", "2025-11-25"] do
    @tag revision: revision
    test "streams and cleans up Python notifications with #{revision}", %{revision: revision} do
      {port, %{"url" => url}} = start_peer()
      assert {:ok, client} = Client.connect(url, protocol_version: revision)
      owner = self()
      filter = %{"resourcesListChanged" => true, "resourceSubscriptions" => ["test://watched"]}

      assert {:ok, subscription} =
               Client.subscribe(client, filter, &send(owner, {:event, &1}),
                 on_ready: &send(owner, {:ready, &1})
               )

      assert_receive {:ready, ^filter}, 2_000

      if revision == "2025-11-25" do
        assert {:ok, duplicate} = Client.subscribe(client, filter, fn _event -> :ok end)
        assert {:error, :subscription_already_open} = Client.await(duplicate)
      end

      assert {:ok, %{"content" => [%{"text" => "published"}]}} =
               Client.call_tool(client, "publish", %{})

      assert_receive {:event, %{"method" => "notifications/resources/list_changed"}}, 2_000

      assert_receive {:event,
                      %{
                        "method" => "notifications/resources/updated",
                        "params" => %{"uri" => "test://watched"}
                      }},
                     2_000

      assert :ok = Client.cancel(subscription)
      assert {:error, :cancelled} = Client.await(subscription)

      if revision == "2025-11-25" do
        assert %{"unsubscribed" => "test://watched"} = read_peer_message(port)
      end

      assert :ok = Client.close(client)
    end
  end

  defp start_peer do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    fixture = Path.expand("../support/python_mcp_subscriptions.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, [fixture]}
      ])

    {port, read_peer_message(port)}
  end

  defp read_peer_message(port) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        Jason.decode!(line)

      {^port, {:exit_status, status}} ->
        flunk("Subscription Python peer exited with status #{status}")
    after
      10_000 -> flunk("Subscription Python peer did not respond")
    end
  end
end
