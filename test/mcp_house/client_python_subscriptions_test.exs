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

  test "an unfiltered session listener delivers notifications and shares the subscription lease" do
    {_port, %{"url" => url}} = start_peer()
    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    owner = self()

    assert {:ok, stream} =
             Client.open_session_stream(client,
               on_ready: fn -> send(owner, :ready) end,
               on_notification: &send(owner, {:notice, &1})
             )

    assert_receive :ready, 2_000

    assert {:ok, duplicate} =
             Client.subscribe(client, %{"resourcesListChanged" => true}, fn _ -> :ok end)

    assert {:error, :subscription_already_open} = Client.await(duplicate)
    assert {:ok, _} = Client.call_tool(client, "publish", %{})
    assert_receive {:notice, %{"method" => "notifications/resources/list_changed"}}, 2_000
    assert :ok = Client.cancel(stream)
    assert {:error, :cancelled} = Client.await(stream)
    assert :ok = Client.close(client)
  end

  test "one legacy listener resumes repeated clean EOFs and cancels a pending resume" do
    {port, %{"url" => url}} = start_peer()
    owner = self()
    generation = :atomics.new(1, [])

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               request_headers: fn
                 %{http_method: "GET"} ->
                   {:ok,
                    [{"x-listener-generation", Integer.to_string(:atomics.get(generation, 1))}]}

                 _ ->
                   {:ok, []}
               end,
               cleanup_headers: fn _ -> {:ok, []} end,
               admit: fn context ->
                 if context.purpose == :resume and :atomics.get(generation, 1) == 3 do
                   send(owner, {:pending_resume, self()})

                   receive do
                     :release -> :ok
                   end
                 else
                   :ok
                 end
               end
             )

    filter = %{"resourcesListChanged" => true}

    assert {:ok, listener} =
             Client.subscribe(client, filter, &send(owner, {:notice, &1["method"]}),
               on_ready: fn _ -> send(owner, :listener_ready) end
             )

    assert %{"generation" => "0", "cursor" => "", "session" => session} = read_peer_message(port)
    assert_receive :listener_ready, 2_000

    cursors =
      for attempt <- 1..2 do
        assert {:ok, _} = Client.call_tool(client, "publish", %{})
        assert_receive {:notice, "notifications/resources/list_changed"}, 2_000
        :atomics.put(generation, 1, attempt)
        assert {:ok, _} = Client.call_tool(client, "interrupt_listener", %{})
        assert {:error, :await_timeout} = Client.await(listener, 100)
        expected = Integer.to_string(attempt)

        assert %{"generation" => ^expected, "session" => ^session, "cursor" => cursor} =
                 read_peer_message(port)

        assert cursor != ""
        cursor
      end

    assert length(Enum.uniq(cursors)) == 2
    assert {:ok, _} = Client.call_tool(client, "publish", %{})
    assert_receive {:notice, "notifications/resources/list_changed"}, 2_000
    :atomics.put(generation, 1, 3)
    assert {:ok, _} = Client.call_tool(client, "interrupt_listener", %{})
    assert_receive {:pending_resume, worker}, 2_000
    monitor = Process.monitor(worker)
    assert :ok = Client.cancel(listener)
    assert_receive {:DOWN, ^monitor, :process, ^worker, _reason}, 2_000
    assert {:error, :cancelled} = Client.await(listener)
    refute_received :listener_ready
    refute_receive {^port, {:data, {:eol, _}}}, 100
    assert :ok = Client.close(client)
  end

  defp start_peer do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    fixture = Path.expand("../support/python_mcp_subscriptions.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, ["-B", fixture]}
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
