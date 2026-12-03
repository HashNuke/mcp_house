defmodule McpHouse.ClientStdioTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client
  alias McpHouse.Client.Stdio

  test "assembles split messages and keeps stderr out of the protocol" do
    script = """
    IFS= read -r request
    printf '%s\\n' '{"jsonrpc":"2.0","id":9,"result":{"ok":false}}' >&2
    printf '%s' '{"jsonrpc":"2.0","id":9,'
    sleep 0.02
    printf '%s\\n' '"result":{"ok":true}}'
    IFS= read -r request
    """

    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])
    assert {:ok, %{"ok" => true}, []} = Stdio.exchange(transport, "{}", 9, 1_000)
    assert :ok = Stdio.close(transport)
    refute Process.alive?(transport)
  end

  test "reports a child exit to pending callers and releases the transport" do
    script = "IFS= read -r request; exit 23"
    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])
    assert {:error, {:stdio_exit, 23}} = Stdio.exchange(transport, "{}", 9, 1_000)
    assert :ok = Stdio.close(transport)
    refute Process.alive?(transport)
  end

  test "closes the transport when its caller exits" do
    test_process = self()

    owner =
      spawn(fn ->
        {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", "cat >/dev/null"])
        send(test_process, {:transport, transport})

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:transport, transport}, 2_000
    monitor = Process.monitor(transport)
    send(owner, :stop)
    assert_receive {:DOWN, ^monitor, :process, ^transport, :normal}, 1_000
  end

  test "close reaps a child that ignores stdin EOF" do
    script = """
    IFS= read -r request
    printf '{"jsonrpc":"2.0","id":9,"result":{"pid":%s}}\\n' "$$"
    exec sleep 15
    """

    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])
    assert {:ok, %{"pid" => pid}, []} = Stdio.exchange(transport, "{}", 9, 1_000)
    assert :ok = Stdio.close(transport)
    assert {_, 1} = System.cmd("kill", ["-0", Integer.to_string(pid)], stderr_to_stdout: true)
  end

  test "a cancelled operation never reaches a suspended stdio transport's child" do
    assert {:ok, transport} = Stdio.start(System.find_executable("cat"), [])

    client = %Client{
      endpoint: {:stdio, transport},
      timeout: 1_000,
      client_info: %{},
      protocol_version: "2025-11-25"
    }

    :ok = :sys.suspend(transport)

    try do
      operation = Client.start_tool_call(client, "must_not_execute", %{})
      assert dispatch_queued?(transport, 100)
      assert :ok = Client.cancel(operation)
      assert {:error, :cancelled} = Client.await(operation)
    after
      :ok = :sys.resume(transport)
    end

    assert :sys.get_state(transport).pending == %{}
    assert :ok = Stdio.close(transport)
  end

  defp dispatch_queued?(_transport, 0), do: false

  defp dispatch_queued?(transport, attempts) do
    case Process.info(transport, :message_queue_len) do
      {:message_queue_len, length} when length > 0 ->
        true

      _ ->
        Process.sleep(5)
        dispatch_queued?(transport, attempts - 1)
    end
  end
end
