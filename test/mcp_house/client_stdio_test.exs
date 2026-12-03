defmodule McpHouse.ClientStdioTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client
  alias McpHouse.Client.Operation
  alias McpHouse.Client.Stdio

  @tag :tmp_dir
  test "compiles cleanly for a consumer without erlexec", %{tmp_dir: tmp_dir} do
    # Compile in a fresh VM with only the required JSON dependency on its code path.
    args = [
      "-pa",
      Path.dirname(to_string(:code.which(Jason))),
      "--warnings-as-errors",
      "-o",
      tmp_dir,
      Path.expand("../../lib/mcp_house/client/stdio.ex", __DIR__)
    ]

    {output, status} =
      System.cmd("elixirc", args, stderr_to_stdout: true, env: [{"ERL_LIBS", nil}])

    assert status == 0, output
    refute output =~ ":exec.", output
  end

  test "stdio enforces the configured response line limit during negotiation" do
    peer = Path.expand("../../bench/support/stdio_large_line_peer.py", __DIR__)
    options = [protocol_version: "2025-11-25", limits: [response_bytes: 500_000]]
    assert {:ok, client} = Client.connect_stdio("python3", [peer, "400000"], options)
    assert :ok = Client.close(client)

    assert {:error, {:size_limit, :response_bytes}} =
             Client.connect_stdio("python3", [peer, "600000"], options)
  end

  test "a partial oversized line fails every pending caller" do
    script = "read a; read b; printf 123456789; sleep 2"
    {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script], 8)

    calls =
      Enum.map([10, 11], fn id ->
        Task.async(fn -> Stdio.exchange(transport, "{}", id, 1_000) end)
      end)

    for task <- calls, do: assert(Task.await(task) == {:error, {:size_limit, :response_bytes}})
    assert :ok = Stdio.close(transport)
  end

  test "terminal result expiry never calls the cancellation callback" do
    owner = self()

    operation =
      Operation.start(
        fn ->
          Process.sleep(70)
          :ok
        end,
        fn -> send(owner, :cancelled) end,
        :async,
        nil,
        20
      )

    monitor = Process.monitor(operation.server)
    refute_receive {:DOWN, ^monitor, _, _, _}, 35
    assert_receive {:DOWN, ^monitor, _, _, :normal}, 500
    assert {:error, :operation_closed} = Client.await(operation)
    refute_received :cancelled
  end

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

  test "a March peer can batch stdio replies" do
    script = """
    IFS= read -r request
    printf '%s\\n' '[{"jsonrpc":"2.0","id":9,"result":{"ok":true}}]'
    IFS= read -r done
    """

    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])
    assert :ok = Stdio.handle_peer_requests(transport, fn _ -> {:ok, "{}"} end, "2025-03-26")
    assert {:ok, %{"ok" => true}, []} = Stdio.exchange(transport, "{}", 9, 500)
    assert :ok = Stdio.close(transport)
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
      assert queued_messages?(transport, 1, 100)
      assert :ok = Client.cancel(operation)
      assert {:error, :cancelled} = Client.await(operation)
    after
      :ok = :sys.resume(transport)
    end

    assert :sys.get_state(transport).pending == %{}
    assert :ok = Stdio.close(transport)
  end

  test "a cancelled server request stops its outstanding callback" do
    owner = self()

    script = """
    IFS= read -r call
    printf '%s\\n' '{"jsonrpc":"2.0","id":"peer-input","method":"elicitation/create","params":{}}'
    IFS= read -r signal
    printf '%s\\n' '{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"peer-input"}}'
    printf '%s\\n' '{"jsonrpc":"2.0","id":9,"result":{"ok":true}}'
    IFS= read -r done
    """

    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])

    assert :ok =
             Stdio.handle_peer_requests(transport, fn _message ->
               send(owner, {:input_callback, self()})

               receive do
                 :answer -> {:ok, "{}"}
               end
             end)

    operation = Task.async(fn -> Stdio.exchange(transport, "{}", 9, 2_000) end)
    assert_receive {:input_callback, callback}, 1_000
    monitor = Process.monitor(callback)
    assert :ok = Stdio.exchange(transport, "{}", :notification, 1_000)
    assert_receive {:DOWN, ^monitor, :process, ^callback, :killed}, 1_000
    assert {:ok, %{"ok" => true}, []} = Task.await(operation)
    assert :ok = Stdio.close(transport)
  end

  test "stdio remains usable when cancel wins as the next leg tries to dispatch" do
    owner = self()

    script = """
    IFS= read -r first
    printf '%s\\n' '{"jsonrpc":"2.0","id":9,"result":{}}'
    IFS= read -r cancellation
    IFS= read -r next
    printf '%s\\n' '{"jsonrpc":"2.0","id":11,"result":{"alive":true}}'
    IFS= read -r closed
    """

    assert {:ok, transport} = Stdio.start(System.find_executable("sh"), ["-c", script])

    operation =
      Operation.start(
        fn armed ->
          {:ok, %{}, []} = Stdio.exchange(transport, "{}", 9, 2_000, nil, armed)
          send(owner, {:first_leg, self()})

          receive do
            :next_leg -> Stdio.exchange(transport, "{}", 10, 2_000, nil, armed)
          end
        end,
        fn id ->
          send(owner, {:cancelled_id, id})
          Stdio.exchange(transport, "{}", :notification, 1_000)
        end,
        :serialized
      )

    assert_receive {:first_leg, worker}, 1_000
    :ok = :sys.suspend(operation.server)

    cancel =
      try do
        cancelling = Task.async(fn -> Client.cancel(operation) end)
        assert queued_messages?(operation.server, 1, 100)
        send(worker, :next_leg)
        assert queued_messages?(operation.server, 2, 100)
        cancelling
      after
        :ok = :sys.resume(operation.server)
      end

    assert :ok = Task.await(cancel, 1_000)
    assert_received {:cancelled_id, 9}
    assert {:error, :cancelled} = Client.await(operation)
    assert {:ok, %{"alive" => true}, []} = Stdio.exchange(transport, "{}", 11, 1_000)
    assert :ok = Stdio.close(transport)
  end

  test "stdio transport failure during protocol cancellation completes the operation" do
    owner = self()
    assert {:ok, transport} = Stdio.start(System.find_executable("cat"), [])

    operation =
      Operation.start(
        fn armed ->
          :ok = armed.(9)
          send(owner, :armed)

          receive do
            :finish -> :ok
          end
        end,
        fn _id -> Stdio.exchange(transport, "{}", :notification, 1_000) end,
        :serialized
      )

    assert_receive :armed, 1_000
    :ok = :sys.suspend(transport)
    cancel = Task.async(fn -> Client.cancel(operation) end)
    assert queued_messages?(transport, 1, 100)
    Process.exit(transport, :kill)
    assert {:error, {:cancel_failed, _reason}} = Task.await(cancel)
    assert {:error, :cancelled} = Client.await(operation)
  end

  defp queued_messages?(_process, _minimum, 0), do: false

  defp queued_messages?(process, minimum, attempts) do
    case Process.info(process, :message_queue_len) do
      {:message_queue_len, length} when length >= minimum ->
        true

      _ ->
        Process.sleep(5)
        queued_messages?(process, minimum, attempts - 1)
    end
  end
end
