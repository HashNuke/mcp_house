defmodule McpHouse.ClientPythonOutboundPolicyTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)
  @revision "2025-11-25"

  test "strict legacy profile resumes one tool POST, cancels the active ID and retires the session" do
    {port, url} = start_peer([])
    owner = self()

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: @revision,
               network_policy: [allow_loopback_http: true],
               limits: [setup_timeout: 2_000, cleanup_timeout: 2_000, sse_stream_bytes: 4096],
               request_headers: fn %{purpose: purpose} ->
                 {:ok, [{"x-test-profile", Atom.to_string(purpose)}]}
               end,
               cleanup_headers: fn _context ->
                 {:ok, [{"x-test-profile", "cleanup"}]}
               end,
               admit: fn
                 %{rpc_method: "tools/call", purpose: :operation} -> :ok
                 %{purpose: :resume, http_method: "GET"} -> :ok
                 %{http_method: "POST"} -> :ok
               end
             )

    assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
    assert Enum.any?(tools, &(&1["name"] == "poll_echo"))

    assert {:ok, %{"content" => [%{"text" => "resumed"}]}} =
             Client.call_tool(client, "poll_echo", %{},
               timeout: 2_000,
               submission_errors: true,
               on_progress: fn %{"progress" => step} -> send(owner, {:progress, step}) end
             )

    assert_received {:progress, 1}
    assert_received {:progress, 2}

    operation =
      Client.start_tool_call(client, "slow", %{},
        submission_errors: true,
        on_progress: fn progress -> send(owner, {:slow, progress["message"]}) end
      )

    assert_receive {:slow, "started"}, 2_000
    assert :ok = Client.cancel(operation)
    assert {:error, {:outcome_unknown, :cancelled}} = Client.await(operation)
    assert :ok = Client.close(client)

    records = read_wire(port, 8, false, [])

    assert Enum.map(records, &{&1["http_method"], &1["rpc_method"]}) == [
             {"POST", "initialize"},
             {"POST", "notifications/initialized"},
             {"POST", "tools/list"},
             {"POST", "tools/call"},
             {"GET", nil},
             {"POST", "tools/call"},
             {"POST", "notifications/cancelled"},
             {"DELETE", nil}
           ]

    [initialize, initialized, listing, poll, resume, slow, cancelled, retired] = records
    assert initialize["session"] == ""
    assert session = initialized["session"]
    assert session != ""

    assert Enum.all?([initialized, listing, poll, resume, slow, cancelled, retired], fn request ->
             request["session"] == session and request["version"] == @revision
           end)

    assert poll["tool"] == "poll_echo"
    assert resume["profile"] == "resume" and resume["cursor"] != ""
    assert slow["tool"] == "slow"
    assert cancelled["cancelled_id"] == slow["id"]
    assert cancelled["profile"] == "cleanup"
    assert retired["profile"] == "cleanup"
    refute_receive {^port, {:data, {:eol, _additional_wire}}}, 100
    assert Port.command(port, "\n")
    assert_receive {^port, {:exit_status, 0}}, 5_000
  end

  test "a short legacy connection check lists tools once and closes its session" do
    {port, url} = start_peer(["tools-only"])
    assert {:ok, client} = Client.connect(url, protocol_version: @revision)
    assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
    assert Enum.any?(tools, &(&1["name"] == "echo"))
    assert :ok = Client.close(client)
    assert Port.command(port, "\n")
    wire = collect_until_exit(port, [])

    assert Enum.map(wire, &{&1["http_method"], &1["rpc_method"]}) ==
             [
               {"POST", "initialize"},
               {"POST", "notifications/initialized"},
               {"POST", "tools/list"},
               {"DELETE", nil}
             ]
  end

  test "tools-only fork contract keeps activations independent and never resubmits after a refused resume" do
    {port, url} = start_peer(["tools-only"])
    {:ok, first} = Client.connect(url, protocol_version: @revision)
    {:ok, second} = Client.connect(url, protocol_version: @revision)
    assert first.capabilities == %{"tools" => %{}}
    assert {:ok, %{"tools" => tools}} = Client.list_tools(first)
    assert Enum.any?(tools, &(&1["name"] == "echo"))

    assert {:error, {:unsupported_capability, "subscriptions"}} =
             Client.subscribe(first, %{"toolsListChanged" => true}, fn _ ->
               flunk("unexpected notification")
             end)

    assert {:ok, %{"content" => [%{"text" => "first"}]}} =
             Client.call_tool(first, "echo", %{"text" => "first"})

    assert {:error, {:outcome_unknown, _reason}} =
             Client.call_tool(first, "poll_echo", %{}, submission_errors: true)

    assert :ok = Client.close(first)

    assert {:ok, %{"content" => [%{"text" => "second"}]}} =
             Client.call_tool(second, "echo", %{"text" => "second"})

    assert :ok = Client.close(second)

    records = read_wire(port, 11, true, [])
    assert [resume] = Enum.filter(records, &(&1["http_method"] == "GET"))
    assert resume["cursor"] != ""
    assert [poll] = Enum.filter(records, &(&1["tool"] == "poll_echo"))
    assert poll["session"] == resume["session"]
    assert [a, b] = Enum.filter(records, &(&1["http_method"] == "DELETE"))
    assert a["session"] == poll["session"] and a["session"] != b["session"]
    refute_receive {^port, {:data, {:eol, _additional_wire}}}, 100
    assert Port.command(port, "\n")
    assert_receive {^port, {:exit_status, 0}}, 5_000
  end

  test "retirement kills pending resume credential lookup while a replacement session stays usable" do
    {port, url} = start_peer(["tools-only"])
    owner = self()

    provider = fn
      %{purpose: :resume} ->
        send(owner, {:resolving_resume, self()})

        receive do
          :continue -> {:ok, [{"x-test-profile", "stale"}]}
        end

      _ ->
        {:ok, []}
    end

    {:ok, old} =
      Client.connect(url,
        protocol_version: @revision,
        request_headers: provider,
        cleanup_headers: fn _ -> {:ok, []} end
      )

    {:ok, replacement} = Client.connect(url, protocol_version: @revision)
    op = Client.start_tool_call(old, "poll_echo", %{}, submission_errors: true)
    assert_receive {:resolving_resume, resolver}, 2_000
    monitor = Process.monitor(resolver)
    assert :ok = Client.cancel(op)
    assert {:error, {:outcome_unknown, :cancelled}} = Client.await(op)
    assert_receive {:DOWN, ^monitor, :process, ^resolver, _}, 2_000
    assert :ok = Client.close(old)

    assert {:ok, %{"content" => [%{"text" => "replacement"}]}} =
             Client.call_tool(replacement, "echo", %{"text" => "replacement"})

    assert :ok = Client.close(replacement)
    assert Port.command(port, "\n")
    records = collect_until_exit(port, [])
    refute Enum.any?(records, &(&1["http_method"] == "GET"))
    assert [poll, echo] = Enum.filter(records, &(&1["rpc_method"] == "tools/call"))
    assert [poll["tool"], echo["tool"]] == ["poll_echo", "echo"]
    assert poll["session"] != echo["session"]

    assert Enum.map(Enum.filter(records, &(&1["http_method"] == "DELETE")), & &1["session"]) == [
             poll["session"],
             echo["session"]
           ]
  end

  test "retiring an active recovery closes its socket and a second activation completes a call" do
    {port, url} = start_peer(["hold-resume"])
    {:ok, first} = Client.connect(url, protocol_version: @revision)
    {:ok, second} = Client.connect(url, protocol_version: @revision)
    op = Client.start_tool_call(first, "poll_echo", %{}, submission_errors: true)
    initial = read_wire(port, 6, true, [])
    assert [poll, get] = Enum.drop(initial, 4)
    assert poll["tool"] == "poll_echo"
    assert get["http_method"] == "GET" and get["cursor"] != ""
    assert get["session"] == first.session_id
    assert :ok = Client.cancel(op)
    assert {:error, {:outcome_unknown, :cancelled}} = Client.await(op)
    assert :ok = Client.close(first)

    assert {:ok, %{"content" => [%{"text" => "alive"}]}} =
             Client.call_tool(second, "echo", %{"text" => "alive"})

    assert :ok = Client.close(second)
    assert Port.command(port, "\n")
    remaining = collect_until_exit(port, [])
    assert Enum.any?(remaining, &(&1["disconnected_resume"] == first.session_id))
    assert [call] = Enum.filter(remaining, &(&1["rpc_method"] == "tools/call"))
    assert call["session"] == second.session_id
    refute Enum.any?(remaining, &(&1["http_method"] == "GET"))
  end

  defp collect_until_exit(port, acc) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        %{"wire" => record} = Jason.decode!(line)
        collect_until_exit(port, [record | acc])

      {^port, {:exit_status, 0}} ->
        Enum.reverse(acc)
    after
      5_000 -> flunk("Python peer failed to close")
    end
  end

  defp start_peer(args) do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_outbound_policy.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, ["-B", script | args]}
      ])

    assert %{"url" => url} = peer_message(port)
    {port, url}
  end

  defp read_wire(_port, 0, true, records), do: Enum.reverse(records)

  defp read_wire(port, remaining, cancelled?, records) do
    case peer_message(port) do
      %{"wire" => request} when remaining > 0 ->
        read_wire(port, remaining - 1, cancelled?, [request | records])

      %{"slow_cancelled" => true} ->
        read_wire(port, remaining, true, records)

      unexpected ->
        flunk("Unexpected reference server exchange #{inspect(unexpected)}")
    end
  end

  defp peer_message(port) do
    receive do
      {^port, {:data, {:eol, line}}} -> Jason.decode!(line)
      {^port, {:exit_status, status}} -> flunk("Python MCP peer exited with status #{status}")
    after
      10_000 -> flunk("Timed out waiting for the Python MCP peer")
    end
  end
end
