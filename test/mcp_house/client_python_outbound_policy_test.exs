defmodule McpHouse.ClientPythonOutboundPolicyTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)
  @revision "2025-11-25"

  test "strict legacy profile resumes one tool POST, cancels the active ID and retires the session" do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_outbound_policy.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, ["-B", script]}
      ])

    assert %{"url" => url} = peer_message(port)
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
