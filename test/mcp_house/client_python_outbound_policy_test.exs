defmodule McpHouse.ClientPythonOutboundPolicyTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)
  @revision "2025-11-25"

  test "the pinned Python client completes auth before lookup and connect on POST, GET and DELETE" do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_credential_order.py", __DIR__)
    {output, status} = System.cmd(python, ["-B", script], stderr_to_stdout: true)
    assert status == 0, output
    assert output =~ "6 passed"
  end

  test "strict legacy profile resumes one tool POST, cancels the active ID and retires the session" do
    {port, url} = start_peer([])
    owner = self()

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: @revision,
               network_policy: [allow_loopback_http: true],
               limits: [setup_timeout: 2_000, cleanup_timeout: 2_000, sse_stream_bytes: 4096],
               request_headers_phase: :before_dns,
               prepare_request: fn context ->
                 send(owner, {:preflight, context.purpose, context.http_method})
                 :ok
               end,
               request_headers: fn %{purpose: purpose} ->
                 {:ok, [{"x-test-profile", Atom.to_string(purpose)}]}
               end,
               cleanup_headers: fn _context ->
                 {:ok, [{"x-test-profile", "cleanup"}]}
               end,
               admit: fn
                 %{rpc_method: "tools/call", purpose: :operation} ->
                   :ok

                 %{purpose: :resume, http_method: "GET"} ->
                   send(owner, :resume_admitted)
                   :ok

                 %{http_method: "POST"} ->
                   :ok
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

    assert_received {:preflight, :cleanup, "POST"}
    assert_received {:preflight, :cleanup, "DELETE"}
    assert_received :resume_admitted
    assert Enum.all?([listing, poll, slow], &(&1["profile"] == "operation"))
    assert poll["tool"] == "poll_echo"
    assert resume["profile"] == "resume" and resume["cursor"] != ""
    assert slow["tool"] == "slow"
    assert cancelled["cancelled_id"] == slow["id"]
    assert cancelled["profile"] == "cleanup"
    assert retired["profile"] == "cleanup"
    refute_receive {^port, {:data, {:eol, _additional_wire}}}, 100
    assert Port.command(port, "\n")
    assert {[], responses} = collect_until_exit(port, [])
    assert length(responses) == length(records)
    assert Enum.all?(responses, &(&1 in 200..299))
  end

  test "a revoked admission prevents a tool POST to the legacy SDK" do
    {port, url} = start_peer(["tools-only"])
    owner = self()

    admit = fn
      %{rpc_method: "tools/call", session_id: id} ->
        send(owner, {:denied, id})
        {:error, :revoked}

      _ ->
        :ok
    end

    {:ok, client} =
      Client.connect(url,
        protocol_version: @revision,
        admit: admit,
        cleanup_headers: fn _ -> {:ok, []} end
      )

    assert {:error, {:not_submitted, {:admission_denied, :revoked}}} =
             Client.call_tool(client, "echo", %{"text" => "withheld"}, submission_errors: true)

    assert_received {:denied, id}
    assert id == client.session_id
    assert :ok = Client.close(client)
    assert Port.command(port, "\n")
    {records, statuses} = collect_until_exit(port, [])
    refute Enum.any?(records, &(&1["rpc_method"] == "tools/call"))
    assert length(records) == length(statuses) and Enum.all?(statuses, &(&1 in 200..299))
  end

  test "a short legacy connection check lists tools once and closes its session" do
    {port, url} = start_peer(["tools-only"])
    assert {:ok, client} = Client.connect(url, protocol_version: @revision)
    assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
    assert Enum.any?(tools, &(&1["name"] == "echo"))
    assert :ok = Client.close(client)
    assert Port.command(port, "\n")
    {wire, responses} = collect_until_exit(port, [])
    assert Enum.all?(responses, &(&1 in 200..299))

    assert Enum.map(wire, &{&1["http_method"], &1["rpc_method"]}) ==
             [
               {"POST", "initialize"},
               {"POST", "notifications/initialized"},
               {"POST", "tools/list"},
               {"DELETE", nil}
             ]
  end

  test "a tools-only peer can decline the GET while the session continues" do
    {port, url} = start_peer(["tools-only"])
    {:ok, client} = Client.connect(url, protocol_version: @revision)
    owner = self()
    {:ok, stream} = Client.open_session_stream(client, on_ready: fn -> send(owner, :ready) end)
    assert {:error, {:http, 405}} = Client.await(stream)
    refute_received :ready
    assert {:ok, _} = Client.list_tools(client)
    assert :ok = Client.close(client)
    assert Port.command(port, "\n")
    {records, statuses} = collect_until_exit(port, [])

    assert [get] =
             Enum.filter(Enum.zip(records, statuses), fn {r, _} -> r["http_method"] == "GET" end)

    assert {%{"session" => id, "accept" => "text/event-stream"}, 405} = get
    assert id == client.session_id
  end

  test "independent owners can listen on tools-only sessions" do
    {port, url} = start_peer(["session-stream"])
    parent = self()

    clients =
      for _ <- 1..2 do
        {:ok, client} =
          Client.connect(url,
            protocol_version: @revision,
            headers: [{"mcp-example", "one\ttwo"}],
            cleanup_headers: fn _ -> {:ok, []} end,
            limits: [dns_timeout: 500, connect_timeout: 1_000, stream_handshake_timeout: 2_000]
          )

        assert client.capabilities == %{"tools" => %{}}
        client
      end

    [{first, _first_stream}, {second, second_stream}] =
      for client <- clients do
        owner =
          spawn(fn ->
            {:ok, stream} =
              Client.open_session_stream(client,
                on_ready: fn -> send(parent, {:ready, client.session_id}) end
              )

            send(parent, {:listening, self(), stream})

            receive do
              :stop -> Client.cancel(stream)
            end
          end)

        id = client.session_id
        assert_receive {:ready, ^id}, 3_000
        assert_receive {:listening, ^owner, stream}
        {owner, stream}
      end

    [first_client, second_client] = clients
    records = read_wire(port, 6, true, [])
    gets = Enum.filter(records, &(&1["http_method"] == "GET"))
    assert Enum.map(gets, & &1["session"]) == Enum.map(clients, & &1.session_id)
    assert Enum.all?(gets, &(&1["version"] == @revision and &1["accept"] == "text/event-stream"))
    Process.exit(first, :kill)
    assert peer_message(port) == %{"stream_closed" => first_client.session_id}
    assert {:error, :await_timeout} = Client.await(second_stream, 0)
    assert {:ok, _} = Client.list_tools(List.last(clients))
    assert [%{"rpc_method" => "tools/list"}] = read_wire(port, 1, true, [])
    send(second, :stop)
    assert peer_message(port) == %{"stream_closed" => second_client.session_id}
    for client <- clients, do: assert(:ok == Client.close(client))
    assert Port.command(port, "\n")
    {retirements, statuses} = collect_until_exit(port, [])
    assert Enum.map(retirements, & &1["http_method"]) == ["DELETE", "DELETE"]
    assert Enum.all?(statuses, &(&1 in 200..299))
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

    assert Enum.map(Enum.filter(records, &(&1["tool"] == "echo")), & &1["session"]) == [
             first.session_id,
             second.session_id
           ]

    refute_receive {^port, {:data, {:eol, _additional_wire}}}, 100
    assert Port.command(port, "\n")
    assert {[], responses} = collect_until_exit(port, [])
    assert length(responses) == length(records)

    assert Enum.zip(records, responses)
           |> Enum.filter(fn {_request, status} -> status not in 200..299 end) == [{resume, 405}]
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
    {records, responses} = collect_until_exit(port, [])
    assert Enum.all?(responses, &(&1 in 200..299))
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
    before_replacement = through_disconnect(port, first.session_id, [])

    assert {:ok, %{"content" => [%{"text" => "alive"}]}} =
             Client.call_tool(second, "echo", %{"text" => "alive"})

    assert :ok = Client.close(second)
    assert Port.command(port, "\n")
    {tail, responses} = collect_until_exit(port, [])
    remaining = before_replacement ++ tail
    assert Enum.all?(responses, &(&1 in 200..299))
    assert [call] = Enum.filter(remaining, &(&1["rpc_method"] == "tools/call"))
    assert call["session"] == second.session_id
    refute Enum.any?(remaining, &(&1["http_method"] == "GET"))
  end

  defp through_disconnect(port, session, acc) do
    case peer_message(port) do
      %{"wire" => %{"disconnected_resume" => ^session}} -> Enum.reverse(acc)
      %{"wire" => wire} -> through_disconnect(port, session, [wire | acc])
    end
  end

  defp collect_until_exit(port, acc) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        case Jason.decode!(line) do
          %{"wire" => record} ->
            collect_until_exit(port, [record | acc])

          %{"responses" => responses} ->
            assert_receive {^port, {:exit_status, 0}}, 5_000
            {Enum.reverse(acc), responses}
        end

      {^port, {:exit_status, status}} ->
        flunk("Peer exited without reporting HTTP response statuses (#{status})")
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
