defmodule McpHouse.ClientStreamingTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.Operation

  test "resumes a legacy tool POST on GET without dispatching the tool twice" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          initialize(conn, request)

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "tools/call", "params" => %{"name" => "no_resume"}} ->
          sse(conn, ": no event ID\n\n")

        conn, %{"method" => "tools/call", "id" => id, "params" => %{"_meta" => meta}} ->
          send(owner, {:call, id, meta["progressToken"]})
          progress = progress_event(meta["progressToken"], 1)
          sse(conn, "id: #{id}\nretry: 1\ndata: #{progress}\n\n")

        conn, nil ->
          assert conn.method == "GET"
          assert [event_id] = get_req_header(conn, "last-event-id")
          assert get_req_header(conn, "mcp-protocol-version") == ["2025-11-25"]
          id = String.to_integer(event_id)
          assert get_req_header(conn, "mcp-session-id") == ["test-session"]
          assert get_req_header(conn, "authorization") == ["Bearer second"]

          message =
            Jason.encode!(%{"jsonrpc" => "2.0", "id" => id, "result" => %{"content" => []}})

          sse(conn, "id: second\ndata: #{message}\n\n")
      end)

    Process.put(:progress_token_provider, "first")

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               bearer_token: fn -> Process.get(:progress_token_provider) end
             )

    assert {:ok, %{"content" => []}} =
             Client.call_tool(client, "echo", %{},
               progress_token: "progress",
               on_progress: fn progress ->
                 Process.put(:progress_token_provider, "second")
                 send(owner, {:progress, progress["progress"]})
               end
             )

    assert_received {:call, _id, "progress"}
    assert_received {:progress, 1}
    refute_received {:call, _, _}
    assert {:error, :incomplete_stream} = Client.call_tool(client, "no_resume", %{})
  end

  test "a declined optional GET leaves the same legacy session usable for tool calls" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          initialize(conn, request, %{"tools" => %{"listChanged" => true}})

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, nil ->
          send(
            owner,
            {:listener, get_req_header(conn, "mcp-session-id"),
             get_req_header(conn, "last-event-id")}
          )

          send_resp(conn, 405, "")

        conn, %{"method" => "tools/call", "id" => id} ->
          send(owner, {:call, get_req_header(conn, "mcp-session-id")})

          conn
          |> put_resp_content_type("application/json")
          |> send_resp(200, Jason.encode!(%{jsonrpc: "2.0", id: id, result: %{content: []}}))
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:ok, listener} =
             Client.subscribe(client, %{"toolsListChanged" => true}, fn _ ->
               flunk("unexpected notification")
             end)

    assert {:error, {:http, 405}} = Client.await(listener)
    assert_received {:listener, ["test-session"], []}
    assert {:ok, %{"content" => []}} = Client.call_tool(client, "echo", %{})
    assert_received {:call, ["test-session"]}
    refute_received {:listener, _, _}
    refute_received {:call, _}
  end

  test "cancels the specific legacy RPC and makes the worker terminal" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          initialize(conn, request)

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "tools/call", "id" => id, "params" => %{"name" => "fast"}} ->
          body = Jason.encode!(%{"jsonrpc" => "2.0", "id" => id, "result" => %{"done" => true}})
          conn |> put_resp_content_type("application/json") |> send_resp(200, body)

        conn, %{"method" => "tools/call", "id" => id} ->
          send(owner, {:running, id})
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          {:ok, conn} = chunk(conn, ": waiting\n\n")

          receive do
            :stop -> conn
          after
            2_000 -> conn
          end

        conn, %{"method" => "notifications/cancelled", "params" => %{"requestId" => id}} ->
          send(owner, {:cancelled, id})
          send_resp(conn, 202, "")
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    completed = Client.start_tool_call(client, "fast", %{})
    assert {:ok, %{"done" => true}} = Client.await(completed)
    assert :ok = Client.cancel(completed)
    refute_received {:cancelled, _}

    operation = Client.start_tool_call(client, "slow", %{})
    assert_receive {:running, id}, 1_000
    assert :ok = Client.cancel(operation)
    assert {:error, :cancelled} = Client.await(operation)
    assert_received {:cancelled, ^id}
  end

  test "cancel preserves a completed operation result that has not been collected" do
    owner = self()

    operation =
      Operation.start(
        fn ->
          send(owner, {:worker, self()})

          receive do
            :finish -> :completed
          end
        end,
        fn ->
          send(owner, :unexpected_cancel)
          :ok
        end
      )

    assert_receive {:worker, worker}
    monitor = Process.monitor(worker)
    send(worker, :finish)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :normal}
    assert :ok = Client.cancel(operation)
    assert :completed = Client.await(operation)
    refute_received :unexpected_cancel
  end

  defp endpoint(handler) do
    plug = fn
      %{method: "GET"} = conn, _opts ->
        handler.(conn, nil)

      conn, _opts ->
        {:ok, body, conn} = read_body(conn)
        handler.(conn, Jason.decode!(body))
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp initialize(conn, request, caps \\ %{}) do
    result = %{"protocolVersion" => "2025-11-25", "capabilities" => caps}
    message = Jason.encode!(%{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})

    conn
    |> put_resp_header("mcp-session-id", "test-session")
    |> put_resp_content_type("application/json")
    |> send_resp(200, message)
  end

  defp progress_event(token, value) do
    Jason.encode!(%{
      "jsonrpc" => "2.0",
      "method" => "notifications/progress",
      "params" => %{"progressToken" => token, "progress" => value}
    })
  end

  defp sse(conn, body) do
    conn |> put_resp_content_type("text/event-stream") |> send_resp(200, body)
  end
end
