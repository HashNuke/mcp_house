defmodule McpHouse.ClientLimitsTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  test "legacy setup uses a single deadline and gives failed setup a separate cleanup budget" do
    owner = self()

    url =
      listen(fn
        %{method: "DELETE"} = conn, _request ->
          send(owner, {:retired, get_req_header(conn, "mcp-session-id")})
          send_resp(conn, 204, "")

        conn, %{"method" => "initialize"} = request ->
          Process.sleep(250)

          conn
          |> put_resp_header("mcp-session-id", "setup")
          |> json(request, %{"protocolVersion" => "2025-11-25"})

        conn, %{"method" => "notifications/initialized"} ->
          send(owner, :ready_request)
          Process.sleep(350)
          send_resp(conn, 202, "")
      end)

    assert {:error, :timeout} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [setup_timeout: 500, cleanup_timeout: 500]
             )

    assert_received :ready_request
    assert_received {:retired, ["setup"]}
  end

  test "rejects oversized encoded requests before tool submission" do
    owner = self()

    url =
      modern(fn conn, request ->
        send(owner, {:received, request["method"]})
        json(conn, request, %{"content" => []})
      end)

    assert {:ok, client} = Client.connect(url, limits: [request_bytes: 512])
    assert {:ok, %{"content" => []}} = Client.call_tool(client, "mutating", %{})

    assert {:error, {:not_submitted, {:size_limit, :request_bytes}}} =
             Client.call_tool(client, "mutating", %{"text" => String.duplicate("x", 512)},
               submission_errors: true
             )

    assert_received {:received, "tools/call"}
    refute_receive {:received, _method}
  end

  test "enforces an exact JSON response limit and rejects unsupported encodings" do
    url =
      modern(fn conn, request ->
        total = if request["params"]["name"] == "large", do: 257, else: 256
        body = response_with_size(request, total)
        conn = put_resp_content_type(conn, "application/json")

        conn =
          if request["params"]["name"] == "encoded",
            do: put_resp_header(conn, "content-encoding", "gzip"),
            else: conn

        send_resp(conn, 200, body)
      end)

    assert {:ok, client} = Client.connect(url, limits: [response_bytes: 256])
    assert {:ok, %{"content" => [_]}} = Client.call_tool(client, "exact", %{})
    assert {:error, {:size_limit, :response_bytes}} = Client.call_tool(client, "large", %{})
    assert {:error, :unsupported_content_encoding} = Client.call_tool(client, "encoded", %{})
  end

  test "rejects an oversized unfinished SSE frame" do
    url =
      modern(fn conn, _request ->
        conn = stream(conn, "data: " <> String.duplicate("x", 20))
        chunk!(conn, String.duplicate("x", 20))
      end)

    assert {:ok, client} = Client.connect(url, limits: [sse_frame_bytes: 45])
    assert {:error, {:size_limit, :sse_frame_bytes}} = Client.call_tool(client, "mutating", %{})
  end

  test "bounds the cumulative SSE bytes from a tool POST and its response recovery GET" do
    owner = self()

    for mode <- [:sse, :json] do
      assert_cumulative_limit(owner, mode)
    end
  end

  defp assert_cumulative_limit(owner, mode) do
    url =
      legacy(fn
        %{method: "GET"} = conn, nil ->
          [id] = get_req_header(conn, "last-event-id")
          send(owner, {:resume, id})
          response = response_containing(String.to_integer(id), "x")

          case mode do
            :sse -> stream(conn, "data: #{response}\n\n")
            :json -> conn |> put_resp_content_type("application/json") |> send_resp(200, response)
          end

        conn, %{"method" => "tools/call", "id" => id} ->
          send(owner, :posted)
          stream(conn, "id: #{id}\nretry: 0\n:" <> String.duplicate("x", 90) <> "\n\n")
      end)

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [response_bytes: 256, sse_frame_bytes: 256, sse_stream_bytes: 140]
             )

    assert {:error, {:outcome_unknown, {:size_limit, :sse_stream_bytes}}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    assert_received :posted
    assert_received {:resume, _id}
    refute_receive :posted
  end

  test "an SSE retry delay beyond the deadline ends recovery without a GET" do
    owner = self()

    url =
      legacy(fn
        %{method: "GET"} = conn, nil ->
          send(owner, :unexpected_resume)
          send_resp(conn, 404, "")

        conn, %{"method" => "tools/call"} ->
          stream(conn, "id: cursor\nretry: 10000000000000000\n\n")
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:error, {:outcome_unknown, :timeout}} =
             Client.call_tool(client, "mutating", %{}, timeout: 1_500, submission_errors: true)

    refute_received :unexpected_resume
  end

  test "a resume GET uses the remaining original call deadline" do
    owner = self()

    url =
      legacy(fn
        %{method: "GET"} = conn, nil ->
          [id] = get_req_header(conn, "last-event-id")
          send(owner, {:resume, id})
          Process.sleep(350)
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

          assert {:error, :closed} =
                   chunk(conn, "data: #{response_containing(String.to_integer(id), "x")}\n\n")

          send(owner, :resume_socket_closed)
          conn

        conn, %{"method" => "tools/call", "id" => id} ->
          send(owner, :posted)
          Process.sleep(250)
          stream(conn, "id: #{id}\nretry: 0\n\n")
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:error, {:outcome_unknown, :timeout}} =
             Client.call_tool(client, "mutating", %{}, timeout: 500, submission_errors: true)

    assert_received :posted
    assert_received {:resume, _id}
    refute_receive :posted
    assert_receive :resume_socket_closed, 1_000
  end

  test "the remaining deadline bounds a scoped credential callback before submission" do
    owner = self()

    url =
      modern(fn conn, request ->
        send(owner, :unexpected_tool_post)
        json(conn, request, %{"content" => []})
      end)

    credentials = fn
      %{rpc_method: "tools/call", deadline: deadline} ->
        send(owner, {:credential_worker, self(), deadline})
        Process.sleep(:infinity)

      _context ->
        {:ok, []}
    end

    assert {:ok, client} = Client.connect(url, request_headers: credentials)

    assert {:error, {:not_submitted, :timeout}} =
             Client.call_tool(client, "mutating", %{}, timeout: 250, submission_errors: true)

    assert_received {:credential_worker, pid, deadline}
    assert deadline <= System.monotonic_time(:millisecond)
    monitor = Process.monitor(pid)
    assert_receive {:DOWN, ^monitor, :process, ^pid, _}
    refute_received :unexpected_tool_post
  end

  test "an open listener uses a separate idle budget and releases its socket" do
    owner = self()

    url =
      legacy(fn conn, nil ->
        conn = stream(conn, ": ready\n\n")
        send(owner, :server_stream_open)
        Process.sleep(250)
        conn
      end)

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [setup_timeout: 1_000, stream_idle_timeout: 70]
             )

    assert {:ok, subscription} =
             Client.subscribe(client, %{"toolsListChanged" => true}, fn _event -> :ok end,
               on_ready: fn _filter -> send(owner, :ready) end
             )

    assert_receive :ready, 500
    assert_receive :server_stream_open
    assert {:error, :timeout} = Client.await(subscription, 200)
  end

  test "a stalled session GET times out waiting for headers before the setup deadline" do
    owner = self()

    url =
      legacy(fn conn, nil ->
        send(owner, :waiting_for_headers)
        Process.sleep(400)
        send_resp(conn, 405, "")
      end)

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [stream_handshake_timeout: 100, setup_timeout: 2_000]
             )

    assert {:ok, stream} =
             Client.open_session_stream(client, on_ready: fn -> send(owner, :ready) end)

    assert_receive :waiting_for_headers, 1_000
    assert {:error, :timeout} = Client.await(stream, 300)
    refute_received :ready
  end

  test "response recovery caps the GET header wait without replaying a tool POST" do
    owner = self()

    url =
      legacy(fn
        conn, %{"method" => "tools/call"} ->
          send(owner, :posted)
          stream(conn, "id: cursor\nretry: 0\n\n")

        %{method: "GET"} = conn, nil ->
          send(owner, {:cursor, get_req_header(conn, "last-event-id")})
          Process.sleep(400)
          send_resp(conn, 405, "")
      end)

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [stream_handshake_timeout: 100]
             )

    assert {:error, {:outcome_unknown, :timeout}} =
             Client.call_tool(client, "mutating", %{}, timeout: 2_000, submission_errors: true)

    assert_received :posted
    assert_received {:cursor, ["cursor"]}
    refute_received :posted
  end

  test "interim response headers do not complete the standalone stream handshake" do
    owner = self()

    url =
      legacy(fn conn, nil ->
        conn = inform(conn, 103, [])
        send(owner, {:early_hints, self()})

        receive do
          :open -> stream(conn, ": open\n\n")
        after
          2_000 -> send_resp(conn, 405, "")
        end
      end)

    {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    {:ok, listener} = Client.open_session_stream(client, on_ready: fn -> send(owner, :ready) end)
    assert_receive {:early_hints, peer}, 500
    assert {:error, :await_timeout} = Client.await(listener, 50)
    refute_received :ready
    send(peer, :open)
    assert_receive :ready, 500
    assert :ok = Client.cancel(listener)
  end

  test "malformed stream and retirement options fail before any transport operation" do
    {:ok, client} =
      Client.connect(legacy(fn conn, nil -> send_resp(conn, 405, "") end),
        protocol_version: "2025-11-25"
      )

    for opts <- [nil, [:invalid], %{timeout: 1}] do
      assert {:error, :invalid_stream_options} = Client.open_session_stream(client, opts)
      assert {:error, :invalid_cleanup_options} = Client.close(client, opts)
    end
  end

  test "a successful HTTP status with a JSON body cannot open a standalone SSE stream" do
    url =
      legacy(fn conn, nil ->
        conn |> put_resp_content_type("application/json") |> send_resp(200, "{}")
      end)

    {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    {:ok, stream} = Client.open_session_stream(client)
    assert {:error, :invalid_response} = Client.await(stream)
  end

  test "dial workers leave no exit messages in a trapping host process" do
    Process.flag(:trap_exit, true)
    url = modern(fn conn, request -> json(conn, request, %{"tools" => []}) end)
    {:ok, client} = Client.connect(url, limits: [connect_timeout: 1_000])
    assert {:ok, _} = Client.list_tools(client)
    refute_receive {:EXIT, _, :normal}, 100
  end

  test "a declined standalone GET signals 405 on receipt of headers" do
    owner = self()

    url =
      legacy(fn conn, nil ->
        conn = conn |> put_resp_content_type("application/json") |> send_chunked(405)
        send(owner, :declined)
        Process.sleep(500)
        conn
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:ok, stream} =
             Client.open_session_stream(client, on_ready: fn -> send(owner, :ready) end)

    assert_receive :declined, 1_000
    assert {:error, {:http, 405}} = Client.await(stream, 300)
    refute_received :ready
  end

  test "listing tools uses the caller's remaining budget for the page" do
    url =
      modern(fn conn, request ->
        Process.sleep(350)
        json(conn, request, %{"tools" => []})
      end)

    assert {:ok, client} = Client.connect(url)
    assert {:error, :timeout} = Client.list_tools(client, timeout: 80)
  end

  defp legacy(handler) do
    listen(fn
      conn, %{"method" => "initialize"} = request ->
        json(conn, request, %{
          "protocolVersion" => "2025-11-25",
          "capabilities" => %{"tools" => %{"listChanged" => true}}
        })

      conn, %{"method" => "notifications/initialized"} ->
        send_resp(conn, 202, "")

      conn, request ->
        handler.(conn, request)
    end)
  end

  defp modern(handler) do
    listen(fn
      conn, %{"method" => "server/discover"} = request ->
        json(conn, request, %{"supportedVersions" => ["2026-07-28"]})

      conn, request ->
        handler.(conn, request)
    end)
  end

  defp listen(handler) do
    plug = fn
      %{method: "POST"} = conn, _opts ->
        {:ok, body, conn} = read_body(conn)
        handler.(conn, Jason.decode!(body))

      conn, _opts ->
        handler.(conn, nil)
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp response_with_size(%{"id" => id}, size) do
    overhead = byte_size(response_containing(id, ""))
    response_containing(id, String.duplicate("x", size - overhead))
  end

  defp response_containing(id, text) do
    Jason.encode!(%{jsonrpc: "2.0", id: id, result: %{content: [text]}})
  end

  defp stream(conn, bytes) do
    conn |> put_resp_content_type("text/event-stream") |> send_chunked(200) |> chunk!(bytes)
  end

  defp chunk!(conn, bytes) do
    {:ok, conn} = chunk(conn, bytes)
    conn
  end

  defp json(conn, request, result) do
    body = Jason.encode!(%{jsonrpc: "2.0", id: request["id"], result: result})
    conn |> put_resp_content_type("application/json") |> send_resp(200, body)
  end
end
