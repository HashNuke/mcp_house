defmodule McpHouse.ClientOutboundPolicyTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.Operation

  test "admits each request immediately before writing and reports a denied tool as not submitted" do
    owner = self()

    url =
      endpoint(fn conn, request ->
        method = request["method"]
        send(owner, {:received, method})

        case method do
          "initialize" ->
            conn
            |> put_resp_header("mcp-session-id", "session")
            |> reply(request, %{
              "protocolVersion" => "2025-11-25",
              "capabilities" => %{"tools" => %{}}
            })

          "notifications/initialized" ->
            assert get_req_header(conn, "mcp-session-id") == ["session"]
            send_resp(conn, 202, "")

          "tools/list" ->
            assert get_req_header(conn, "mcp-session-id") == ["session"]
            assert get_req_header(conn, "mcp-protocol-version") == ["2025-11-25"]
            reply(conn, request, %{"tools" => []})
        end
      end)

    admit = fn %{rpc_method: method} = context ->
      send(owner, {:admitting, context})
      if method == "tools/call", do: {:error, :revoked}, else: :ok
    end

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25", admit: admit)
    assert {:ok, %{"tools" => []}} = Client.list_tools(client)

    assert {:error, {:not_submitted, {:admission_denied, :revoked}}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    assert_received {:received, "initialize"}
    assert_received {:received, "notifications/initialized"}
    assert_received {:received, "tools/list"}

    assert_received {:admitting,
                     %{rpc_method: "tools/call", http_method: "POST", session_id: "session"}}

    refute_received {:received, "tools/call"}
  end

  test "distinguishes a correlated error from an ambiguous failure after the tool POST" do
    url =
      endpoint(fn conn, request ->
        case request do
          %{"method" => "server/discover"} ->
            reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})

          %{"method" => "tools/call", "params" => %{"name" => "rejected"}} ->
            json(conn, 400, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_602, "message" => "invalid arguments"}
            })

          %{"method" => "tools/call", "params" => %{"name" => "malformed"}} ->
            json(conn, 400, %{"jsonrpc" => "2.0", "id" => request["id"], "error" => %{}})

          %{"method" => "tools/call", "params" => %{"name" => "mixed"}} ->
            json(conn, 200, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_602, "message" => "invalid arguments"},
              "result" => %{}
            })

          %{"method" => "tools/call", "params" => %{"name" => "result_and_method"}} ->
            json(conn, 200, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "method" => "ping",
              "result" => %{}
            })

          %{"method" => "tools/call"} ->
            send_resp(conn, 502, "")
        end
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:error, {:remote_error, {:rpc, %{"code" => -32_602}}}} =
             Client.call_tool(client, "rejected", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, {:http, 502}}} =
             Client.call_tool(client, "ambiguous", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, :invalid_response}} =
             Client.call_tool(client, "malformed", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, :invalid_response}} =
             Client.call_tool(client, "mixed", %{}, submission_errors: true)

    assert {:error, {:outcome_unknown, :invalid_response}} =
             Client.call_tool(client, "result_and_method", %{}, submission_errors: true)

    assert {:error, {:rpc, %{}}} = Client.call_tool(client, "malformed", %{})
    assert {:error, {:http, 502}} = Client.call_tool(client, "ambiguous", %{})
  end

  test "a correlated legacy rejection keeps its error even when the code is a modern header mismatch" do
    rpc_error = %{"code" => -32_020, "message" => "legacy error"}

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          reply(conn, request, %{"protocolVersion" => "2025-11-25"})

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "tools/call", "id" => id} ->
          json(conn, 400, %{"jsonrpc" => "2.0", "id" => id, "error" => rpc_error})
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:error, {:remote_error, {:rpc, ^rpc_error}}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)
  end

  test "an admission callback exit fails closed before submission" do
    url =
      endpoint(fn conn, request ->
        assert request["method"] == "server/discover"
        reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})
      end)

    admit = fn
      %{rpc_method: "tools/call"} -> exit(:noproc)
      _ -> :ok
    end

    assert {:ok, client} = Client.connect(url, admit: admit)

    assert {:error, {:not_submitted, :admission_failed}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)
  end

  test "opt-in cancellation reports a request stopped before the write as not submitted" do
    owner = self()

    url =
      endpoint(fn conn, request ->
        send(owner, {:wire, request["method"]})
        reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})
      end)

    admit = fn
      %{rpc_method: "tools/call"} ->
        send(owner, :before_write)
        Process.sleep(:infinity)

      _context ->
        :ok
    end

    assert {:ok, client} = Client.connect(url, admit: admit)
    operation = Client.start_tool_call(client, "mutating", %{}, submission_errors: true)
    assert_receive :before_write, 1_000
    assert :ok = Client.cancel(operation)
    assert {:error, {:not_submitted, :cancelled}} = Client.await(operation)
    assert_received {:wire, "server/discover"}
    refute_receive {:wire, _method}
  end

  test "an active legacy tool can complete while its cancellation notification is in flight" do
    assert {:ok, %{"content" => []}} = race_cancel(%{result: %{content: []}}, true)
  end

  for strict <- [true, false] do
    @tag strict: strict
    test "a solicited peer cancellation during local cancel, submission_errors=#{strict}", %{
      strict: strict
    } do
      expected =
        if strict, do: {:error, {:outcome_unknown, :cancelled}}, else: {:error, :cancelled}

      assert race_cancel(%{error: %{code: -32_800, message: "Request cancelled"}}, strict) ==
               expected
    end
  end

  test "an unrelated correlated RPC error survives a racing cancellation" do
    assert {:error, {:remote_error, {:rpc, %{"code" => -32_603}}}} =
             race_cancel(%{error: %{code: -32_603, message: "Failure"}}, true)
  end

  defp race_cancel(response, strict) do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          reply(conn, request, %{"protocolVersion" => "2025-11-25"})

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "tools/call", "id" => id, "params" => params} ->
          send(owner, {:tool, id, self()})
          token = params["_meta"]["progressToken"]
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

          progress = %{
            jsonrpc: "2.0",
            method: "notifications/progress",
            params: %{progressToken: token, progress: 1}
          }

          {:ok, conn} = chunk(conn, event(progress))

          receive do
            :complete ->
              {:ok, conn} = chunk(conn, event(Map.merge(%{jsonrpc: "2.0", id: id}, response)))
              conn
          after
            2_000 -> conn
          end

        conn, %{"method" => "notifications/cancelled", "params" => %{"requestId" => id}} ->
          send(owner, {:cancel_notification, id, self()})

          receive do
            :ack -> send_resp(conn, 202, "")
          after
            2_000 -> send_resp(conn, 500, "")
          end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    operation =
      Client.start_tool_call(client, "mutating", %{},
        submission_errors: strict,
        on_progress: fn _params -> send(owner, {:operation_worker, self()}) end
      )

    assert_receive {:tool, id, tool_plug}, 1_000
    assert_receive {:operation_worker, worker}, 1_000
    monitor = Process.monitor(worker)
    cancellation = Task.async(fn -> Client.cancel(operation) end)
    assert_receive {:cancel_notification, ^id, cancel_plug}, 1_000
    send(tool_plug, :complete)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :normal}, 1_000
    send(cancel_plug, :ack)
    assert :ok = Task.await(cancellation)
    result = Client.await(operation)
    refute_receive {:tool, _id, _pid}
    result
  end

  test "cancelling during a write checks the request ID before dispatch acknowledgement" do
    owner = self()
    attempted = :atomics.new(1, [])

    operation =
      Operation.start(
        fn _dispatch ->
          :atomics.put(attempted, 1, 123)
          send(owner, :before_dispatch_ack)
          Process.sleep(:infinity)
        end,
        fn id ->
          send(owner, {:cancelled_id, id || :atomics.get(attempted, 1)})
          :ok
        end
      )

    assert_receive :before_dispatch_ack
    assert :ok = Operation.cancel(operation)
    assert_received {:cancelled_id, 123}
    assert {:error, :cancelled} = Operation.await(operation)
  end

  @tag timeout: 10_000
  test "cancels the possibly active tool ID when the peer has only received the start of its POST" do
    {url, peer} = partial_peer(:cancel)
    operation = large_call(url)
    assert_receive {:partial_post, id}, 3_000

    assert :ok = Client.cancel(operation)
    assert {:error, {:outcome_unknown, :cancelled}} = Client.await(operation)
    send(peer.pid, :retire_socket)
    assert {:cancelled_wire, ^id} = Task.await(peer)
  end

  @tag timeout: 10_000
  test "an abrupt connection reset during a partial write leaves the outcome unknown" do
    {url, peer} = partial_peer(:disconnect)
    operation = large_call(url)
    assert_receive {:partial_post, _id}, 3_000

    assert {:error, {:outcome_unknown, {:transport, %Mint.TransportError{}}}} =
             Client.await(operation)

    send(peer.pid, :operation_done)
    assert :single_tool_post = Task.await(peer)
  end

  defp large_call(url) do
    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [request_bytes: 20 * 1024 * 1024]
             )

    arguments = %{"large" => String.duplicate("x", 16 * 1024 * 1024)}
    Client.start_tool_call(client, "mutating", arguments, submission_errors: true)
  end

  defp partial_peer(mode) do
    owner = self()

    peer =
      Task.async(fn ->
        {:ok, listener} =
          :gen_tcp.listen(0, [
            :binary,
            active: false,
            ip: {127, 0, 0, 1},
            recbuf: 4_096,
            packet: :http_bin
          ])

        {:ok, {{127, 0, 0, 1}, port}} = :inet.sockname(listener)
        send(owner, {:listening, port})

        {socket, %{"method" => "initialize", "id" => id}} = raw_request(listener)
        body = Jason.encode!(%{jsonrpc: "2.0", id: id, result: %{protocolVersion: "2025-11-25"}})
        raw_response(socket, "200 OK", body)

        {socket, %{"method" => "notifications/initialized"}} = raw_request(listener)
        raw_response(socket, "202 Accepted", "")

        {socket, length} = raw_headers(listener)
        assert length > 16 * 1024 * 1024
        assert {:ok, prefix} = :gen_tcp.recv(socket, 1_024, 1_000)
        [_, id] = Regex.run(~r/"id":(\d+)/, prefix)
        send(owner, {:partial_post, String.to_integer(id)})
        partial_response(mode, listener, socket)
      end)

    assert_receive {:listening, port}
    {"http://127.0.0.1:#{port}/mcp", peer}
  end

  defp partial_response(:cancel, listener, tool_socket) do
    {socket, %{"method" => "notifications/cancelled", "params" => params}} = raw_request(listener)
    raw_response(socket, "202 Accepted", "")
    # Keep the original connection open until cancellation has stopped the call.
    # An immediate peer close races cancellation with a separate transport error.
    assert_receive :retire_socket, 3_000
    :gen_tcp.close(tool_socket)
    {:cancelled_wire, params["requestId"]}
  end

  defp partial_response(:disconnect, listener, socket) do
    :ok = :inet.setopts(socket, linger: {true, 0})
    :gen_tcp.close(socket)
    assert_receive :operation_done, 5_000
    assert {:error, :timeout} = accept_request(listener, 300)
    :single_tool_post
  end

  defp raw_request(listener) do
    {socket, length} = raw_headers(listener)
    assert {:ok, body} = :gen_tcp.recv(socket, length, 2_000)
    {socket, Jason.decode!(body)}
  end

  defp raw_headers(listener) do
    assert {:ok, socket, {:http_request, :POST, {:abs_path, "/mcp"}, {1, 1}}} =
             accept_request(listener, 5_000)

    length = read_content_length(socket, nil)
    :ok = :inet.setopts(socket, packet: :raw)
    {socket, length}
  end

  # Loopback listeners can also receive HTTP discovery probes for the root path.
  defp accept_request(listener, timeout) do
    with {:ok, socket} <- :gen_tcp.accept(listener, timeout) do
      case :gen_tcp.recv(socket, 0, 2_000) do
        {:ok, {:http_request, :GET, {:abs_path, "/"}, _version}} ->
          raw_response(socket, "404 Not Found", "")
          accept_request(listener, timeout)

        {:ok, request} ->
          {:ok, socket, request}

        error ->
          flunk("could not read request line: #{inspect(error)}")
      end
    end
  end

  defp read_content_length(socket, length) do
    case :gen_tcp.recv(socket, 0, 2_000) do
      {:ok, {:http_header, _, :"Content-Length", _, value}} ->
        read_content_length(socket, String.to_integer(value))

      {:ok, {:http_header, _, _, _, _}} ->
        read_content_length(socket, length)

      {:ok, :http_eoh} ->
        length
    end
  end

  defp raw_response(socket, status, body) do
    :ok =
      :gen_tcp.send(socket, [
        "HTTP/1.1 ",
        status,
        "\r\nconnection: close\r\ncontent-type: application/json\r\n",
        "content-length: ",
        Integer.to_string(byte_size(body)),
        "\r\n\r\n",
        body
      ])

    :gen_tcp.close(socket)
  end

  test "only sends the original tool POST if recovery lacks a cursor or loses permission" do
    for mode <- [:no_cursor, :credentials_denied, :admission_denied] do
      assert_no_replay(mode)
    end
  end

  defp assert_no_replay(mode) do
    owner = self()
    ref = make_ref()

    url =
      endpoint(fn
        conn, %{"method" => "initialize"} = request ->
          reply(conn, request, %{"protocolVersion" => "2025-11-25"})

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "tools/call"} ->
          send(owner, {ref, :tool_post})
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)

          payload =
            if mode == :no_cursor, do: ": disconnected\n\n", else: "id: cursor\nretry: 0\n\n"

          {:ok, conn} = chunk(conn, payload)
          conn

        conn, nil ->
          send(owner, {ref, :unexpected_get})
          send_resp(conn, 404, "")
      end)

    credentials = fn
      %{purpose: :resume} when mode == :credentials_denied -> {:error, :revoked}
      _context -> {:ok, []}
    end

    admit = fn
      %{purpose: :resume} when mode == :admission_denied -> {:error, :revoked}
      _context -> :ok
    end

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               request_headers: credentials,
               admit: admit
             )

    expected =
      case mode do
        :no_cursor -> :incomplete_stream
        :credentials_denied -> {:credentials_denied, :revoked}
        :admission_denied -> {:admission_denied, :revoked}
      end

    assert {:error, {:outcome_unknown, ^expected}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    assert_received {^ref, :tool_post}
    refute_receive {^ref, _unexpected}
  end

  test "a pinned legacy session expiry never causes another handshake or tool request" do
    owner = self()

    url =
      endpoint(fn conn, request ->
        send(owner, {:wire, request["method"]})

        case request["method"] do
          "initialize" ->
            assert get_req_header(conn, "mcp-session-id") == []

            conn
            |> put_resp_header("mcp-session-id", "expired-session")
            |> reply(request, %{"protocolVersion" => "2025-11-25"})

          "notifications/initialized" ->
            send_resp(conn, 202, "")

          "tools/call" ->
            assert get_req_header(conn, "mcp-session-id") == ["expired-session"]

            json(conn, 404, %{
              "jsonrpc" => "2.0",
              "id" => request["id"],
              "error" => %{"code" => -32_000, "message" => "Session expired"}
            })
        end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:error, {:outcome_unknown, :session_expired}} =
             Client.call_tool(client, "mutating", %{}, submission_errors: true)

    methods =
      for _ <- 1..3 do
        assert_receive {:wire, method}
        method
      end

    assert methods == ["initialize", "notifications/initialized", "tools/call"]
    refute_receive {:wire, _}

    assert {:ok, _client} = Client.connect(url, protocol_version: "2025-11-25")
    assert_received {:wire, "initialize"}
    assert_received {:wire, "notifications/initialized"}
    refute_received {:wire, "tools/call"}
  end

  defp endpoint(handler) do
    plug = fn
      %{request_path: path} = conn, _opts when path != "/mcp" ->
        send_resp(conn, 404, "")

      %{method: "GET"} = conn, _opts ->
        handler.(conn, nil)

      conn, _opts ->
        {:ok, body, conn} = read_body(conn)
        handler.(conn, Jason.decode!(body))
    end

    listen(plug)
  end

  defp listen(plug) do
    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp reply(conn, request, result),
    do: json(conn, 200, %{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})

  defp json(conn, status, message) do
    conn |> put_resp_content_type("application/json") |> send_resp(status, Jason.encode!(message))
  end

  defp event(message), do: "data: #{Jason.encode!(message)}\n\n"
end
