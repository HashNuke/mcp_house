defmodule McpHouse.ClientSubscriptionsTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client

  test "rejects unavailable subscriptions before making the request" do
    url =
      endpoint(fn conn, %{"method" => "server/discover", "id" => id} ->
        json(conn, id, %{"supportedVersions" => ["2026-07-28"], "capabilities" => %{}})
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:error, {:unsupported_capability, "subscriptions"}} =
             Client.subscribe(client, %{"toolsListChanged" => true}, fn _event -> :ok end)
  end

  test "delivers a modern acknowledgement and events before the stream ends" do
    owner = self()
    requested = %{"toolsListChanged" => true}

    url =
      endpoint(fn
        conn, %{"method" => "server/discover", "id" => id} ->
          json(conn, id, %{
            "supportedVersions" => ["2026-07-28"],
            "capabilities" => %{"tools" => %{"listChanged" => true}}
          })

        conn, %{"method" => "subscriptions/listen", "params" => params, "id" => id} ->
          assert params["notifications"] == requested
          assert get_req_header(conn, "mcp-method") == ["subscriptions/listen"]
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          meta = %{"io.modelcontextprotocol/subscriptionId" => id}

          {:ok, conn} =
            chunk(
              conn,
              event("notifications/subscriptions/acknowledged", %{
                "notifications" => requested,
                "_meta" => meta
              })
            )

          {:ok, conn} = chunk(conn, event("notifications/tools/list_changed", %{"_meta" => meta}))

          {:ok, conn} =
            chunk(
              conn,
              "data: #{Jason.encode!(%{"jsonrpc" => "2.0", "id" => id, "result" => %{}})}\n\n"
            )

          conn
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:ok, subscription} =
             Client.subscribe(client, requested, &send(owner, {:event, &1}))

    assert {:ok, %{}} = Client.await(subscription)
    assert_received {:event, first}
    assert first["method"] == "notifications/subscriptions/acknowledged"
    assert_received {:event, second}
    assert second["method"] == "notifications/tools/list_changed"
  end

  test "modern subscriptions keep a timeout before acknowledgement" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "server/discover", "id" => id} ->
          json(conn, id, %{
            "supportedVersions" => ["2026-07-28"],
            "capabilities" => %{"tools" => %{"listChanged" => true}}
          })

        conn, %{"method" => "subscriptions/listen"} ->
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          {:ok, conn} = chunk(conn, ": ping\n\n")
          send(owner, :headers_sent)

          receive do
            :stop -> conn
          after
            1_500 -> conn
          end
      end)

    assert {:ok, client} = Client.connect(url)

    assert {:ok, subscription} =
             Client.subscribe(
               %{client | timeout: 500},
               %{"toolsListChanged" => true},
               fn _event -> :ok end
             )

    assert_receive :headers_sent, 1_000
    assert {:error, :timeout} = Client.await(subscription)
  end

  test "legacy setup cleans up once if the owner dies during a later registration" do
    test_process = self()

    url =
      endpoint(fn conn, request ->
        case request do
          %{"method" => "initialize", "id" => id} ->
            put_resp_header(conn, "mcp-session-id", "owned-session")
            |> json(id, %{
              "protocolVersion" => "2025-11-25",
              "capabilities" => %{"resources" => %{"subscribe" => true}}
            })

          %{"method" => "notifications/initialized"} ->
            send_resp(conn, 202, "")

          %{"method" => "resources/subscribe", "id" => id, "params" => %{"uri" => "test://first"}} ->
            json(conn, id, %{})

          %{
            "method" => "resources/subscribe",
            "id" => id,
            "params" => %{"uri" => "test://second"}
          } ->
            send(test_process, {:registering, self()})

            receive do
              :finish_registering -> json(conn, id, %{})
            end

          %{"method" => "resources/unsubscribe", "id" => id, "params" => %{"uri" => uri}} ->
            send(test_process, {:unregistered, uri})
            json(conn, id, %{})
        end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    filter = %{"resourceSubscriptions" => ["test://first", "test://second"]}

    owner =
      spawn(fn ->
        assert {:ok, operation} = Client.subscribe(client, filter, fn _event -> :ok end)
        send(test_process, {:subscription, operation})

        receive do
          :stop -> :ok
        end
      end)

    assert_receive {:subscription, operation}, 5_000
    controller = Process.monitor(operation.server)
    assert_receive {:registering, handler}, 5_000
    assert {:error, :await_timeout} = Client.await(operation, 0)
    owner_monitor = Process.monitor(owner)
    send(owner, :stop)
    assert_receive {:DOWN, ^owner_monitor, :process, ^owner, :normal}, 5_000
    send(handler, :finish_registering)
    assert_receive {:DOWN, ^controller, :process, _, :normal}, 5_000
    assert_received {:unregistered, "test://first"}
    assert_received {:unregistered, "test://second"}
    refute_received {:unregistered, _}
  end

  test "an idle listener reopens without a cursor and stops if admission is revoked" do
    owner = self()
    retired = :atomics.new(1, [])

    url =
      endpoint(fn
        conn, %{"method" => "initialize", "id" => id} ->
          json(conn, id, %{
            "protocolVersion" => "2025-11-25",
            "capabilities" => %{"tools" => %{"listChanged" => true}}
          })

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, nil ->
          send(owner, {:get, get_req_header(conn, "last-event-id")})
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          {:ok, conn} = chunk(conn, "retry: 1\n\n")
          send(owner, {:opened, self()})

          receive do
            :disconnect -> conn
          end
      end)

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               limits: [stream_idle_timeout: 15_000],
               admit: fn context ->
                 if context.http_method == "GET", do: send(owner, {:admit, context})
                 if :atomics.get(retired, 1) == 1, do: {:error, :retired}, else: :ok
               end
             )

    # Only subscription setup needs to expire while the first GET stays open.
    client = %{client | timeout: 2_000}

    assert {:ok, listener} =
             Client.subscribe(client, %{"toolsListChanged" => true}, fn _ -> :ok end,
               on_ready: fn _ -> send(owner, :listener_ready) end
             )

    assert_receive :listener_ready, 5_000
    assert_receive {:admit, %{purpose: :operation, deadline: deadline}}, 5_000
    assert_receive {:get, []}, 5_000
    assert_receive {:opened, handler}, 5_000
    Process.sleep(max(deadline - System.monotonic_time(:millisecond) + 1, 0))
    send(handler, :disconnect)
    assert_receive {:admit, %{purpose: :resume, resuming?: true}}, 5_000
    assert_receive {:get, []}, 5_000
    assert_receive {:opened, next_handler}, 5_000
    :atomics.put(retired, 1, 1)
    send(next_handler, :disconnect)
    assert {:error, {:admission_denied, :retired}} = Client.await(listener)
    refute_receive {:get, _}, 100
  end

  test "legacy cancel reports an unsubscribe failure" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize", "id" => id} ->
          put_resp_header(conn, "mcp-session-id", "failed-cleanup")
          |> json(id, %{
            "protocolVersion" => "2025-11-25",
            "capabilities" => %{"resources" => %{"subscribe" => true}}
          })

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "resources/subscribe", "id" => id} ->
          json(conn, id, %{})

        conn, %{"method" => "resources/unsubscribe"} ->
          send_resp(conn, 500, "")

        conn, nil ->
          conn = conn |> put_resp_content_type("text/event-stream") |> send_chunked(200)
          {:ok, conn} = chunk(conn, ": open\n\n")

          receive do
            :stop -> conn
          after
            500 -> conn
          end
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")
    filter = %{"resourceSubscriptions" => ["test://watched"]}

    assert {:ok, subscription} =
             Client.subscribe(client, filter, fn _event -> :ok end,
               on_ready: fn _filter -> send(owner, :ready) end
             )

    assert_receive :ready, 1_000
    assert {:error, {:operation_cleanup_failed, {:http, 500}}} = Client.cancel(subscription)
    assert {:error, {:operation_cleanup_failed, {:http, 500}}} = Client.await(subscription)
  end

  test "legacy setup rolls back a subscribe whose response cannot be decoded" do
    owner = self()

    url =
      endpoint(fn
        conn, %{"method" => "initialize", "id" => id} ->
          put_resp_header(conn, "mcp-session-id", "uncertain-registration")
          |> json(id, %{
            "protocolVersion" => "2025-11-25",
            "capabilities" => %{"resources" => %{"subscribe" => true}}
          })

        conn, %{"method" => "notifications/initialized"} ->
          send_resp(conn, 202, "")

        conn, %{"method" => "resources/subscribe"} ->
          send_resp(conn, 200, "lost acknowledgement")

        conn, %{"method" => "resources/unsubscribe", "id" => id, "params" => %{"uri" => uri}} ->
          send(owner, {:unregistered, uri})
          json(conn, id, %{})
      end)

    assert {:ok, client} = Client.connect(url, protocol_version: "2025-11-25")

    assert {:ok, operation} =
             Client.subscribe(
               client,
               %{"resourceSubscriptions" => ["test://watched"]},
               fn _event -> :ok end
             )

    assert {:error, {:http, 200}} = Client.await(operation)
    assert_received {:unregistered, "test://watched"}
    refute_received {:unregistered, _}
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

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp json(conn, id, result) do
    message = Jason.encode!(%{"jsonrpc" => "2.0", "id" => id, "result" => result})
    conn |> put_resp_content_type("application/json") |> send_resp(200, message)
  end

  defp event(method, params) do
    "data: #{Jason.encode!(%{"jsonrpc" => "2.0", "method" => method, "params" => params})}\n\n"
  end
end
