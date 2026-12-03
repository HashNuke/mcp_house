defmodule McpHouse.ServerExecutionTest do
  use ExUnit.Case, async: true
  import Plug.Conn
  alias McpHouse.Server
  @modern "2026-07-28"
  @legacy "2025-11-25"

  defp options(handler, opts \\ [], tool_opts \\ %{}) do
    tool =
      Map.merge(
        %{
          name: "wait",
          description: "wait",
          input_schema: %{"type" => "object"},
          handler: handler
        },
        tool_opts
      )

    Server.init(
      Keyword.merge(
        [name: "test", version: "1", tools: [tool], protocol_versions: [@modern, @legacy]],
        opts
      )
    )
  end

  defp call(opts, rev, method \\ "tools/call") do
    params = if method == "tools/call", do: %{"name" => "wait"}, else: %{}

    params =
      if rev == @modern,
        do:
          Map.put(params, "_meta", %{
            "io.modelcontextprotocol/protocolVersion" => rev,
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }),
        else: params

    conn =
      Plug.Test.conn(
        :post,
        "/mcp",
        Jason.encode!(%{jsonrpc: "2.0", id: 42, method: method, params: params})
      )
      |> put_req_header("content-type", "application/json")
      |> put_req_header("accept", "application/json, text/event-stream")
      |> put_req_header("mcp-protocol-version", rev)

    conn =
      if rev == @modern,
        do: conn |> put_req_header("mcp-method", method) |> put_req_header("mcp-name", "wait"),
        else: conn

    Server.call(conn, opts)
  end

  test "a per-tool deadline ends the worker before replying in either profile" do
    owner = self()

    handler = fn _, conn ->
      send(owner, {:worker, self(), Server.remaining_time(conn)})
      Process.sleep(350)
      {:ok, "late"}
    end

    opts = options(handler, [handler_timeout: 1_000], %{handler_timeout: 50})

    for rev <- [@modern, @legacy] do
      conn = call(opts, rev)
      assert conn.status == if(rev == @legacy, do: 200, else: 500)

      assert %{
               "id" => 42,
               "error" => %{"code" => -32_603, "data" => %{"type" => "handler_timeout"}}
             } = Jason.decode!(conn.resp_body)

      assert_received {:worker, pid, remaining}
      assert remaining in 1..50
      refute Process.alive?(pid)
    end
  end

  test "listing callback is bounded and per-tool override may extend the default" do
    owner = self()

    visibility = fn _, conn ->
      if get_req_header(conn, "mcp-method") == ["tools/list"] do
        send(owner, {:listing, self()})
        Process.sleep(250)
      end

      true
    end

    opts =
      options(
        fn _, _ ->
          Process.sleep(100)
          {:ok, "done"}
        end,
        [handler_timeout: 40, tool_visible?: visibility],
        %{handler_timeout: 500}
      )

    assert %{"error" => %{"data" => %{"type" => "handler_timeout"}}} =
             Jason.decode!(call(opts, @modern, "tools/list").resp_body)

    assert_received {:listing, pid}
    refute Process.alive?(pid)

    assert %{"result" => %{"content" => [%{"text" => "done"}]}} =
             Jason.decode!(call(opts, @legacy).resp_body)
  end

  test "request process death stops its handler" do
    owner = self()

    handler = fn _, _ ->
      send(owner, {:working, self()})
      Process.sleep(:infinity)
    end

    opts = options(handler, handler_timeout: 10_000)

    caller = spawn(fn -> call(opts, @legacy) end)
    assert_receive {:working, worker}, 2_500
    refute worker == caller
    monitor = Process.monitor(worker)
    Process.exit(caller, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^worker, :killed}, 2_500
  end

  test "telemetry reports only bounded outcome and native duration" do
    id = make_ref()
    :ok = :telemetry.attach(id, [:mcp_house, :server, :execution], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    opts = options(fn _, _ -> {:error, "private"} end)
    call(opts, @legacy)

    assert_received {:observed, %{duration: duration},
                     %{operation: :call, outcome: :tool_error} = meta}

    assert map_size(meta) == 2 and duration >= 0
  end

  def observe(_, measurements, metadata, owner),
    do: send(owner, {:observed, measurements, metadata})
end
