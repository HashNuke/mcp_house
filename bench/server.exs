# Run in a dedicated VM: MIX_ENV=test mix run bench/server.exs
defmodule McpHouse.ServerBenchmark do
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "echo",
        description: "Echo",
        input_schema: %{"type" => "object", "properties" => %{"text" => %{"type" => "string"}}},
        handler: fn %{"text" => text}, _ -> {:ok, text} end
      }
    ]

  alias McpHouse.Server.SessionStore.Memory
  @modern "2026-07-28"
  @legacy "2025-11-25"
  @samples 10_000
  @warmup 1_000

  def run do
    {:ok, ref} = Memory.start_link([])
    {:ok, id} = Memory.open(ref, "bench", "caller", @legacy, 600_000, 600_000)
    session = [store: {Memory, ref}, namespace: "bench", principal: fn _ -> "caller" end]

    base = [
      name: "bench",
      version: "1",
      protocol_versions: [@modern, @legacy]
    ]

    lanes = [
      {"modern", @modern, nil, [], 1, :info},
      {"handshake (sessionless)", @legacy, nil, [], 1, :info},
      {"handshake (memory)", @legacy, id, [sessions: session], 1, :info},
      {"modern (deadline)", @modern, nil, [handler_timeout: 5_000], 1, :info},
      {"modern (debug filtered)", @modern, nil, [log: :debug], 1, :info},
      {"modern (debug emitted)", @modern, nil, [log: :debug], 1, :debug},
      {"handshake (memory concurrent)", @legacy, id, [sessions: session], 8, :info}
    ]

    {sha, 0} = System.cmd("git", ["rev-parse", "--short", "HEAD"])

    IO.puts(
      "commit=#{String.trim(sha)} Elixir=#{System.version()} OTP=#{System.otp_release()} schedulers=#{System.schedulers_online()} warmup=#{@warmup} samples=#{@samples}"
    )

    IO.puts("lane | concurrency | p50 us | p95 us | p99 us | requests/s")

    with_file_logger(fn ->
      Enum.each(lanes, fn {name, rev, sid, opts, concurrency, level} ->
        Logger.configure(level: level)
        config = __MODULE__.init(Keyword.merge(base, opts))
        batch(config, rev, sid, concurrency, @warmup)
        start = System.monotonic_time(:microsecond)
        samples = batch(config, rev, sid, concurrency, @samples)
        elapsed = System.monotonic_time(:microsecond) - start
        sorted = Enum.sort(samples)

        percentiles = percentiles(sorted)

        IO.puts(
          Enum.join(
            [name, concurrency | percentiles ++ [round(@samples * 1_000_000 / elapsed)]],
            " | "
          )
        )
      end)
    end)
  end

  defp percentiles(sorted) do
    for p <- [50, 95, 99], do: Float.round(Enum.at(sorted, div(@samples * p, 100) - 1) / 1_000, 2)
  end

  defp batch(config, revision, sid, concurrency, count) do
    1..concurrency
    |> Task.async_stream(
      fn _ ->
        conn = template(revision, sid)
        for _ <- 1..div(count, concurrency), do: sample(config, conn)
      end,
      max_concurrency: concurrency,
      timeout: :infinity
    )
    |> Enum.flat_map(fn {:ok, samples} -> samples end)
  end

  defp template(rev, id) do
    params = %{"name" => "echo", "arguments" => %{"text" => "bench"}}
    modern? = rev == @modern

    meta = %{
      "io.modelcontextprotocol/protocolVersion" => rev,
      "io.modelcontextprotocol/clientCapabilities" => %{}
    }

    body = %{
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: if(modern?, do: Map.put(params, "_meta", meta), else: params)
    }

    headers = [
      {"content-type", "application/json"},
      {"accept", "application/json, text/event-stream"},
      {"mcp-protocol-version", rev}
    ]

    headers =
      if modern?,
        do: [{"mcp-method", "tools/call"}, {"mcp-name", "echo"} | headers],
        else: headers

    headers = if id, do: [{"mcp-session-id", id} | headers], else: headers
    %{Plug.Test.conn(:post, "/mcp", Jason.encode!(body)) | req_headers: headers}
  end

  defp sample(config, conn) do
    start = System.monotonic_time(:nanosecond)
    response = __MODULE__.call(conn, config)
    latency = System.monotonic_time(:nanosecond) - start
    # Validation and draining the Plug.Test adapter's mailbox are outside the latency sample.
    %{"result" => %{"content" => [%{"text" => "bench"}]}} = Jason.decode!(response.resp_body)
    200 = response.status
    {_, %{ref: ref}} = conn.adapter

    receive do
      {^ref, _} -> :ok
    end

    drain_sent()
    latency
  end

  defp drain_sent do
    receive do
      {:plug_conn, :sent} -> drain_sent()
    after
      0 -> :ok
    end
  end

  # Use a real Logger file handler, isolated to this benchmark VM.
  defp with_file_logger(fun) do
    suffix = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
    path = Path.join(System.tmp_dir!(), "mcp-house-bench-#{suffix}.log")
    File.open!(path, [:write, :exclusive], fn _ -> :ok end)
    :ok = :logger.remove_handler(:default)

    :ok =
      :logger.add_handler(:bench_file, :logger_std_h, %{
        config: %{
          type: :file,
          file: String.to_charlist(path),
          sync_mode_qlen: 0,
          burst_limit_enable: false
        },
        formatter: Logger.default_formatter(format: "$message\n")
      })

    try do
      fun.()
      :ok = :logger_std_h.filesync(:bench_file)

      count =
        path |> File.stream!() |> Enum.count(&String.starts_with?(&1, "MCP server request "))

      unless count == @warmup + @samples,
        do: raise("expected #{@warmup + @samples} debug lines, got #{count}")
    after
      :logger.remove_handler(:bench_file)
      File.rm(path)
    end
  end
end

McpHouse.ServerBenchmark.run()
