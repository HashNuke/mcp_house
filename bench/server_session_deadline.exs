# Run: MIX_ENV=test mix run bench/server_session_deadline.exs
#
# Measures how long a handshake-session request takes when the session store
# is slow, compared with the mount's :handler_timeout. A store that stalls
# (for example a remote store during failover) is simulated with a sleep.
defmodule McpHouse.ServerSessionDeadlineProbe do
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "echo",
        description: "Echo",
        input_schema: %{"type" => "object"},
        handler: fn args, _conn -> {:ok, args} end
      }
    ]

  @revision "2025-11-25"
  @handler_timeout 100

  defmodule SlowStore do
    @moduledoc false
    @behaviour McpHouse.Server.SessionStore

    @impl true
    def open(_ref, _namespace, _principal, _revision, _idle, _lifetime), do: {:ok, "sid"}

    @impl true
    def admit(delay, _namespace, _id, _principal, _revision, _action) do
      Process.sleep(delay)
      :ok
    end

    @impl true
    def close(_ref, _namespace, _id, _principal, _revision), do: :ok
  end

  def run do
    IO.puts("handler_timeout=#{@handler_timeout}ms")
    IO.puts("store admit delay ms | request ms | status | outcome")
    # Load code paths before sampling.
    call(0)

    for delay <- [0, 500, 3_000] do
      {us, conn} = :timer.tc(fn -> call(delay) end)
      IO.puts("#{delay} | #{div(us, 1000)} | #{conn.status} | #{outcome(conn)}")
    end
  end

  defp outcome(%{resp_body: ""}), do: "empty body"

  defp outcome(conn) do
    case Jason.decode!(conn.resp_body) do
      %{"result" => _} -> "result"
      %{"error" => %{"message" => message}} -> "error: " <> message
    end
  end

  defp call(delay) do
    config =
      __MODULE__.init(
        name: "probe",
        version: "1",
        protocol_versions: [@revision],
        handler_timeout: @handler_timeout,
        sessions: [
          store_timeout: @handler_timeout,
          store: {SlowStore, delay},
          namespace: "probe",
          principal: fn _ -> "p" end
        ]
      )

    body =
      Jason.encode!(%{
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: %{name: "echo", arguments: %{}}
      })

    Plug.Test.conn(:post, "/mcp", body)
    |> Plug.Conn.put_req_header("content-type", "application/json")
    |> Plug.Conn.put_req_header("accept", "application/json, text/event-stream")
    |> Plug.Conn.put_req_header("mcp-protocol-version", @revision)
    |> Plug.Conn.put_req_header("mcp-session-id", "sid")
    |> __MODULE__.call(config)
  end
end

McpHouse.ServerSessionDeadlineProbe.run()
