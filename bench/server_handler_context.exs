# Run: MIX_ENV=test mix run bench/server_handler_context.exs
#
# Probes which caller context a tool handler sees with and without
# :handler_timeout. The host pipeline sets Logger metadata (as Plug.RequestId
# does) and a process-dictionary entry (as OpenTelemetry does) before the
# MCP Plug runs.
defmodule McpHouse.ServerHandlerContextProbe do
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "context",
        description: "Report caller context",
        input_schema: %{"type" => "object"},
        handler: fn _args, conn ->
          {:ok,
           %{
             "same" => self() == conn.assigns.plug_pid,
             "request_id" => inspect(Logger.metadata()[:request_id]),
             "otel" => inspect(Process.get(:otel_ctx))
           }}
        end
      }
    ]

  require Logger

  @modern "2026-07-28"

  def run do
    IO.puts("mount | same process as Plug | Logger request_id | pdict otel_ctx")

    for {name, extra} <- [
          {"default (:infinity)", []},
          {"handler_timeout: 5000",
           [
             handler_timeout: 5_000,
             handler_context: [{fn -> Process.get(:otel_ctx) end, &Process.put(:otel_ctx, &1)}]
           ]}
        ] do
      %{"same" => same, "request_id" => request_id, "otel" => otel} = call(extra)
      IO.puts("#{name} | #{same} | #{request_id} | #{otel}")
    end
  end

  defp call(extra) do
    config = __MODULE__.init([name: "probe", version: "1"] ++ extra)
    Logger.metadata(request_id: "req-123")
    Process.put(:otel_ctx, %{trace_id: "abc"})

    body =
      Jason.encode!(%{
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: %{
          name: "context",
          arguments: %{},
          _meta: %{
            "io.modelcontextprotocol/protocolVersion" => @modern,
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }
        }
      })

    conn =
      Plug.Test.conn(:post, "/mcp", body)
      |> Plug.Conn.assign(:plug_pid, self())
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Plug.Conn.put_req_header("accept", "application/json")
      |> Plug.Conn.put_req_header("mcp-protocol-version", @modern)
      |> Plug.Conn.put_req_header("mcp-method", "tools/call")
      |> Plug.Conn.put_req_header("mcp-name", "context")
      |> __MODULE__.call(config)

    Jason.decode!(conn.resp_body)["result"]["structuredContent"]
  end
end

McpHouse.ServerHandlerContextProbe.run()
