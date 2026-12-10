defmodule McpHouse.ServerLoggingTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureLog
  import Plug.Conn
  alias McpHouse.Server.SessionStore.Memory
  alias McpHouse.Test.ConfigurableServer

  defp opts(extra) do
    ConfigurableServer.init(
      Keyword.merge(
        [
          name: "private-name",
          version: "1",
          protocol_versions: ["2025-11-25"],
          fixture_tools: [
            %{
              name: "private-tool",
              description: "tool",
              input_schema: %{"type" => "object"},
              handler: fn _, _ ->
                Process.sleep(100)
                {:ok, "private-result"}
              end
            }
          ]
        ],
        extra
      )
    )
  end

  defp request(options, method \\ "ping", params \\ %{}) do
    Plug.Test.conn(
      :post,
      "/private-path?token=private-query",
      Jason.encode!(%{jsonrpc: "2.0", id: "private-id", method: method, params: params})
    )
    |> put_req_header("authorization", "Bearer private-auth")
    |> put_req_header("content-type", "application/json")
    |> put_req_header("accept", "application/json, text/event-stream")
    |> put_req_header("mcp-protocol-version", "2025-11-25")
    |> ConfigurableServer.call(options)
  end

  test "default mount stays silent at debug and opt-in respects the host level" do
    assert capture_log(fn -> assert request(opts([])).status == 200 end) == ""
    Logger.put_process_level(self(), :info)

    try do
      assert capture_log(fn -> assert request(opts(log: :debug)).status == 200 end) == ""
    after
      Logger.delete_process_level(self())
    end
  end

  test "one allowlisted debug summary per completed success, error, timeout and outage" do
    opts = opts(log: :debug, handler_timeout: 20)

    unavailable =
      opts(
        log: :debug,
        sessions: [
          namespace: "private-namespace",
          principal: fn _ -> "private-owner" end,
          store: {Memory, :missing_store}
        ]
      )

    for {outcome, call} <- [
          {:ok, fn -> request(opts) end},
          {:unknown, fn -> request(opts, "private-rpc-method") end},
          {:timeout,
           fn ->
             request(opts, "tools/call", %{
               "name" => "private-tool",
               "arguments" => %{"x" => "private-arg"}
             })
           end},
          {:outage,
           fn ->
             request(unavailable, "initialize", %{
               "protocolVersion" => "2025-11-25",
               "capabilities" => %{},
               "clientInfo" => %{"name" => "private-client", "version" => "1"}
             })
           end}
        ] do
      log =
        capture_log([format: "$level $message\n"], fn ->
          response = call.()

          case outcome do
            :ok ->
              assert response.status == 200

            :unknown ->
              assert Jason.decode!(response.resp_body)["error"]["code"] == -32_601

            :timeout ->
              assert Jason.decode!(response.resp_body)["error"]["data"]["type"] ==
                       "handler_timeout"

            :outage ->
              assert response.status == 503
          end

          send(self(), {:logged_status, response.status})
        end)

      assert_received {:logged_status, status}

      assert Regex.match?(
               ~r/\Adebug MCP server request method=POST status=#{status} duration_us=\d+\n\z/,
               log
             )
    end
  end

  test "diagnostics exclude inherited request metadata and preserve it for the host" do
    :logger.update_process_metadata(%{
      session_id: "private-session",
      principal: "private-principal",
      raw_path: "private-path"
    })

    before = Logger.metadata()

    log =
      capture_log(
        [format: "$metadata$message\n", metadata: [:session_id, :principal, :raw_path]],
        fn ->
          assert request(opts(log: :debug)).status == 200
        end
      )

    assert log =~ "MCP server request method=POST"
    refute log =~ "private"
    assert Logger.metadata() == before
  end

  test "unrecognized verbs are summarized as OTHER" do
    log =
      capture_log([format: "$message\n"], fn ->
        conn = Plug.Test.conn(:get, "/")

        assert %{status: 405} =
                 ConfigurableServer.call(%{conn | method: "PRIVATE-VERB"}, opts(log: :debug))
      end)

    assert log =~ "method=OTHER status=405"
    refute log =~ "PRIVATE"
  end
end
