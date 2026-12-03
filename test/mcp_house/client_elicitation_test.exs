defmodule McpHouse.ClientElicitationTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.Elicitation

  test "preserves opaque state and fresh IDs with a bounded modern input loop" do
    test_process = self()

    url =
      endpoint(fn conn, request ->
        case request do
          %{"method" => "server/discover", "params" => params} ->
            capabilities = params["_meta"]["io.modelcontextprotocol/clientCapabilities"]
            assert capabilities["elicitation"] == %{"form" => %{}, "url" => %{}}
            reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})

          %{"method" => "tools/call", "params" => params, "id" => id} ->
            send(test_process, {:wire, id, params})
            next = "#{params["requestState"] || "opaque"}!"

            reply(conn, request, %{
              "resultType" => "input_required",
              "requestState" => next,
              "inputRequests" => %{
                "question" => %{
                  "method" => "elicitation/create",
                  "params" => %{"message" => "Continue?"}
                }
              }
            })
        end
      end)

    Process.put(:elicitation_action, "decline")

    callback = fn %{"message" => "Continue?"} ->
      %{"action" => Process.get(:elicitation_action)}
    end

    assert {:ok, client} = Client.connect(url, on_elicitation: callback, input_max_rounds: 2)

    assert {:error, :input_round_limit} =
             Client.call_tool(client, "interactive", %{"body" => "same"})

    assert_received {:wire, first, %{"arguments" => %{"body" => "same"}}}

    assert_received {:wire, second,
                     %{
                       "arguments" => %{"body" => "same"},
                       "requestState" => "opaque!",
                       "inputResponses" => %{"question" => %{"action" => "decline"}}
                     }}

    assert_received {:wire, third, %{"requestState" => "opaque!!"}}
    assert Enum.uniq([first, second, third]) == [first, second, third]
    refute_received {:wire, _, _}
  end

  test "URL acceptance omits form content and malformed form acceptance fails" do
    callback = fn _ -> %{"action" => "accept", "content" => %{"sensitive" => "form data"}} end
    request = %{"method" => "elicitation/create", "params" => %{"mode" => "url"}}
    result = %{"inputRequests" => %{"question" => request}}

    assert {:ok, %{"inputResponses" => %{"question" => %{"action" => "accept"} = response}},
            false} =
             Elicitation.continuation(result, callback)

    refute Map.has_key?(response, "content")

    form = put_in(result, ["inputRequests", "question", "params", "mode"], "form")
    invalid = fn _ -> %{"action" => "accept", "content" => "not a form"} end
    assert {:error, :invalid_elicitation_response} = Elicitation.continuation(form, invalid)
  end

  test "an unencodable legacy response becomes a correlated JSON-RPC error" do
    request = %{"id" => "input", "method" => "elicitation/create", "params" => %{}}
    callback = fn _ -> %{"action" => "accept", "content" => %{"invalid" => self()}} end

    assert {:ok, body} = Elicitation.encode_legacy_reply(request, callback)
    assert %{"id" => "input", "error" => %{"code" => -32_603}} = Jason.decode!(body)
  end

  defp endpoint(handler) do
    plug = fn conn, _opts ->
      {:ok, body, conn} = read_body(conn)
      handler.(conn, Jason.decode!(body))
    end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp reply(conn, request, result) do
    envelope = %{"jsonrpc" => "2.0", "id" => request["id"], "result" => result}
    conn |> put_resp_content_type("application/json") |> send_resp(200, Jason.encode!(envelope))
  end
end
