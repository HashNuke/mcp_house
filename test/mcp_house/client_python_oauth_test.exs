defmodule McpHouse.ClientPythonOAuthTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client
  alias McpHouse.Client.HTTP
  alias McpHouse.Client.OAuth

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)

  test "acquires and refreshes credentials for a protected Python SDK server" do
    %{"issuer" => issuer, "resource" => resource} = start_peer()
    assert {:error, {:http, 401}} = Client.connect(resource)
    assert {:ok, oauth} = OAuth.discover(resource, issuer: issuer)

    assert {:ok, url, transaction} =
             OAuth.begin_authorization(oauth,
               client_id: "test-client",
               redirect_uri: "http://127.0.0.1:4000/callback"
             )

    challenge = url |> URI.parse() |> Map.fetch!(:query) |> URI.decode_query()
    assert challenge["scope"] == "read"

    assert {:ok, 307, headers} =
             HTTP.exchange(URI.parse(url), "GET", [], nil, :headers_only, 1_000)

    assert {"location", callback} = List.keyfind(headers, "location", 0)
    response = callback |> URI.parse() |> Map.fetch!(:query) |> URI.decode_query()
    assert response["code"] != challenge["code_challenge"]

    assert {:ok, %{"access_token" => access, "refresh_token" => refresh}} =
             OAuth.exchange_code(transaction, response)

    tokens = start_supervised!({Agent, fn -> access end})
    provider = fn -> Agent.get(tokens, & &1) end

    for version <- ["2026-07-28", "2025-11-25"] do
      assert {:ok, client} =
               Client.connect(resource, bearer_token: provider, protocol_version: version)

      assert {:ok, %{"content" => [%{"text" => "protected"}]}} =
               Client.call_tool(client, "verify", %{"text" => "protected"})

      operation = Client.start_tool_call(client, "verify", %{"text" => "async protected"})
      assert {:ok, %{"content" => [%{"text" => "async protected"}]}} = Client.await(operation)
      assert :ok = Client.close(client)
    end

    assert {:ok, %{"access_token" => refreshed}} = OAuth.refresh(oauth, "test-client", refresh)
    assert {:error, {:http, 401}} = Client.connect(resource, bearer_token: access)

    Agent.update(tokens, fn _old -> refreshed end)
    assert {:ok, client} = Client.connect(resource, bearer_token: provider)
    assert {:ok, %{"tools" => [%{"name" => "verify"}]}} = Client.list_tools(client)
  end

  defp start_peer do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    fixture = Path.expand("../support/python_mcp_protected.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, [fixture]}
      ])

    receive do
      {^port, {:data, {:eol, line}}} ->
        Jason.decode!(line)

      {^port, {:exit_status, status}} ->
        flunk("Protected Python MCP peer exited with status #{status}")
    after
      10_000 -> flunk("Protected Python MCP peer failed to become ready")
    end
  end
end
