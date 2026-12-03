defmodule McpHouse.ClientPythonTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client

  @moduletag :python
  @sdk Path.expand("../../vendor/mcp-python-sdk", __DIR__)

  test "defaults to the reference checkout inside the project" do
    assert Path.relative_to(@sdk, Path.expand("../..", __DIR__)) == "vendor/mcp-python-sdk"
  end

  for revision <- ~w(2024-11-05 2025-03-26 2025-06-18) do
    @tag revision: revision
    test "negotiates #{revision} and calls the reference HTTP server", %{revision: revision} do
      {_port, %{"url" => url}} = start_peer("pinned", revision)
      assert {:ok, client} = Client.connect(url, protocol_version: revision)
      assert client.protocol_version == revision
      assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
      assert Enum.any?(tools, &(&1["name"] == "echo"))

      assert {:ok, %{"content" => [%{"text" => "legacy"}]}} =
               Client.call_tool(client, "echo", %{"text" => "legacy"})

      assert :ok = Client.close(client)

      if revision == "2024-11-05" do
        assert {:error, :stream_closed} = Client.list_tools(client)
        assert {:ok, auto} = Client.connect(url, limits: [])
        assert auto.protocol_version == revision
        owner = self()

        assert {:ok, _} =
                 Client.call_tool(auto, "echo", %{"text" => "progress"},
                   on_progress: fn %{"progress" => value} when value == 1 ->
                     send(owner, {:progress_callback, self()})
                   end
                 )

        assert_received {:progress_callback, worker}
        refute worker == owner
        assert :ok = Client.close(auto)
      end
    end
  end

  for mode <- ["json", "sse"], revision <- ["2026-07-28", "2025-11-25"] do
    @tag mode: mode, revision: revision
    test "calls the reference server with #{revision} in #{mode} mode", %{
      mode: mode,
      revision: revision
    } do
      {port, %{"url" => url, "exchange" => exchange}} = start_peer(mode, revision)
      reference_call = List.last(exchange)
      assert reference_call["headers"]["mcp-protocol-version"] == revision
      assert reference_call["request"]["params"]["arguments"] == %{"text" => "reference echo"}
      assert reference_call["response"] =~ "reference echo"

      expected_type = if mode == "json", do: "application/json", else: "text/event-stream"
      assert reference_call["content_type"] == expected_type

      assert {:ok, client} = Client.connect(url)
      assert client.protocol_version == revision
      assert is_binary(client.session_id) == (revision == "2025-11-25")
      assert client.server_info["name"] == "McpHouse reference peer"

      assert {:ok, %{"tools" => tools}} = Client.list_tools(client)
      echo = Enum.find(tools, &(&1["name"] == "echo"))
      assert echo["inputSchema"]["properties"]["text"]["type"] == "string"
      assert echo["inputSchema"]["required"] == ["text"]

      assert {:ok, %{"content" => [%{"type" => "text", "text" => "hello from Elixir"}]}} =
               Client.call_tool(client, "echo", %{"text" => "hello from Elixir"},
                 progress_token: "echo"
               )

      assert %{"echo_content_type" => ^expected_type} = read_peer_message(port)

      assert {:ok, %{"isError" => true}} = Client.call_tool(client, "fail", %{})
      assert_annotated_tool(client, tools, port, expected_type)
      assert_catalog(client)
      assert :ok = Client.close(client)

      if client.session_id do
        assert {:error, :session_expired} = Client.list_tools(client)
      end
    end
  end

  for revision <- ["2026-07-28", "2025-11-25"] do
    @tag revision: revision
    test "delivers progress and cancels an active reference tool with #{revision}", %{
      revision: revision
    } do
      {port, %{"url" => url}} = start_peer("sse", revision)
      assert {:ok, client} = Client.connect(url)
      owner = self()
      progress = &send(owner, {:progress, &1["message"]})

      if revision == "2025-11-25" do
        assert {:ok, %{"content" => [%{"text" => "resumed"}]}} =
                 Client.call_tool(client, "poll_echo", %{}, on_progress: progress)

        assert_received {:progress, "before-close"}
        assert_received {:progress, "after-close"}
      end

      operation = Client.start_tool_call(client, "slow", %{}, on_progress: progress)
      assert_receive {:progress, "started"}, 2_000
      assert {:error, :await_timeout} = Client.await(operation, 0)
      assert :ok = Client.cancel(operation)
      assert %{"slow_cancelled" => true} = read_peer_message(port)
      assert :ok = Client.close(client)
    end
  end

  for revision <- ["2026-07-28", "2025-11-25"] do
    @tag revision: revision
    test "answers Python elicitation with #{revision}", %{revision: revision} do
      {_port, %{"url" => url}} = start_peer("sse", revision)
      assert {:ok, default_client} = Client.connect(url, protocol_version: revision)

      case Client.call_tool(default_client, "ask", %{}) do
        {:error, {:rpc, %{"code" => code}}} -> assert code < 0
        {:ok, %{"isError" => true}} -> :ok
      end

      assert :ok = Client.close(default_client)
      owner = self()

      for {response, expected} <- [
            {%{"action" => "accept", "content" => %{"name" => "Ada"}}, "accepted Ada"},
            {%{"action" => "decline"}, "decline"},
            {%{"action" => "cancel"}, "cancel"}
          ] do
        callback = fn request ->
          send(owner, {:elicitation, request})
          response
        end

        assert {:ok, client} =
                 Client.connect(url, protocol_version: revision, on_elicitation: callback)

        assert {:ok, %{"content" => [%{"text" => ^expected}]}} =
                 Client.call_tool(client, "ask", %{})

        assert_received {:elicitation, %{"message" => "Who should be greeted?"}}
        assert :ok = Client.close(client)
      end
    end
  end

  test "legacy HTTP cancels the tool after replying to its mid-call request" do
    {port, %{"url" => url}} = start_peer("sse", "2025-11-25")

    assert {:ok, client} =
             Client.connect(url,
               protocol_version: "2025-11-25",
               on_elicitation: fn _params ->
                 %{"action" => "accept", "content" => %{"name" => "Ada"}}
               end
             )

    owner = self()

    operation =
      Client.start_tool_call(client, "wait_after_input", %{"trace" => ""},
        on_progress: &send(owner, {:progress, &1["message"]})
      )

    assert_receive {:progress, "continuation started"}, 2_000
    assert :ok = Client.cancel(operation)
    assert {:error, :cancelled} = Client.await(operation)
    assert %{"input_call_cancelled" => "accept"} = read_peer_message(port)
    assert :ok = Client.close(client)
  end

  defp assert_catalog(client) do
    assert {:ok, %{"resources" => [%{"uri" => "test://first"}], "nextCursor" => cursor}} =
             Client.list_resources(client)

    assert {:ok, %{"resources" => [%{"uri" => "test://second"}]}} =
             Client.list_resources(client, cursor: cursor)

    assert {:ok, %{"contents" => [%{"text" => "second resource", "mimeType" => "text/plain"}]}} =
             Client.read_resource(client, "test://second")

    assert {:ok, %{"contents" => [%{"blob" => "AP8=", "mimeType" => "application/octet-stream"}]}} =
             Client.read_resource(client, "test://blob")

    assert {:ok, %{"resourceTemplates" => [%{"uriTemplate" => "test://greeting/{name}"}]}} =
             Client.list_resource_templates(client)

    assert {:ok, %{"prompts" => [%{"name" => "greet"}]}} = Client.list_prompts(client)

    assert {:ok,
            %{"messages" => [%{"role" => "user", "content" => %{"text" => "Please greet Ada."}}]}} =
             Client.get_prompt(client, "greet", %{"name" => "Ada"})

    assert {:ok, %{"completion" => %{"values" => ["Grace"]}}} =
             Client.complete(
               client,
               %{"type" => "ref/prompt", "name" => "greet"},
               %{"name" => "name", "value" => ""},
               context_arguments: %{"excluded" => "Ada"}
             )
  end

  defp assert_annotated_tool(client, tools, port, expected_type) do
    tool = Enum.find(tools, &(&1["name"] == "routed_echo"))
    region = " 東京 "
    arguments = %{"region" => region, "limit" => 12, "enabled" => false}

    expected_headers =
      if client.protocol_version == "2026-07-28" do
        %{
          "mcp-param-region" => "=?base64?" <> Base.encode64(region) <> "?=",
          "mcp-param-limit" => "12",
          "mcp-param-enabled" => "false"
        }
      else
        %{}
      end

    assert {:ok, %{"content" => [%{"type" => "text", "text" => ^region}]}} =
             Client.call_tool(client, tool, arguments, progress_token: "routed")

    assert %{
             "routed_echo" => %{
               "status" => 200,
               "content_type" => ^expected_type,
               "arguments" => ^arguments,
               "headers" => ^expected_headers
             }
           } = read_peer_message(port)

    if client.protocol_version == "2026-07-28" do
      assert {:ok, %{"content" => [%{"type" => "text", "text" => ^region}]}} =
               Client.call_tool(client, "routed_echo", arguments, progress_token: "routed")

      assert %{
               "routed_echo" => %{
                 "status" => 400,
                 "arguments" => ^arguments,
                 "headers" => headers
               }
             } = read_peer_message(port)

      assert headers == %{}

      assert %{
               "routed_echo" => %{
                 "status" => 200,
                 "content_type" => ^expected_type,
                 "arguments" => ^arguments,
                 "headers" => ^expected_headers
               }
             } = read_peer_message(port)
    end
  end

  defp start_peer(mode, revision) do
    python = Path.join(System.get_env("MCP_PYTHON_SDK_PATH", @sdk), ".venv/bin/python")
    script = Path.expand("../support/python_mcp_peer.py", __DIR__)

    port =
      Port.open({:spawn_executable, python}, [
        :binary,
        :exit_status,
        {:line, 16_384},
        {:args, [script, mode, revision]}
      ])

    {port, read_peer_message(port)}
  end

  defp read_peer_message(port) do
    receive do
      {^port, {:data, {:eol, line}}} -> Jason.decode!(line)
      {^port, {:exit_status, status}} -> flunk("Python MCP peer exited with status #{status}")
    after
      10_000 -> flunk("Timed out waiting for the Python MCP peer")
    end
  end
end
