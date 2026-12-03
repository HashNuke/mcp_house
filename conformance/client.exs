alias McpHouse.Client

{:ok, _} = Application.ensure_all_started(:mcp_house)
[url] = System.argv()
version = System.fetch_env!("MCP_CONFORMANCE_PROTOCOL_VERSION")
scenario = System.fetch_env!("MCP_CONFORMANCE_SCENARIO")
drivers = File.read!(Path.join(__DIR__, "client-scenarios.txt")) |> String.split()

unless scenario in drivers do
  IO.puts(:stderr, "No fixture for scenario #{scenario}")
  System.halt(2)
end

{:ok, %{protocol_version: ^version} = client} = Client.connect(url, protocol_version: version)

unless scenario == "initialize" do
  {:ok, %{"tools" => tools}} = Client.list_tools(client)
  definitions = Map.new(tools, &{&1["name"], &1})
  context = System.get_env("MCP_CONFORMANCE_CONTEXT", "{}") |> Jason.decode!()

  calls =
    case {scenario, context} do
      {"tools_call", _} ->
        [%{"name" => "add_numbers", "arguments" => %{"a" => 2, "b" => 3}}]

      {"json-schema-2020-12-preservation", _} ->
        schema = Map.fetch!(definitions, "json_schema_2020_12_tool")["inputSchema"]
        [%{"name" => "json_schema_echo", "arguments" => %{"schema" => schema}}]

      {"http-custom-headers", %{"toolCalls" => requested}} ->
        requested
    end

  for call <- calls do
    definition = Map.fetch!(definitions, call["name"])
    {:ok, result} = Client.call_tool(client, definition, call["arguments"] || %{})

    if scenario == "tools_call" do
      %{"content" => [%{"type" => "text", "text" => "The sum of 2 and 3 is 5"}]} = result
    end
  end
end
