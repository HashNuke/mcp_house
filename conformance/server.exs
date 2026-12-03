[profile, ready_file] = System.argv()

versions = if profile == "legacy", do: [protocol_versions: ["2025-11-25"]], else: []

tool = %{
  name: "test_simple_text",
  description: "Return a simple text response",
  input_schema: %{"type" => "object", "properties" => %{}},
  handler: fn _, _ -> {:ok, "This is a simple text response for testing."} end
}

opts = [name: "McpHouse", version: "1", tools: [tool]] ++ versions
{:ok, server} = Bandit.start_link(plug: {McpHouse.Server, opts}, ip: {127, 0, 0, 1}, port: 0)
{:ok, {_, port}} = ThousandIsland.listener_info(server)
File.write!(ready_file <> ".tmp", "http://127.0.0.1:#{port}/mcp")
File.rename!(ready_file <> ".tmp", ready_file)
Process.sleep(:infinity)
