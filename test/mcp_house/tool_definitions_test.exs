defmodule McpHouse.ToolDefinitionsTest do
  use ExUnit.Case, async: true

  doctest McpHouse.Server.Tools
  alias McpHouse.Server.Tools

  test "typed fields describe the same public schema the server validates" do
    definition =
      Tools.tool("search",
        description: "Search by label",
        params: [
          labels: Tools.array(Tools.string(minLength: 1), required: true),
          page: Tools.integer(minimum: 1),
          active: Tools.boolean(),
          weight: Tools.number()
        ],
        handler: fn args, _conn -> {:ok, args} end
      )

    assert definition.input_schema == %{
             "type" => "object",
             "properties" => %{
               "labels" => %{
                 "type" => "array",
                 "items" => %{"type" => "string", "minLength" => 1}
               },
               "page" => %{"type" => "integer", "minimum" => 1},
               "active" => %{"type" => "boolean"},
               "weight" => %{"type" => "number"}
             },
             "required" => ["labels"]
           }
  end

  test "raw schemas and tool options pass through without losing metadata" do
    schema = %{"type" => "object", "additionalProperties" => false}

    opts = [
      description: "Echo",
      input_schema: schema,
      handler_timeout: 20,
      annotations: %{readOnlyHint: true},
      handler: fn args, _ -> {:ok, args} end
    ]

    assert Tools.tool("echo", opts) == Map.put(Map.new(opts), :name, "echo")
  end

  test "malformed field definitions identify the bad params option" do
    assert_raise ArgumentError, ~r/params/, fn -> Tools.tool("bad", params: [x: :integer]) end

    assert_raise ArgumentError, ~r/params/, fn ->
      Tools.tool("bad", params: [{"x", Tools.string()}])
    end
  end

  test "reports missing and unknown tool options" do
    assert_raise ArgumentError, ~r/description/, fn -> Tools.tool("echo", handler: &Map.get/2) end
    assert_raise ArgumentError, ~r/handler/, fn -> Tools.tool("echo", description: "Echo") end
    assert_raise ArgumentError, ~r/descripton/, fn -> Tools.tool("echo", descripton: "typo") end
  end

  test "rejects ambiguous declarations" do
    assert_raise ArgumentError, fn -> Tools.tool("bad", params: [], input_schema: %{}) end

    assert_raise ArgumentError, fn ->
      Tools.tool("bad", params: [x: Tools.string(), x: Tools.integer()])
    end

    assert_raise ArgumentError, fn -> Tools.string(required: :yes) end
    assert_raise ArgumentError, fn -> Tools.array(Tools.integer(required: true)) end
  end
end
