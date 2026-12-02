defmodule McpHouse.Client.ToolHeadersTest do
  use ExUnit.Case, async: true

  alias McpHouse.Client.ToolHeaders

  test "mirrors nested properties and renders primitive values without changing the arguments" do
    schema =
      properties(%{
        "region" => annotated("string", "Region"),
        "config" =>
          properties(%{
            "enabled" => annotated("boolean", "Enabled"),
            "limit" => annotated("integer", "Limit"),
            "optional" => annotated("string", "Optional"),
            "absent" => annotated("string", "Absent"),
            "unrenderable" => annotated("string", "Unrenderable")
          })
      })

    args = %{
      "region" => "west",
      "config" => %{
        "enabled" => false,
        "limit" => 12,
        "optional" => nil,
        "unrenderable" => %{}
      }
    }

    assert {:ok, headers} = ToolHeaders.for_arguments(schema, args)

    assert Map.new(headers) == %{
             "mcp-param-region" => "west",
             "mcp-param-enabled" => "false",
             "mcp-param-limit" => "12"
           }

    assert {:ok, []} = ToolHeaders.for_arguments(schema, %{"config" => "not an object"})
  end

  test "base64 wraps values that HTTP cannot carry verbatim" do
    schema = properties(%{"name" => annotated("string", "Label")})

    for value <- [" 東京 ", "a\r\nb", " trailing ", "=?base64?YWJj?="] do
      expected = "=?base64?" <> Base.encode64(value) <> "?="

      assert {:ok, [{"mcp-param-label", ^expected}]} =
               ToolHeaders.for_arguments(schema, %{"name" => value})
    end

    assert {:ok, [{"mcp-param-label", ""}]} =
             ToolHeaders.for_arguments(schema, %{"name" => ""})
  end

  test "uses decimal for integral floats and enforces the safe integer range" do
    schema = properties(%{"limit" => annotated("integer", "Limit")})
    limit = 9_007_199_254_740_991

    for value <- [limit, -limit, 42.0] do
      expected = Integer.to_string(trunc(value))

      assert {:ok, [{"mcp-param-limit", ^expected}]} =
               ToolHeaders.for_arguments(schema, %{"limit" => value})
    end

    assert {:error, :non_integral_header_value} =
             ToolHeaders.for_arguments(schema, %{"limit" => 2.5})

    for value <- [limit + 1, -limit - 1, (limit + 1) * 1.0] do
      assert {:error, :header_integer_out_of_range} =
               ToolHeaders.for_arguments(schema, %{"limit" => value})
    end
  end

  test "rejects invalid names, types, duplicate headers, and annotations off the properties path" do
    valid = annotated("string", "Region")

    bad_schemas = [
      valid,
      properties(%{"region" => annotated("string", "")}),
      properties(%{"region" => annotated("string", "bad name")}),
      properties(%{"region" => annotated("string", 3)}),
      properties(%{"region" => annotated("number", "Region")}),
      properties(%{"region" => annotated(["string", "null"], "Region")}),
      properties(%{"region" => valid, "other" => annotated("string", "region")}),
      %{"allOf" => [properties(%{"region" => valid})]},
      %{"items" => valid},
      %{"$defs" => %{"region" => valid}}
    ]

    for schema <- bad_schemas do
      assert {:error, :invalid_tool_headers} = ToolHeaders.for_arguments(schema, %{})
    end
  end

  test "ignores instance data and reference strings during traversal" do
    value = annotated("string", "NotAnAnnotation")
    schema = %{"default" => value, "examples" => [value], "$ref" => "#/properties/x"}
    assert {:ok, []} = ToolHeaders.for_arguments(schema, %{})
  end

  defp properties(children), do: %{"type" => "object", "properties" => children}
  defp annotated(type, header), do: %{"type" => type, "x-mcp-header" => header}
end
