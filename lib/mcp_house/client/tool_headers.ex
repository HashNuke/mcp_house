defmodule McpHouse.Client.ToolHeaders do
  @moduledoc false

  @max_safe_integer 9_007_199_254_740_991
  @token ~r/\A[!#$%&'*+\-.^_`|~0-9A-Za-z]+\z/
  @single_schema ~w(items contains unevaluatedItems additionalProperties propertyNames
                    unevaluatedProperties not if then else contentSchema)
  @schema_array ~w(allOf anyOf oneOf prefixItems)
  @schema_map ~w(patternProperties dependentSchemas $defs definitions)

  def annotations(schema), do: collect([{[], schema}], %{})

  def for_arguments(schema, json) do
    case annotations(schema) do
      {:ok, annotations} -> render_json(annotations, json)
      {:error, _reason} -> {:error, :invalid_tool_headers}
    end
  end

  defp render_json(annotations, _json) when map_size(annotations) == 0, do: {:ok, []}

  defp render_json(annotations, json) do
    with {:ok, arguments} <- Jason.decode(json), do: render(annotations, arguments)
  end

  defp render(annotations, arguments) do
    Enum.reduce_while(annotations, {:ok, []}, fn {header, path}, {:ok, headers} ->
      case arguments |> argument_at(path) |> scalar() do
        nil -> {:cont, {:ok, headers}}
        {:error, _reason} = error -> {:halt, error}
        string -> {:cont, {:ok, [{"mcp-param-" <> header, encode_value(string)} | headers]}}
      end
    end)
  end

  def encode_value(value) do
    if Regex.match?(~r/\A[\x20-\x7e]*\z/, value) and value == String.trim(value) and
         not Regex.match?(~r/\A=\?base64\?.*\?=\z/, value) do
      value
    else
      "=?base64?" <> Base.encode64(value) <> "?="
    end
  end

  defp collect([], annotations), do: {:ok, annotations}

  defp collect([{path, schema} | pending], annotations) when is_map(schema) do
    with {:ok, annotations} <- maybe_annotate(path, schema, annotations) do
      pending = Enum.reduce(schema, pending, &add_children(&1, &2, path))
      collect(pending, annotations)
    end
  end

  defp collect([_ | pending], annotations), do: collect(pending, annotations)

  defp maybe_annotate(path, %{"x-mcp-header" => _token}, _annotations) when path in [[], nil],
    do: {:error, "annotation is outside a chain of properties"}

  defp maybe_annotate(_path, %{"x-mcp-header" => token}, _annotations) when not is_binary(token),
    do: {:error, "header name is not a string"}

  defp maybe_annotate(path, %{"x-mcp-header" => token, "type" => type}, annotations)
       when type in ["string", "integer", "boolean"] do
    key = String.downcase(token)

    cond do
      not Regex.match?(@token, token) -> {:error, "header name is not an HTTP field-name token"}
      Map.has_key?(annotations, key) -> {:error, "header name is duplicated"}
      true -> {:ok, Map.put(annotations, key, Enum.reverse(path))}
    end
  end

  defp maybe_annotate(_path, %{"x-mcp-header" => _token}, _annotations),
    do: {:error, "annotated property must have a string, integer, or boolean type"}

  defp maybe_annotate(_path, _schema, annotations), do: {:ok, annotations}

  defp add_children({"properties", children}, pending, path) when is_map(children) do
    Enum.reduce(children, pending, fn {name, child}, rest ->
      [{property_path(path, name), child} | rest]
    end)
  end

  defp add_children({key, child}, pending, _path) when key in @single_schema,
    do: [{nil, child} | pending]

  defp add_children({key, children}, pending, _path)
       when key in @schema_array and is_list(children),
       do: Enum.reduce(children, pending, &[{nil, &1} | &2])

  defp add_children({key, children}, pending, _path)
       when key in @schema_map and is_map(children),
       do: Enum.reduce(children, pending, fn {_name, child}, rest -> [{nil, child} | rest] end)

  defp add_children(_entry, pending, _path), do: pending

  defp property_path(nil, _name), do: nil
  defp property_path(path, name), do: [name | path]

  defp argument_at(value, []), do: value

  defp argument_at(arguments, [key | rest]) when is_map(arguments),
    do: argument_at(Map.get(arguments, key), rest)

  defp argument_at(_value, _path), do: nil

  defp scalar(value) when is_binary(value), do: value
  defp scalar(value) when is_boolean(value), do: to_string(value)

  defp scalar(value) when is_integer(value) and abs(value) <= @max_safe_integer,
    do: Integer.to_string(value)

  defp scalar(value) when is_integer(value), do: {:error, :header_integer_out_of_range}

  defp scalar(value) when is_float(value) do
    if value == trunc(value), do: scalar(trunc(value)), else: {:error, :non_integral_header_value}
  end

  defp scalar(_value), do: nil
end
