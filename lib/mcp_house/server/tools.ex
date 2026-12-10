defmodule McpHouse.Server.Tools do
  @moduledoc """
  Functions for describing a tool's public JSON input. Imported by `use McpHouse.Server`.
  Field options use JSON Schema keyword names. Fields are optional unless marked required.
  JSON Schema defaults are annotations; handlers receive the supplied string-keyed arguments.
  """
  @opaque field :: {boolean(), map()}

  @doc """
  Builds a tool definition. Supply either `:params` or a complete `:input_schema`.
  Omitting both declares an object with no named fields. Extra properties follow JSON
  Schema's default policy. Use a raw schema to close the object or describe nested objects.

      iex> import McpHouse.Server.Tools
      iex> tool("echo", description: "Echo", handler: &Map.get/2, params: [text: string(required: true)]).input_schema
      %{"type" => "object", "properties" => %{"text" => %{"type" => "string"}}, "required" => ["text"]}
  """
  @spec tool(String.t(), keyword()) :: map()
  def tool(name, options) do
    options =
      Keyword.validate!(options, [
        :description,
        :handler,
        :params,
        :input_schema,
        :annotations,
        :handler_timeout
      ])

    if Keyword.has_key?(options, :params) and Keyword.has_key?(options, :input_schema),
      do: raise(ArgumentError, "supply either :params or :input_schema")

    {params, options} = Keyword.pop(options, :params, [])
    schema = Keyword.get_lazy(options, :input_schema, fn -> object_schema(params) end)

    unless is_binary(options[:description]),
      do: raise(ArgumentError, "expected a tool description")

    unless is_function(options[:handler], 2),
      do: raise(ArgumentError, "expected a two-argument handler")

    options |> Map.new() |> Map.merge(%{name: name, input_schema: schema})
  end

  @doc """
  Describes a string field.

      iex> McpHouse.Server.Tools.tool("find", description: "Find", handler: &Map.get/2, params: [q: McpHouse.Server.Tools.string()]).input_schema["properties"]["q"]
      %{"type" => "string"}
  """
  @spec string(keyword()) :: field()
  def string(opts \\ []), do: field("string", opts)

  @doc """
  Describes a JSON integer field.

      iex> import McpHouse.Server.Tools
      iex> tool("find", description: "Find", handler: &Map.get/2, params: [q: integer(minimum: 1)]).input_schema["properties"]["q"]
      %{"minimum" => 1, "type" => "integer"}
  """
  @spec integer(keyword()) :: field()
  def integer(opts \\ []), do: field("integer", opts)

  @doc """
  Describes a JSON number field.

      iex> import McpHouse.Server.Tools
      iex> tool("find", description: "Find", handler: &Map.get/2, params: [q: number(maximum: 1.0)]).input_schema["properties"]["q"]
      %{"maximum" => 1.0, "type" => "number"}
  """
  @spec number(keyword()) :: field()
  def number(opts \\ []), do: field("number", opts)

  @doc """
  Describes a JSON boolean field.

      iex> import McpHouse.Server.Tools
      iex> tool("find", description: "Find", handler: &Map.get/2, params: [q: boolean()]).input_schema["properties"]["q"]
      %{"type" => "boolean"}
  """
  @spec boolean(keyword()) :: field()
  def boolean(opts \\ []), do: field("boolean", opts)

  @doc """
  Describes a JSON array field.

      iex> import McpHouse.Server.Tools
      iex> tool("find", description: "Find", handler: &Map.get/2, params: [q: array(string())]).input_schema["properties"]["q"]
      %{"type" => "array", "items" => %{"type" => "string"}}
  """
  @spec array(field(), keyword()) :: field()
  def array(item, opts \\ [])
  def array({false, item}, opts), do: field("array", Keyword.put(opts, :items, item))
  def array({true, _}, _opts), do: raise(ArgumentError, "required applies to named fields only")

  defp field(type, opts) do
    {required, schema} = Keyword.pop(opts, :required, false)
    unless is_boolean(required), do: raise(ArgumentError, "required must be a boolean")
    {required, schema |> Map.new() |> Map.put(:type, type) |> JSV.Schema.normalize()}
  end

  defp object_schema(params) do
    unless Keyword.keyword?(params), do: raise(ArgumentError, "params must be a keyword list")

    properties =
      Map.new(params, fn
        {name, {required, schema}} when is_boolean(required) and is_map(schema) ->
          {Atom.to_string(name), schema}

        {name, _} ->
          raise ArgumentError, "expected a field helper for params entry #{inspect(name)}"
      end)

    if map_size(properties) != length(params),
      do: raise(ArgumentError, "duplicate parameter name")

    schema = %{"type" => "object", "properties" => properties}
    required = for {name, {true, _}} <- params, do: Atom.to_string(name)
    if required == [], do: schema, else: Map.put(schema, "required", required)
  end
end
