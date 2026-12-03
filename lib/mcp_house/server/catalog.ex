defmodule McpHouse.Server.Catalog do
  @moduledoc false

  @lists %{
    "resources/list" => {:resources, :resources},
    "resources/templates/list" => {:resource_templates, :resourceTemplates},
    "prompts/list" => {:prompts, :prompts}
  }

  # Validate host metadata once at mount time, before sending it to typed SDK clients.
  @string %{"type" => "string"}
  @strings %{"type" => "array", "items" => @string}
  @descriptor_schema JSV.build!(%{
                       "type" => "object",
                       "properties" => %{
                         "_meta" => %{"type" => "object"},
                         "name" => @string,
                         "title" => @string,
                         "description" => @string,
                         "mimeType" => @string,
                         "size" => %{"type" => "integer", "minimum" => 0},
                         "icons" => %{
                           "type" => "array",
                           "items" => %{
                             "type" => "object",
                             "required" => ["src"],
                             "properties" => %{
                               "src" => @string,
                               "mimeType" => @string,
                               "sizes" => @strings,
                               "theme" => %{"enum" => ["light", "dark"]}
                             }
                           }
                         },
                         "annotations" => %{
                           "type" => "object",
                           "properties" => %{
                             "audience" => %{
                               "type" => "array",
                               "items" => %{"enum" => ["user", "assistant"]}
                             },
                             "priority" => %{"type" => "number", "minimum" => 0, "maximum" => 1},
                             "lastModified" => @string
                           }
                         },
                         "arguments" => %{
                           "type" => "array",
                           "items" => %{
                             "type" => "object",
                             "required" => ["name"],
                             "properties" => %{
                               "name" => @string,
                               "description" => @string,
                               "title" => @string,
                               "required" => %{"type" => "boolean"}
                             }
                           }
                         }
                       }
                     })
  def new(opts) do
    size = Keyword.get(opts, :page_size, 100)
    unless is_integer(size) and size > 0, do: raise(ArgumentError, "page_size must be positive")

    %{
      resources: entries(opts, :resources, :uri),
      resource_templates: entries(opts, :resource_templates, :uri_template),
      prompts: entries(opts, :prompts, :name),
      resource_visible?: visibility(opts, :resource_visible?),
      prompt_visible?: visibility(opts, :prompt_visible?),
      page_size: size
    }
  end

  def capabilities(opts) do
    for {cap, keys} <- [
          tools: [:tools],
          prompts: [:prompts],
          resources: [:resources, :resource_templates]
        ],
        Enum.any?(keys, &Keyword.has_key?(opts, &1)),
        into: %{},
        do: {cap, %{}}
  end

  defp entries(opts, group, id) do
    entries = Enum.map(Keyword.get(opts, group, []), &prepare(&1, id))

    unless Enum.uniq_by(entries, & &1.id) == entries,
      do: raise(ArgumentError, "duplicate #{group} identifier")

    entries
  end

  defp prepare(%{name: name, handler: handler} = definition, id)
       when is_binary(name) and name != "" and is_function(handler, 2) do
    identifier = Map.get(definition, id)

    unless is_binary(identifier) and identifier != "",
      do: raise(ArgumentError, "invalid identifier")

    if id == :uri and not valid_uri?(identifier), do: raise(ArgumentError, "invalid resource URI")

    descriptor = descriptor(definition, id)

    validate_descriptor!(descriptor)

    pattern = if id == :uri_template, do: template!(identifier)
    %{id: identifier, descriptor: descriptor, handler: handler, pattern: pattern}
  end

  defp prepare(_, _),
    do: raise(ArgumentError, "expected a named definition with a two-argument handler")

  defp validate_descriptor!(descriptor) do
    with {:ok, json} <- Jason.encode(descriptor, maps: :strict),
         {:ok, wire} <- Jason.decode(json),
         {:ok, _} <- JSV.validate(wire, @descriptor_schema) do
      :ok
    else
      _ -> raise ArgumentError, "invalid catalog descriptor"
    end
  end

  defp descriptor(definition, :name) do
    descriptor = Map.take(definition, [:name, :title, :description, :icons, :arguments])

    if Map.has_key?(descriptor, :arguments),
      do: Map.update!(descriptor, :arguments, &normalize_arguments!/1),
      else: descriptor
  end

  defp descriptor(definition, kind) do
    fields = Map.take(definition, [:name, :title, :description, :icons, :annotations])
    fields = if mime = definition[:mime_type], do: Map.put(fields, :mimeType, mime), else: fields

    case kind do
      :uri -> Map.merge(fields, Map.take(definition, [:uri, :size]))
      :uri_template -> Map.put(fields, :uriTemplate, definition.uri_template)
    end
  end

  defp normalize_arguments!(arguments) do
    with {:ok, json} <- Jason.encode(arguments, maps: :strict),
         {:ok, args} when is_list(args) <- Jason.decode(json),
         true <-
           Enum.all?(args, &match?(%{"name" => name} when is_binary(name) and name != "", &1)),
         true <- Enum.uniq_by(args, & &1["name"]) == args do
      args
    else
      _ -> raise ArgumentError, "invalid prompt arguments"
    end
  end

  defp template!(template) do
    parts = Regex.split(~r/(\{[a-zA-Z0-9_]+\})/, template, include_captures: true)

    unless length(parts) > 1 and valid_uri?(Regex.replace(~r/\{[a-zA-Z0-9_]+\}/, template, "x")),
      do: raise(ArgumentError, "invalid resource template")

    regex =
      Enum.map_join(parts, fn part ->
        cond do
          Regex.match?(~r/\A\{[a-zA-Z0-9_]+\}\z/, part) ->
            "[^/?#]+"

          String.contains?(part, ["{", "}"]) ->
            raise ArgumentError, "unsupported URI template expression"

          true ->
            Regex.escape(part)
        end
      end)

    Regex.compile!("\\A" <> regex <> "\\z")
  end

  defp visibility(opts, key) do
    callback = Keyword.get(opts, key)

    unless is_nil(callback) or is_function(callback, 2),
      do: raise(ArgumentError, "#{key} expects two arguments")

    callback
  end

  defp visible?(nil, _, _), do: true
  defp visible?(callback, id, conn), do: callback.(id, conn) === true

  defp valid_uri?(uri) do
    match?({:ok, %URI{scheme: scheme}} when is_binary(scheme), URI.new(uri)) and
      not Regex.match?(~r/%(?![[:xdigit:]]{2})/, uri)
  end

  def dispatch(method, params, conn, catalog, profile) when is_map_key(@lists, method) do
    {group, key} = Map.fetch!(@lists, method)
    visible? = if group == :prompts, do: catalog.prompt_visible?, else: catalog.resource_visible?
    entries = Enum.filter(Map.fetch!(catalog, group), &visible?(visible?, &1.id, conn))

    with {:ok, offset} <- offset(params, length(entries)) do
      {page, rest} = entries |> Enum.drop(offset) |> Enum.split(catalog.page_size)
      result = %{key => Enum.map(page, &wire_descriptor(&1.descriptor, profile))}

      result =
        if rest == [],
          do: result,
          else: Map.put(result, :nextCursor, Integer.to_string(offset + length(page)))

      success(result, profile)
    end
  end

  def dispatch("resources/read", %{"uri" => uri}, conn, catalog, profile) when is_binary(uri) do
    if valid_uri?(uri), do: read(uri, conn, catalog, profile), else: invalid()
  end

  def dispatch("prompts/get", %{"name" => name} = params, conn, catalog, profile)
      when is_binary(name),
      do: render(name, Map.get(params, "arguments", %{}), conn, catalog, profile)

  def dispatch(_, _, _, _, _), do: invalid()

  defp wire_descriptor(descriptor, rev) when rev in ["2024-11-05", "2025-03-26"] do
    descriptor
    |> Map.drop([:title, :icons])
    |> strip_field(:arguments, fn arguments -> Enum.map(arguments, &Map.delete(&1, "title")) end)
    |> strip_field(:annotations, &Map.drop(&1, [:lastModified, "lastModified"]))
  end

  defp wire_descriptor(descriptor, "2025-06-18"), do: Map.delete(descriptor, :icons)
  defp wire_descriptor(descriptor, _), do: descriptor

  defp strip_field(map, key, fun) do
    if Map.has_key?(map, key), do: Map.update!(map, key, fun), else: map
  end

  defp read(uri, conn, catalog, profile) do
    with true <- visible?(catalog.resource_visible?, uri, conn),
         entry when not is_nil(entry) <- find_resource(catalog, uri, conn) do
      resource_result(entry.handler.(uri, conn), entry, uri, profile)
    else
      _ -> missing(uri, profile)
    end
  end

  defp find_resource(catalog, uri, conn) do
    Enum.find(catalog.resources, &(&1.id == uri)) ||
      Enum.find(catalog.resource_templates, fn entry ->
        Regex.match?(entry.pattern, uri) and visible?(catalog.resource_visible?, entry.id, conn)
      end)
  end

  defp resource_result({:ok, {:text, text}}, entry, uri, profile) when is_binary(text) do
    if String.valid?(text), do: content(entry, uri, :text, text, profile), else: internal()
  end

  defp resource_result({:ok, {:blob, bytes}}, entry, uri, profile) when is_binary(bytes),
    do: content(entry, uri, :blob, Base.encode64(bytes), profile)

  defp resource_result({:error, :not_found}, _, uri, profile), do: missing(uri, profile)
  defp resource_result(_, _, _, _), do: internal()

  defp render(name, args, conn, catalog, profile) do
    entry = Enum.find(catalog.prompts, &(&1.id == name))

    cond do
      is_nil(entry) or not visible?(catalog.prompt_visible?, name, conn) ->
        {:error, 400, -32_602, "Unknown prompt: #{name}"}

      not valid_args?(args, Map.get(entry.descriptor, :arguments, [])) ->
        invalid()

      true ->
        prompt_result(entry.descriptor, entry.handler.(args, conn), profile)
    end
  end

  defp prompt_result(descriptor, {:ok, messages}, profile) when is_list(messages) do
    with {:ok, json} <- Jason.encode(messages),
         {:ok, normalized} <- Jason.decode(json),
         true <- Enum.all?(normalized, &valid_message?(&1, profile)) do
      {:ok, descriptor |> Map.take([:description]) |> Map.put(:messages, normalized)}
    else
      _ -> internal()
    end
  end

  defp prompt_result(_, _, _), do: internal()

  defp valid_message?(%{"role" => role, "content" => content}, profile)
       when role in ["user", "assistant"],
       do: valid_metadata?(content) and valid_content?(content, profile)

  defp valid_message?(_, _), do: false

  defp valid_content?(%{"type" => "text", "text" => text}, _), do: is_binary(text)

  defp valid_content?(%{"type" => kind, "mimeType" => mime, "data" => data}, profile)
       when kind in ["image", "audio"] and is_binary(data) and is_binary(mime),
       do: (kind != "audio" or profile != "2024-11-05") and match?({:ok, _}, Base.decode64(data))

  defp valid_content?(%{"type" => "resource", "resource" => %{"uri" => uri} = resource}, _)
       when is_binary(uri),
       do: valid_uri?(uri) and valid_metadata?(resource) and valid_embedded?(resource)

  defp valid_content?(%{"type" => "resource_link", "uri" => uri, "name" => name}, profile)
       when is_binary(uri) and is_binary(name),
       do: profile not in ["2024-11-05", "2025-03-26"] and valid_uri?(uri)

  defp valid_content?(_, _), do: false

  defp valid_metadata?(object), do: match?({:ok, _}, JSV.validate(object, @descriptor_schema))

  defp valid_embedded?(%{"text" => text}), do: is_binary(text)

  defp valid_embedded?(%{"blob" => blob}) when is_binary(blob),
    do: match?({:ok, _}, Base.decode64(blob))

  defp valid_embedded?(_), do: false

  defp offset(%{"cursor" => cursor}, size) when is_binary(cursor) do
    case Integer.parse(cursor) do
      {n, ""} when n >= 0 and n < size -> {:ok, n}
      _ -> invalid()
    end
  end

  defp offset(%{"cursor" => _}, _), do: invalid()
  defp offset(_, _), do: {:ok, 0}

  defp valid_args?(args, definitions) when is_map(args) do
    Enum.all?(args, fn {_k, v} -> is_binary(v) end) and
      Enum.all?(definitions, fn arg ->
        !Map.get(arg, "required", false) or Map.has_key?(args, arg["name"])
      end)
  end

  defp valid_args?(_, _), do: false

  defp content(entry, uri, kind, value, profile) do
    content = entry.descriptor |> Map.take([:mimeType]) |> Map.merge(%{kind => value, uri: uri})
    success(%{contents: [content]}, profile)
  end

  defp success(result, :modern), do: {:ok, Map.merge(result, %{ttlMs: 0, cacheScope: "private"})}
  defp success(result, _), do: {:ok, result}
  defp missing(uri, :modern), do: {:error, 400, -32_602, "Unknown resource: #{uri}", %{uri: uri}}
  defp missing(uri, _), do: {:error, 404, -32_002, "Resource not found: #{uri}"}
  defp invalid, do: {:error, 400, -32_602, "Invalid request parameters"}
  defp internal, do: {:error, 500, -32_603, "Internal error"}
end
