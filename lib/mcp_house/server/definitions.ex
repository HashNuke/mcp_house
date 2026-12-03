defmodule McpHouse.Server.Definitions do
  @moduledoc """
  Optional shorthand for the definition maps accepted by `McpHouse.Server.init/1`.
  Import these macros in a router or the module that builds its mount options.
  The mount validates definitions and calls their handlers identically in either form.
  """

  @doc """
  Builds a resource definition with the supplied URI.

      iex> import McpHouse.Server.Definitions
      iex> read = fn _, _ -> {:ok, {:text, "Hello"}} end
      iex> resource("memo://hello", name: "hello", handler: read).uri
      "memo://hello"
  """
  defmacro resource(uri, options),
    do: quote(do: Map.put(Map.new(unquote(options)), :uri, unquote(uri)))

  @doc """
  Builds a resource-template definition. Handlers receive the requested URI.

      iex> import McpHouse.Server.Definitions
      iex> read = fn uri, _ -> {:ok, {:text, uri}} end
      iex> resource_template("memo://items/{id}", name: "item", handler: read).uri_template
      "memo://items/{id}"
  """
  defmacro resource_template(template, options),
    do: quote(do: Map.put(Map.new(unquote(options)), :uri_template, unquote(template)))

  @doc """
  Builds a prompt definition with the supplied name.

      iex> import McpHouse.Server.Definitions
      iex> render = fn _, _ -> {:ok, []} end
      iex> prompt("intro", handler: render).name
      "intro"
  """
  defmacro prompt(name, options),
    do: quote(do: Map.put(Map.new(unquote(options)), :name, unquote(name)))
end
