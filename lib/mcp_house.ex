defmodule McpHouse do
  @moduledoc """
  Model Context Protocol servers and clients for Elixir.

  Mount a module that uses `McpHouse.Server` in a Plug or Phoenix router to expose Elixir
  functions as MCP tools. Use `McpHouse.Client` to discover and call tools
  on an MCP server over Streamable HTTP or the optional stdio transport.
  """

  @doc """
  Returns the atom `:world`.

  ## Examples

      iex> McpHouse.hello()
      :world

  """
  def hello do
    :world
  end
end
