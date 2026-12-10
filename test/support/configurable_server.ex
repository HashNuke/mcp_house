defmodule McpHouse.Test.ConfigurableServer do
  @moduledoc false
  use McpHouse.Server

  @impl McpHouse.Server
  def tools(opts), do: Keyword.get(opts, :fixture_tools, [])
end
