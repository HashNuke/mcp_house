defmodule McpHouse.Test.ModuleMount do
  use Plug.Builder
  plug(McpHouse.Test.ModuleEcho)
end
