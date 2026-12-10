defmodule McpHouse.Test.ModuleMount do
  @moduledoc false
  use Plug.Builder
  plug(McpHouse.Test.ModuleEcho)
end
