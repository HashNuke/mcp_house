defmodule McpHouseTest do
  use ExUnit.Case
  doctest McpHouse

  test "greets the world" do
    assert McpHouse.hello() == :world
  end
end
