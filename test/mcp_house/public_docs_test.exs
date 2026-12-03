defmodule McpHouse.PublicDocsTest do
  use ExUnit.Case, async: true

  doctest McpHouse.Client
  doctest McpHouse.Client.NetworkPolicy
  doctest McpHouse.Client.OAuth
  doctest McpHouse.Server
  doctest McpHouse.Server.Authorization
  doctest McpHouse.Server.Definitions
end
