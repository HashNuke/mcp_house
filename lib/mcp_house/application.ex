defmodule McpHouse.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Registry, keys: :unique, name: McpHouse.Client.Pools},
      {DynamicSupervisor, strategy: :one_for_one, name: McpHouse.Client.PoolSupervisor},
      {Task.Supervisor, name: McpHouse.Client.Operations},
      {Registry, keys: :unique, name: McpHouse.LegacyStreams},
      {Registry, keys: :unique, name: McpHouse.Client.Subscriptions}
    ]

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: McpHouse.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
