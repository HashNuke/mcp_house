defmodule McpHouse.MixProject do
  use Mix.Project

  def project do
    [
      app: :mcp_house,
      version: "0.6.0",
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: [lint: ["format --check-formatted", "credo --strict"]],
      description: "Plug-based MCP (Model Context Protocol) servers and clients for Elixir.",
      package: package(),
      source_url: "https://github.com/HashNuke/mcp_house",
      docs: [main: "readme", extras: ["README.md", "docs/http-authorization.md"]]
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger, :crypto],
      mod: {McpHouse.Application, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:plug, "~> 1.16"},
      {:telemetry, "~> 1.0"},
      {:jason, "~> 1.4"},
      {:jsv, "~> 0.28.2"},
      {:mint, "~> 1.7"},
      {:erlexec, "~> 2.4", optional: true, runtime: false},
      {:bandit, "~> 1.0", only: :test},
      {:phoenix, "~> 1.8.0", only: :test},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => "https://github.com/HashNuke/mcp_house"},
      authors: ["Akash Manohar John"]
    ]
  end
end
