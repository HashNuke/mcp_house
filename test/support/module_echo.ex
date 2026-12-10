defmodule McpHouse.Test.ModuleEcho do
  @moduledoc false
  use McpHouse.Server, name: "reference echo", version: "1"

  @impl McpHouse.Server
  def tools(opts) do
    owner = opts[:observer] || Process.get(__MODULE__)
    if owner, do: send(owner, {:catalog, opts[:name]})

    [
      tool("echo",
        description: "Return the supplied text",
        params: [text: string(required: true)],
        handler: &__MODULE__.echo/2
      ),
      tool("search",
        description: "Search the supplied region",
        input_schema: %{
          "type" => "object",
          "properties" => %{"region" => %{"type" => "string", "x-mcp-header" => "Region"}}
        },
        handler: &__MODULE__.search/2
      )
    ]
  end

  def search(args, _conn), do: {:ok, args}

  def echo(%{"text" => text}, conn) do
    observer = conn.assigns[:observer]
    if observer, do: send(observer, {:called, text, conn.assigns[:actor]})
    {:ok, text}
  end
end
