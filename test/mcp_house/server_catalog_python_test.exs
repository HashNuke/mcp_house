defmodule McpHouse.ServerCatalogPythonTest do
  use ExUnit.Case, async: true

  defmodule Library do
    use McpHouse.Server
    import McpHouse.Server.Definitions

    def options do
      [
        name: "Library",
        version: "1",
        page_size: 1,
        resource_templates: [
          resource_template("memo://items/{id}", name: "item", handler: &__MODULE__.read/2),
          resource_template("users://{user_id}/profile",
            name: "profile",
            mime_type: "text/plain",
            handler: &__MODULE__.read/2
          )
        ],
        resources: [
          %{
            name: "greeting",
            uri: "file:///greeting.txt",
            mime_type: "text/plain",
            handler: &__MODULE__.read/2
          },
          %{
            name: "pixel",
            uri: "file:///pixel.png",
            mime_type: "image/png",
            handler: &__MODULE__.read/2
          }
        ],
        prompts: [
          %{
            name: "greet",
            description: "A personalised greeting.",
            arguments: [%{name: "name", required: true}],
            handler: &__MODULE__.greet/2
          },
          prompt("media", handler: &__MODULE__.media/2)
        ]
      ]
    end

    @impl McpHouse.Server
    def tools(_opts) do
      for name <- ["add", "flux"] do
        %{
          name: name,
          description: name,
          input_schema: %{"type" => "object"},
          handler: &__MODULE__.invoke/2
        }
      end
    end

    def invoke(%{"a" => a, "b" => b}, _), do: {:ok, Integer.to_string(a + b)}
    def invoke(%{}, _), do: {:error, "the flux capacitor is offline"}

    def media(_, _) do
      {:ok,
       [
         %{role: "user", content: %{type: "image", data: "aW1n", mimeType: "image/png"}},
         %{role: "assistant", content: %{type: "audio", data: "YXVk", mimeType: "audio/wav"}},
         %{
           role: "user",
           content: %{
             type: "resource",
             resource: %{uri: "resource://notes/1", mimeType: "text/plain", text: "attached"}
           }
         }
       ]}
    end

    def read("users://" <> _ = uri, _), do: {:ok, {:text, "profile for #{URI.parse(uri).host}"}}
    def read("memo://items/" <> id, _), do: {:ok, {:text, "item #{id}"}}
    def read("file:///greeting.txt", _), do: {:ok, {:text, "Hello, world!"}}
    def read("file:///pixel.png", _), do: {:ok, {:blob, <<137, "PNG">>}}

    def greet(%{"name" => name}, _),
      do: {:ok, [%{role: "user", content: %{type: "text", text: "Hello, #{name}!"}}]}
  end

  defmodule Legacy do
    use Plug.Router
    plug(:match)
    plug(:dispatch)

    forward("/",
      to: Library,
      init_opts: [protocol_versions: ["2025-11-25"]] ++ Library.options()
    )
  end

  defmodule Router do
    use Phoenix.Router

    pipeline :parsed_body do
      plug(Plug.Parsers, parsers: [:json], json_decoder: Jason)
    end

    scope "/" do
      forward("/module", McpHouse.Test.ModuleMount)
      forward("/legacy", Legacy)
    end

    scope "/" do
      pipe_through(:parsed_body)
      forward("/library", Library, Library.options())
    end
  end

  test "Phoenix serves the prepared module catalog on successive requests" do
    Process.put(McpHouse.Test.ModuleEcho, self())

    for _ <- 1..2 do
      conn = Plug.Test.conn(:get, "/module") |> Router.call(Router.init([]))
      assert conn.status == 405
    end

    refute_received {:catalog, _}
  end

  for revision <- ~w(2024-11-05 2025-03-26 2025-06-18 2025-11-25 2026-07-28) do
    @tag :python
    test "SDK discovers the paginated catalog, resolves a template and renders a prompt at #{revision}" do
      revision = unquote(revision)
      opts = Keyword.put(Library.options(), :protocol_versions, [revision])

      pid =
        start_supervised!({Bandit, plug: {Library, opts}, ip: {127, 0, 0, 1}, port: 0})

      {:ok, {_, port}} = ThousandIsland.listener_info(pid)

      run_peer(["http://127.0.0.1:#{port}/mcp", revision])
    end
  end

  @tag :python_server_contract
  test "official Python resource and prompt cases against modern and legacy HTTP mounts" do
    pid = start_supervised!({Bandit, plug: Router, ip: {127, 0, 0, 1}, port: 0})
    {:ok, {_, port}} = ThousandIsland.listener_info(pid)

    assert run_peer(["http://127.0.0.1:#{port}"]) =~ "16 passed"
  end

  defp run_peer(args) do
    sdk =
      System.get_env("MCP_PYTHON_SDK_PATH", Path.expand("../../vendor/mcp-python-sdk", __DIR__))

    script = Path.expand("../support/python_mcp_catalog_contract.py", __DIR__)

    {output, status} =
      System.cmd(Path.join(sdk, ".venv/bin/python"), [script, sdk | args], stderr_to_stdout: true)

    assert status == 0, output
    output
  end
end
