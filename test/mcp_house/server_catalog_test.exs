defmodule McpHouse.ServerCatalogTest do
  use ExUnit.Case, async: true

  import Plug.Conn
  use McpHouse.Server
  alias McpHouse.Server.Catalog

  defp resource(name, handler) do
    %{name: name, uri: "memo://#{name}", mime_type: "text/plain", handler: handler}
  end

  defp mount(extra \\ []) do
    text = fn uri, conn -> {:ok, {:text, "#{conn.assigns.user}:#{uri}"}} end

    opts = [
      name: "Library",
      version: "1",
      page_size: 1,
      resources: [resource("a", text), resource("private", text), resource("b", text)],
      resource_templates: [%{name: "entry", uri_template: "memo://items/{id}", handler: text}],
      resource_visible?: fn identifier, conn ->
        identifier != "memo://private" or conn.assigns.user == "admin"
      end,
      prompts: [
        %{
          name: "greet",
          arguments: [%{name: "name", required: true}],
          handler: fn args, _ ->
            {:ok, [%{role: "user", content: %{type: "text", text: args["name"]}}]}
          end
        }
      ],
      prompt_visible?: fn _, conn -> conn.assigns.user == "admin" end
    ]

    __MODULE__.init(Keyword.merge(opts, extra))
  end

  defp request(opts, method, params, user \\ "guest") do
    meta = %{
      "io.modelcontextprotocol/protocolVersion" => "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities" => %{}
    }

    body =
      Jason.encode!(%{
        id: 1,
        jsonrpc: "2.0",
        method: method,
        params: Map.put(params, "_meta", meta)
      })

    name = params["name"] || params["uri"]

    conn =
      Plug.Test.conn(:post, "/mcp", body)
      |> assign(:user, user)
      |> put_req_header("content-type", "application/json")
      |> put_req_header("accept", "application/json")
      |> put_req_header("mcp-protocol-version", "2026-07-28")
      |> put_req_header("mcp-method", method)

    conn = if name, do: put_req_header(conn, "mcp-name", name), else: conn
    __MODULE__.call(conn, opts).resp_body |> Jason.decode!()
  end

  test "advertises only the configured catalog capabilities" do
    assert %{"result" => %{"capabilities" => caps}} = request(mount(), "server/discover", %{})
    assert caps == %{"resources" => %{}, "prompts" => %{}}
  end

  test "pages visible resources and resolves identifiers with the authenticated connection" do
    opts = mount()

    assert %{"result" => %{"resources" => [%{"uri" => "memo://a"}], "nextCursor" => cursor}} =
             request(opts, "resources/list", %{})

    assert %{"result" => %{"resources" => [%{"uri" => "memo://b"}]} = last} =
             request(opts, "resources/list", %{"cursor" => cursor})

    refute Map.has_key?(last, "nextCursor")

    assert %{"error" => %{"code" => -32_602}} =
             request(opts, "resources/list", %{"cursor" => "bad"})

    assert %{"result" => %{"resourceTemplates" => [%{"uriTemplate" => "memo://items/{id}"}]}} =
             request(opts, "resources/templates/list", %{})

    assert %{"result" => %{"contents" => [%{"text" => "guest:memo://items/2"}]}} =
             request(opts, "resources/read", %{"uri" => "memo://items/2"})

    assert %{"error" => %{"code" => code}} =
             request(opts, "resources/read", %{"uri" => "memo://private"})

    assert %{"error" => %{"code" => ^code}} =
             request(opts, "resources/read", %{"uri" => "memo://missing"})
  end

  test "renders prompts only for authorized callers and validates required arguments" do
    opts = mount()
    assert %{"result" => %{"prompts" => []}} = request(opts, "prompts/list", %{})
    assert %{"error" => %{"code" => -32_602}} = request(opts, "prompts/get", %{"name" => "greet"})

    assert %{"error" => %{"code" => -32_602}} =
             request(opts, "prompts/get", %{"name" => "greet"}, "admin")

    assert %{"result" => %{"messages" => [%{"role" => "user", "content" => %{"text" => "Ada"}}]}} =
             request(
               opts,
               "prompts/get",
               %{"name" => "greet", "arguments" => %{"name" => "Ada"}},
               "admin"
             )
  end

  test "enforces the required flag exactly as advertised on the wire" do
    opts =
      mount(
        prompts: [
          %{
            name: "greet",
            arguments: [%{"required" => true, name: "x"}],
            handler: fn _, _ -> {:ok, []} end
          }
        ]
      )

    assert %{"error" => %{"code" => -32_602}} =
             request(opts, "prompts/get", %{"name" => "greet"}, "admin")
  end

  test "hidden templates do not mask later visible templates" do
    definitions =
      for name <- ["secret", "visible"] do
        %{
          name: name,
          uri_template: "memo://items/{#{name}}",
          handler: fn _, _ -> {:ok, {:text, name}} end
        }
      end

    opts =
      mount(
        resource_templates: definitions,
        resource_visible?: fn id, _ -> id != "memo://items/{secret}" end
      )

    assert %{"result" => %{"contents" => [%{"text" => "visible"}]}} =
             request(opts, "resources/read", %{"uri" => "memo://items/a"})
  end

  test "catalog requests emit bounded telemetry operations" do
    id = make_ref()
    :ok = :telemetry.attach(id, [:mcp_house, :server, :execution], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(id) end)

    for {method, operation} <- [
          {"resources/list", :list_resources},
          {"resources/templates/list", :list_resource_templates},
          {"resources/read", :read_resource},
          {"prompts/list", :list_prompts},
          {"prompts/get", :get_prompt}
        ] do
      request(mount(), method, %{})
      assert_received {:observed, ^operation}
    end
  end

  def observe(_, _, %{operation: operation}, owner), do: send(owner, {:observed, operation})

  test "legacy catalogs expose fields defined for the negotiated revision" do
    item = resource("one", fn _, _ -> :unused end)

    opts =
      mount(
        resources: [Map.merge(item, %{title: "One", icons: [%{src: "https://example.org/i"}]})]
      )

    for {rev, title?, icons?} <- [
          {"2024-11-05", false, false},
          {"2025-03-26", false, false},
          {"2025-06-18", true, false},
          {"2025-11-25", true, true}
        ] do
      assert {:ok, %{resources: [resource]}} =
               Catalog.dispatch(
                 "resources/list",
                 %{},
                 Plug.Test.conn(:post, "/") |> assign(:user, "admin"),
                 opts.catalog,
                 rev
               )

      assert Map.has_key?(resource, :title) == title?
      assert Map.has_key?(resource, :icons) == icons?
    end

    assert_raise ArgumentError, fn -> mount(resources: [Map.delete(item, :uri)]) end
  end

  test "a hidden exact resource cannot fall through to a visible template" do
    defs = [
      %{
        name: "private",
        uri: "memo://items/private",
        handler: fn _, _ -> flunk("hidden handler executed") end
      }
    ]

    opts =
      mount(
        resources: defs,
        resource_visible?: fn identifier, _ -> identifier != "memo://items/private" end
      )

    assert %{"error" => %{"code" => -32_602, "data" => %{"uri" => "memo://items/private"}}} =
             request(opts, "resources/read", %{"uri" => "memo://items/private"})

    hidden = mount(resource_visible?: fn identifier, _ -> identifier != "memo://items/{id}" end)

    assert %{"result" => %{"resourceTemplates" => []}} =
             request(hidden, "resources/templates/list", %{})

    assert %{"error" => %{"code" => -32_602}} =
             request(hidden, "resources/read", %{"uri" => "memo://items/public"})
  end

  test "a blocked resource callback obeys the mount deadline" do
    opts =
      mount(
        handler_timeout: 50,
        resources: [resource("blocked", fn _, _ -> Process.sleep(:infinity) end)]
      )

    assert %{"error" => %{"code" => -32_603, "data" => %{"type" => "handler_timeout"}}} =
             request(opts, "resources/read", %{"uri" => "memo://blocked"})
  end

  test "rejects invalid handler outputs with a protocol error" do
    opts =
      mount(
        resources: [resource("bad", fn _, _ -> {:ok, {:text, <<255>>}} end)],
        prompts: [%{name: "bad", handler: fn _, _ -> {:ok, [self()]} end}]
      )

    assert %{"error" => %{"code" => -32_603}} =
             request(opts, "resources/read", %{"uri" => "memo://bad"})

    assert %{"error" => %{"code" => -32_603}} =
             request(opts, "prompts/get", %{"name" => "bad"}, "admin")
  end

  test "malformed content metadata is reported as a handler error" do
    for content <- [
          %{type: "text", text: "hi", _meta: "bad"},
          %{type: "text", text: "hi", annotations: []},
          %{type: "resource", resource: %{uri: "memo:test", mimeType: 42, text: "hi"}}
        ] do
      opts =
        mount(
          prompts: [
            %{name: "bad", handler: fn _, _ -> {:ok, [%{role: "user", content: content}]} end}
          ]
        )

      assert %{"error" => %{"code" => -32_603}} =
               request(opts, "prompts/get", %{"name" => "bad"}, "admin")
    end
  end

  test "rejects malformed or duplicate identifiers before serving" do
    bad = resource("not valid", fn _, _ -> :unused end)
    assert_raise ArgumentError, fn -> mount(resources: [bad]) end
    dup = %{bad | uri: "memo://dup"}
    assert_raise ArgumentError, fn -> mount(resources: [dup, dup]) end

    for override <- [%{mime_type: 42}, %{size: -1}, %{description: %{}}, %{icons: [%{src: 2}]}] do
      assert_raise ArgumentError, fn -> mount(resources: [Map.merge(dup, override)]) end
    end

    assert_raise ArgumentError, fn ->
      mount(
        prompts: [
          %{name: "bad", handler: dup.handler, arguments: [%{name: "x", description: []}]}
        ]
      )
    end

    opts = mount()

    assert %{"error" => %{"code" => -32_602}} =
             request(opts, "resources/read", %{"uri" => "memo://items/%xy"})
  end

  test "declarative definitions compile to the same mount options as plain maps" do
    require McpHouse.Server.Definitions, as: D
    handler = fn _, _ -> {:ok, {:text, "one"}} end
    raw = resource("one", handler)
    assert D.resource("memo://one", name: "one", mime_type: "text/plain", handler: handler) == raw

    assert D.resource_template("memo://{id}", name: "entry", handler: handler) == %{
             uri_template: "memo://{id}",
             name: "entry",
             handler: handler
           }

    assert D.prompt("one", handler: handler) == %{name: "one", handler: handler}

    assert_raise ArgumentError, fn ->
      mount(resources: [raw, D.resource("memo://one", name: "other", handler: handler)])
    end
  end
end
