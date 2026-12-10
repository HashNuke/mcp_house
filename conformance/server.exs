defmodule McpHouse.Conformance.Server do
  use McpHouse.Server, name: "McpHouse", version: "1"

  @impl McpHouse.Server
  def tools(_opts),
    do: [
      %{
        name: "test_simple_text",
        description: "Return a simple text response",
        input_schema: %{"type" => "object", "properties" => %{}},
        handler: fn _, _ -> {:ok, "This is a simple text response for testing."} end
      }
    ]
end

[profile, ready_file] = System.argv()

versions = if profile == "legacy", do: [protocol_versions: ["2025-11-25"]], else: []

png =
  Base.decode64!(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aO1sAAAAASUVORK5CYII="
  )

resources = [
  %{
    name: "Static Text Resource",
    uri: "test://static-text",
    mime_type: "text/plain",
    handler: fn _, _ -> {:ok, {:text, "This is the content of the static text resource."}} end
  },
  %{
    name: "Static Binary Resource",
    uri: "test://static-binary",
    mime_type: "image/png",
    handler: fn _, _ -> {:ok, {:blob, png}} end
  }
]

template = %{
  name: "Resource Template",
  uri_template: "test://template/{id}/data",
  mime_type: "application/json",
  handler: fn uri, _ ->
    ["", id, "data"] = String.split(URI.parse(uri).path, "/")
    {:ok, {:text, Jason.encode!(%{id: id, templateTest: true, data: "Data for ID: #{id}"})}}
  end
}

message = fn text -> %{role: "user", content: %{type: "text", text: text}} end

prompts = [
  %{
    name: "test_simple_prompt",
    description: "Return a simple prompt",
    handler: fn _, _ -> {:ok, [message.("This is a simple prompt for testing.")]} end
  },
  %{
    name: "test_prompt_with_arguments",
    description: "Render the two supplied arguments",
    arguments: [%{name: "arg1", required: true}, %{name: "arg2", required: true}],
    handler: fn args, _ ->
      {:ok, [message.("Prompt with arguments: arg1='#{args["arg1"]}', arg2='#{args["arg2"]}'")]}
    end
  },
  %{
    name: "test_prompt_with_embedded_resource",
    description: "Include the supplied resource in the conversation",
    arguments: [%{name: "resourceUri", required: true}],
    handler: fn args, _ ->
      content = %{
        type: "resource",
        resource: %{
          uri: args["resourceUri"],
          mimeType: "text/plain",
          text: "Embedded resource content for testing."
        }
      }

      {:ok,
       [
         %{role: "user", content: content},
         message.("Please process the embedded resource above.")
       ]}
    end
  },
  %{
    name: "test_prompt_with_image",
    description: "Render an image and a follow-up question",
    handler: fn _, _ ->
      {:ok,
       [
         %{
           role: "user",
           content: %{type: "image", mimeType: "image/png", data: Base.encode64(png)}
         },
         message.("Please analyze the image above.")
       ]}
    end
  }
]

opts =
  [
    resources: resources,
    resource_templates: [template],
    prompts: prompts
  ] ++ versions

{:ok, server} =
  Bandit.start_link(plug: {McpHouse.Conformance.Server, opts}, ip: {127, 0, 0, 1}, port: 0)

{:ok, {_, port}} = ThousandIsland.listener_info(server)
File.write!(ready_file <> ".tmp", "http://127.0.0.1:#{port}/mcp")
File.rename!(ready_file <> ".tmp", ready_file)
Process.sleep(:infinity)
