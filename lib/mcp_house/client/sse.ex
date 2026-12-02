defmodule McpHouse.Client.SSE do
  @moduledoc false

  @line_break ~r/\r\n|\n|\r/
  @event_break ~r/(?:\r\n|\n|\r(?!\n)){2}/

  def feed(buffer, chunk) do
    {buffer, frames} = buffer |> Kernel.<>(chunk) |> String.split(@event_break) |> List.pop_at(-1)

    messages =
      Enum.flat_map(frames, fn frame ->
        case frame |> String.split(@line_break) |> Enum.flat_map(&data_field/1) do
          [] -> []
          lines -> [Enum.join(lines, "\n")]
        end
      end)

    {messages, buffer}
  end

  defp data_field("data: " <> value), do: [value]
  defp data_field("data:" <> value), do: [value]
  defp data_field("data"), do: [""]
  defp data_field(_line), do: []
end
