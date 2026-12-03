defmodule McpHouse.Client.SSE do
  @moduledoc false

  @line_break ~r/\r\n|\n|\r/
  @event_break ~r/(?:\r\n|\n|\r(?!\n)){2}/

  def feed(buffer, chunk) do
    {frames, buffer} = frames(buffer, chunk)
    messages = for %{data: data} <- frames, is_binary(data), do: data
    {messages, buffer}
  end

  def frames(buffer, chunk) do
    {buffer, frames} = buffer |> Kernel.<>(chunk) |> String.split(@event_break) |> List.pop_at(-1)

    {Enum.map(frames, &parse_frame/1), buffer}
  end

  defp parse_frame(frame) do
    frame
    |> String.split(@line_break)
    |> Enum.reduce(%{id: nil, retry: nil, data: []}, &parse_field/2)
    |> Map.update!(:data, &join_data/1)
  end

  defp parse_field(line, frame) do
    case :binary.split(line, ":") do
      [field, " " <> value] -> put_field(frame, field, value)
      [field, value] -> put_field(frame, field, value)
      [field] -> put_field(frame, field, "")
    end
  end

  defp put_field(frame, "data", value), do: %{frame | data: [value | frame.data]}

  defp put_field(frame, "id", value) do
    if :binary.match(value, <<0>>) == :nomatch, do: %{frame | id: value}, else: frame
  end

  defp put_field(frame, "retry", value) do
    if Regex.match?(~r/\A[0-9]+\z/, value),
      do: %{frame | retry: String.to_integer(value)},
      else: frame
  end

  defp put_field(frame, _field, _value), do: frame

  defp join_data([]), do: nil
  defp join_data(lines), do: lines |> Enum.reverse() |> Enum.join("\n")
end
