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
    {frames, buffer} = split_frames(buffer, chunk)

    {Enum.map(frames, &parse_frame/1), buffer}
  end

  def bounded_frames(buffer, chunk, max_bytes) do
    {frames, pending} = split_frames(buffer, chunk)

    if pending_size(pending) <= max_bytes and Enum.all?(frames, &(byte_size(&1) <= max_bytes)) do
      {:ok, Enum.map(frames, &parse_frame/1), pending}
    else
      {:error, {:size_limit, :sse_frame_bytes}}
    end
  end

  defp split_frames(:after_cr, "\n" <> chunk), do: split_frames("", chunk)
  defp split_frames(:after_cr, ""), do: {[], :after_cr}
  defp split_frames(:after_cr, chunk), do: split_frames("", chunk)

  defp split_frames(buffer, chunk) do
    data = buffer <> chunk
    {pending, frames} = data |> String.split(@event_break) |> List.pop_at(-1)
    {frames, preserve_terminator(pending, frames, data)}
  end

  defp preserve_terminator("", [_ | _], data) do
    if :binary.last(data) == ?\r, do: :after_cr, else: ""
  end

  defp preserve_terminator(pending, _frames, _data), do: pending

  defp pending_size(:after_cr), do: 0

  defp pending_size(buffer) do
    size = byte_size(buffer)

    cond do
      size >= 2 and binary_part(buffer, size - 2, 2) == "\r\n" -> size - 2
      size > 0 and :binary.last(buffer) in [?\r, ?\n] -> size - 1
      true -> size
    end
  end

  defp parse_frame(frame) do
    frame
    |> String.split(@line_break)
    |> Enum.reduce(%{id: nil, retry: nil, event: "message", data: []}, &parse_field/2)
    |> Map.update!(:data, &join_data/1)
  end

  defp parse_field(line, frame) do
    case :binary.split(line, ":") do
      [field, " " <> value] -> put_field(frame, field, value)
      [field, value] -> put_field(frame, field, value)
      [field] -> put_field(frame, field, "")
    end
  end

  defp put_field(frame, "event", event), do: %{frame | event: event}

  defp put_field(frame, "data", value), do: %{frame | data: [value | frame.data]}

  defp put_field(frame, "id", value) do
    if :binary.match(value, <<0>>) == :nomatch, do: %{frame | id: value}, else: frame
  end

  defp put_field(frame, "retry", value) do
    if Regex.match?(~r/\A[0-9]+\z/, value),
      do: %{frame | retry: retry_milliseconds(value)},
      else: frame
  end

  defp put_field(frame, _field, _value), do: frame

  defp retry_milliseconds(value) do
    case String.trim_leading(value, "0") do
      "" -> 0
      digits when byte_size(digits) <= 14 -> String.to_integer(digits)
      _ -> 100_000_000_000_000
    end
  end

  defp join_data([]), do: nil
  defp join_data(lines), do: lines |> Enum.reverse() |> Enum.join("\n")
end
