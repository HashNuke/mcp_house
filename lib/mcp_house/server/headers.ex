defmodule McpHouse.Server.Headers do
  @moduledoc false
  import Plug.Conn, only: [get_req_header: 2]
  alias McpHouse.Client.ToolHeaders

  def compile(schema) do
    case ToolHeaders.annotations(schema) do
      {:ok, paths} ->
        Enum.map(paths, fn {token, path} ->
          property = Enum.reduce(path, schema, &property/2)
          {"mcp-param-" <> token, property["x-mcp-header"], property["type"], path}
        end)

      {:error, reason} ->
        raise ArgumentError, "invalid MCP header annotation: #{reason}"
    end
  end

  defp property(key, parent), do: parent["properties"][key]

  def duplicated?(conn) do
    names = for {name, _} <- conn.req_headers, routing?(name), do: name
    names != Enum.uniq(names)
  end

  defp routing?("mcp-param-" <> _), do: true
  defp routing?(name), do: name in ["mcp-name", "mcp-method", "mcp-protocol-version"]

  def validate(conn, bindings, args) do
    Enum.reduce_while(bindings, :ok, fn {name, token, type, path}, :ok ->
      value = argument(args, path)

      if matches?(get_req_header(conn, name), type, value) do
        {:cont, :ok}
      else
        {:halt, {:error, 400, -32_020, "Mcp-Param-#{token} header does not match request"}}
      end
    end)
  end

  defp argument(value, []), do: value
  defp argument(value, [key | rest]) when is_map(value), do: argument(Map.get(value, key), rest)
  defp argument(_, _), do: nil

  defp matches?(headers, _, value) when is_nil(value) or is_map(value) or is_list(value),
    do: headers == []

  defp matches?([header], type, value), do: equal?(decode(header), type, value)
  defp matches?(_, _, _), do: false

  defp equal?(nil, _, _), do: false

  defp equal?(decoded, "integer", value) when is_number(value) and trunc(value) == value do
    case Regex.run(~r/\A(-?[0-9]+)(?:\.0+)?\z/, decoded, capture: :all_but_first) do
      [integer] -> String.to_integer(integer) == trunc(value)
      _ -> decoded == to_string(value)
    end
  end

  defp equal?(decoded, _, value), do: decoded == to_string(value)

  def decode("=?base64?" <> rest = original) do
    if String.ends_with?(rest, "?=") do
      encoded = binary_part(rest, 0, byte_size(rest) - 2)

      with {:ok, decoded} <- Base.decode64(encoded),
           true <- String.valid?(decoded) and Base.encode64(decoded) == encoded do
        decoded
      else
        _ -> nil
      end
    else
      original
    end
  end

  def decode(value), do: value
end
