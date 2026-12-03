defmodule McpHouse.Client.Limits do
  @moduledoc false

  defstruct request_bytes: 8_388_608,
            response_bytes: 16_777_216,
            sse_frame_bytes: 1_048_576,
            sse_stream_bytes: 33_554_432,
            setup_timeout: nil,
            cleanup_timeout: nil,
            keepalive_timeout: 2_000,
            dns_timeout: nil,
            connect_timeout: nil,
            stream_handshake_timeout: nil,
            stream_idle_timeout: 60_000

  def setup_timeout(limits, timeout), do: limits.setup_timeout || timeout
  def cleanup_timeout(limits, timeout), do: limits.cleanup_timeout || min(timeout, 5_000)

  def new(opts, timeout) when is_list(opts) and is_integer(timeout) and timeout > 0 do
    defaults = %__MODULE__{}
    fields = defaults |> Map.from_struct() |> Map.keys()

    with true <- Keyword.keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, fields),
         true <- Enum.all?(opts, &positive_value?/1) do
      {:ok, struct!(defaults, opts)}
    else
      _ -> {:error, :invalid_limits}
    end
  end

  def new(_opts, _timeout), do: {:error, :invalid_limits}

  defp positive_value?({_key, value}), do: is_integer(value) and value > 0
end
