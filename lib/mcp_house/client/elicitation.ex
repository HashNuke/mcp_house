defmodule McpHouse.Client.Elicitation do
  @moduledoc false

  def capabilities(handler) when is_function(handler, 1),
    do: %{"elicitation" => %{"form" => %{}, "url" => %{}}}

  def capabilities(_handler), do: %{}

  def continuation(result, handler) do
    requests = result["inputRequests"]
    state = result["requestState"]

    with :ok <- valid_fields(requests, state),
         {:ok, responses} <- answer_requests(requests || %{}, handler) do
      params = if map_size(responses) > 0, do: %{"inputResponses" => responses}, else: %{}
      params = if is_binary(state), do: Map.put(params, "requestState", state), else: params
      {:ok, params, responses == %{}}
    end
  end

  def encode_legacy_reply(request, handler) do
    case Jason.encode(legacy_reply(request, handler)) do
      {:ok, _response} = result ->
        result

      {:error, _error} ->
        Jason.encode(%{
          "jsonrpc" => "2.0",
          "id" => request["id"],
          "error" => %{
            "code" => -32_603,
            "message" => "Elicitation response could not be encoded"
          }
        })
    end
  end

  def legacy_reply(%{"method" => "ping", "id" => id}, _handler),
    do: %{"jsonrpc" => "2.0", "id" => id, "result" => %{}}

  def legacy_reply(request, handler) do
    envelope = %{"jsonrpc" => "2.0", "id" => request["id"]}

    case answer(request, handler) do
      {:ok, result} ->
        Map.put(envelope, "result", result)

      {:error, reason} when reason in [:elicitation_unavailable, :unsupported_input_request] ->
        Map.put(envelope, "error", %{"code" => -32_601, "message" => "Unsupported client request"})

      {:error, _reason} ->
        Map.put(envelope, "error", %{"code" => -32_603, "message" => "Elicitation handler failed"})
    end
  end

  defp valid_fields(requests, state)
       when (is_nil(requests) or is_map(requests)) and (is_nil(state) or is_binary(state)) do
    if is_binary(state) or (is_map(requests) and map_size(requests) > 0),
      do: :ok,
      else: {:error, :invalid_input_required}
  end

  defp valid_fields(_requests, _state), do: {:error, :invalid_input_required}

  defp answer_requests(requests, handler) do
    Enum.reduce_while(requests, {:ok, %{}}, fn {key, request}, {:ok, responses} ->
      case answer(request, handler) do
        {:ok, result} -> {:cont, {:ok, Map.put(responses, key, result)}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
  end

  defp answer(%{"method" => "elicitation/create", "params" => params}, handler)
       when is_map(params) and is_function(handler, 1) do
    handler.(params) |> validate_answer(Map.get(params, "mode", "form"))
  rescue
    _error -> {:error, :elicitation_callback_failed}
  end

  defp answer(%{"method" => "elicitation/create"}, _handler),
    do: {:error, :elicitation_unavailable}

  defp answer(_request, _handler), do: {:error, :unsupported_input_request}

  defp validate_answer(%{"action" => "accept", "content" => content}, "form")
       when is_map(content),
       do: {:ok, %{"action" => "accept", "content" => content}}

  defp validate_answer(%{"action" => "accept"}, "url"), do: {:ok, %{"action" => "accept"}}

  defp validate_answer(%{"action" => action}, mode)
       when action in ["decline", "cancel"] and mode in ["form", "url"],
       do: {:ok, %{"action" => action}}

  defp validate_answer(_answer, _mode), do: {:error, :invalid_elicitation_response}
end
