defmodule McpHouse.Client.Subscription do
  @moduledoc false

  @ack "notifications/subscriptions/acknowledged"
  @id "io.modelcontextprotocol/subscriptionId"
  @list_changes [
    {"toolsListChanged", "tools", "notifications/tools/list_changed"},
    {"promptsListChanged", "prompts", "notifications/prompts/list_changed"},
    {"resourcesListChanged", "resources", "notifications/resources/list_changed"}
  ]

  def supported(filter, capabilities) do
    capabilities = capabilities || %{}

    changes =
      for {key, capability, _method} <- @list_changes,
          filter[key] == true and get_in(capabilities, [capability, "listChanged"]) == true,
          into: %{},
          do: {key, true}

    case filter["resourceSubscriptions"] do
      nil -> nonempty(changes)
      [] -> nonempty(changes)
      uris when is_list(uris) -> with_resource_updates(changes, capabilities, uris)
      _ -> {:error, :invalid_subscription_filter}
    end
  end

  defp with_resource_updates(changes, capabilities, uris) do
    cond do
      not Enum.all?(uris, &is_binary/1) ->
        {:error, :invalid_subscription_filter}

      get_in(capabilities, ["resources", "subscribe"]) == true ->
        {:ok, Map.put(changes, "resourceSubscriptions", Enum.uniq(uris))}

      true ->
        nonempty(changes)
    end
  end

  defp nonempty(changes) when map_size(changes) > 0, do: {:ok, changes}
  defp nonempty(_changes), do: {:error, {:unsupported_capability, "subscriptions"}}

  def modern_event(
        %{"method" => @ack, "params" => params} = event,
        {:awaiting_ack, wanted},
        id,
        callback,
        ready
      ) do
    case params do
      %{"notifications" => filter, "_meta" => %{@id => ^id}} when is_map(filter) ->
        honored = common_filter(wanted, filter)
        if ready, do: ready.(honored)
        callback.(event)
        {:ok, honored}

      _ ->
        {:error, :invalid_subscription_acknowledgement}
    end
  end

  def modern_event(_event, {:awaiting_ack, _wanted}, _id, _callback, _ready),
    do: {:error, :invalid_subscription_acknowledgement}

  def modern_event(event, filter, id, callback, _ready) do
    if get_in(event, ["params", "_meta", @id]) == id and includes?(filter, event) do
      callback.(event)
    end

    {:ok, filter}
  end

  defp common_filter(wanted, filter) do
    Map.new(wanted, fn
      {"resourceSubscriptions" = key, uris} ->
        {key, Enum.filter(uris, &(&1 in List.wrap(filter[key])))}

      {key, true} ->
        {key, filter[key] == true}
    end)
  end

  def legacy_event(event, filter, callback) do
    if includes?(filter, event), do: callback.(event)
    :ok
  end

  defp includes?(filter, %{
         "method" => "notifications/resources/updated",
         "params" => %{"uri" => uri}
       })
       when is_binary(uri),
       do: match?([_ | _], filter["resourceSubscriptions"])

  defp includes?(filter, %{"method" => method}) do
    Enum.any?(@list_changes, fn {key, _capability, change} ->
      method == change and filter[key] == true
    end)
  end

  defp includes?(_filter, _event), do: false
end
