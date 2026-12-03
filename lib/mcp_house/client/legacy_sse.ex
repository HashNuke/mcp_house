defmodule McpHouse.Client.LegacySSE do
  @moduledoc false
  use GenServer
  alias McpHouse.Client.Deadline
  @registry McpHouse.LegacyStreams

  def open(endpoint, deadline, read) do
    tag = make_ref()
    {:ok, stream} = GenServer.start(__MODULE__, {self(), tag, endpoint, read})
    monitor = Process.monitor(stream)

    try do
      receive do
        {^tag, {:ok, url}} -> {:ok, stream, url}
        {^tag, error} -> error
        {:DOWN, ^monitor, :process, ^stream, _} -> {:error, :stream_closed}
      after
        Deadline.remaining(deadline) ->
          close(stream)
          {:error, :timeout}
      end
    after
      Process.demonitor(monitor, [:flush])
    end
  end

  def close(stream) do
    GenServer.stop(stream)
  catch
    :exit, {:noproc, _} -> :ok
    :exit, :noproc -> :ok
    :exit, {:normal, _} -> :ok
  end

  def exchange(stream, :notification, _client, post), do: post_if_open(stream, post)

  def exchange(stream, id, client, post) do
    monitor = Process.monitor(stream)
    recipient = :erlang.alias()
    key = {stream, id}
    Registry.register(@registry, key, recipient)

    try do
      with :ok <- post_if_open(stream, post) do
        await(recipient, monitor, client)
      end
    after
      Registry.unregister(@registry, key)
      Process.demonitor(monitor, [:flush])
      :erlang.unalias(recipient)
      flush(recipient)
    end
  end

  defp post_if_open(stream, post) do
    if Process.alive?(stream), do: post.(), else: {:error, :stream_closed}
  end

  defp flush(ref) do
    receive do
      {^ref, _} -> flush(ref)
    after
      0 -> :ok
    end
  end

  defp await(ref, monitor, client) do
    receive do
      {^ref, {:notify, message}} ->
        with :ok <- notify(client, message), do: await(ref, monitor, client)

      {^ref, {:error, {:rpc, %{"code" => code, "message" => msg} = error}}}
      when not is_nil(client.submission) and is_integer(code) and is_binary(msg) ->
        {:error, {:correlated_rpc, error}}

      {^ref, result} ->
        result

      {:DOWN, ^monitor, :process, _, _} ->
        {:error, :stream_closed}
    after
      Deadline.remaining(client.deadline) -> {:error, :timeout}
    end
  end

  defp notify(%{on_notification: nil}, _message), do: :ok

  defp notify(%{credentials: %{bounded: true}} = client, message) do
    Deadline.run(
      client.deadline,
      fn ->
        client.on_notification.(message)
        :ok
      end,
      {:error, :stream_callback_failed}
    )
  end

  defp notify(client, message) do
    client.on_notification.(message)
    :ok
  end

  def listen(stream, notify, ready) do
    monitor = Process.monitor(stream)
    ref = :erlang.alias()
    Registry.register(@registry, {stream, :subscription}, ref)

    try do
      if ready, do: ready.()
      listen_loop(ref, monitor, notify)
    after
      Registry.unregister(@registry, {stream, :subscription})
      :erlang.unalias(ref)
      Process.demonitor(monitor, [:flush])
    end
  end

  defp listen_loop(ref, monitor, notify) do
    receive do
      {^ref, {:notify, message}} ->
        notify.(message)
        listen_loop(ref, monitor, notify)

      {:DOWN, ^monitor, :process, _, _} ->
        {:error, :stream_closed}
    end
  end

  @impl true
  def init({owner, tag, endpoint, read}) do
    server = self()

    task =
      Task.Supervisor.async_nolink(McpHouse.Client.Operations, fn ->
        read.(fn frame -> GenServer.call(server, {:frame, frame}) end)
      end)

    {:ok,
     %{
       owner: owner,
       tag: tag,
       owner_monitor: Process.monitor(owner),
       endpoint: endpoint,
       ready: false,
       task: task
     }}
  end

  @impl true
  def handle_call({:frame, %{event: "endpoint", data: data}}, _, %{ready: false} = state)
      when is_binary(data) do
    case resolve(state.endpoint, data) do
      {:ok, url} ->
        send(state.owner, {state.tag, {:ok, url}})
        {:reply, :ok, %{state | ready: true, endpoint: url}}

      error ->
        {:reply, error, state}
    end
  end

  def handle_call({:frame, %{event: "message", data: data}}, _, %{ready: true} = state)
      when is_binary(data) and data != "" do
    case Jason.decode(data) do
      {:ok, %{"jsonrpc" => "2.0", "id" => id, "method" => method} = request}
      when (is_binary(id) or is_integer(id)) and is_binary(method) ->
        {:reply, {:request, state.endpoint, request}, state}

      decoded ->
        {:reply, deliver(decoded), state}
    end
  end

  def handle_call({:frame, _frame}, _, state), do: {:reply, :ok, state}

  defp resolve(endpoint, data) do
    with true <- data != "",
         {:ok, relative} <- URI.new(data),
         %URI{userinfo: nil, fragment: nil} = url <- URI.merge(endpoint, relative),
         true <-
           {url.scheme, url.host, url.port} == {endpoint.scheme, endpoint.host, endpoint.port} do
      {:ok, url}
    else
      _ -> {:error, :invalid_message_endpoint}
    end
  end

  defp deliver({:ok, %{"jsonrpc" => "2.0", "id" => id, "result" => result}}) when is_map(result),
    do: route(id, {:ok, result, []})

  defp deliver({:ok, %{"jsonrpc" => "2.0", "id" => id, "error" => error}}) when is_map(error),
    do: route(id, {:error, {:rpc, error}})

  defp deliver({:ok, %{"jsonrpc" => "2.0", "method" => _} = message})
       when not is_map_key(message, "id") do
    refs = Registry.select(@registry, [{{{self(), :_}, :_, :"$1"}, [], [:"$1"]}])
    Enum.each(refs, &send(&1, {&1, {:notify, message}}))
    :ok
  end

  defp deliver(_), do: {:error, :invalid_response}

  defp route(id, result) do
    for {_, ref} <- Registry.lookup(@registry, {self(), id}), do: send(ref, {ref, result})
    :ok
  end

  @impl true
  def handle_info({ref, result}, %{task: %{ref: ref}} = state) do
    if not state.ready, do: send(state.owner, {state.tag, result})
    {:stop, :normal, state}
  end

  def handle_info({:DOWN, _, :process, _, _}, state), do: {:stop, :normal, state}

  @impl true
  def terminate(_, state) do
    Task.shutdown(state.task, :brutal_kill)
    :ok
  end
end
