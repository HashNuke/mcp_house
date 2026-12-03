defmodule McpHouse.Client.HTTP.Pool do
  @moduledoc false
  use GenServer, restart: :temporary

  alias McpHouse.Client.Deadline
  alias Mint.HTTP
  @capacity 8

  @registry McpHouse.Client.Pools
  @supervisor McpHouse.Client.PoolSupervisor

  def start_link({key, reservation}) do
    GenServer.start_link(__MODULE__, reservation, name: {:via, Registry, {@registry, key}})
  end

  def checkout(nil, _addresses, _deadline), do: :miss

  def checkout(key, addresses, deadline) do
    # Learn which socket to close before asking its owner to hand it off.
    # This also covers a transfer which completes just as the caller times out.
    with {:ok, pool} <- lookup(key),
         {:ok, token, conn} <- call(pool, :claim, deadline) do
      case call(pool, {:take, token}, deadline) do
        :ok -> validate(conn, addresses)
        _ -> discard(conn)
      end
    end
  end

  defp lookup(key) do
    case Registry.lookup(@registry, key) do
      [{pool, _}] -> {:ok, pool}
      [] -> :miss
    end
  end

  defp call(pool, request, deadline) do
    GenServer.call(pool, request, Deadline.remaining(deadline))
  catch
    :exit, _ -> :miss
  end

  defp validate(conn, addresses) do
    peer = HTTP.get_private(conn, :peer_address)

    if Enum.any?(addresses, &(is_binary(&1) or &1 == peer)) do
      health_check(conn)
    else
      discard(conn)
    end
  end

  defp health_check(conn) do
    case HTTP.recv(conn, 0, 0) do
      {:error, conn, %Mint.TransportError{reason: :timeout}, []} -> {:ok, conn}
      {:ok, %Mint.HTTP2{} = conn, []} -> if HTTP.open?(conn), do: {:ok, conn}, else: discard(conn)
      _ -> discard(conn)
    end
  end

  defp discard(conn) do
    HTTP.close(conn)
    :miss
  end

  def checkin(key, conn, ttl, deadline) do
    # Reserve before transferring ownership. Even if the caller dies between
    # transfer and publication, expiry closes the reserved socket.
    token = make_ref()
    reservation = {conn, token, ttl}

    with {:ok, pool} <- reserve(key, reservation, deadline),
         {:ok, _} <- HTTP.controlling_process(conn, pool) do
      call(pool, {:ready, token}, deadline)
    else
      _ -> HTTP.close(conn)
    end
  catch
    :exit, _ -> HTTP.close(conn)
  end

  defp reserve(key, reservation, deadline) do
    case lookup(key) do
      {:ok, pool} ->
        case call(pool, {:reserve, reservation}, deadline) do
          :miss -> start_pool(key, reservation, deadline)
          result -> result
        end

      :miss ->
        start_pool(key, reservation, deadline)
    end
  end

  defp start_pool(key, reservation, deadline) do
    # Start with the first reservation, so a caller dying during startup cannot
    # strand an empty pool. A concurrent starter reserves on the winning pid.
    start = fn -> DynamicSupervisor.start_child(@supervisor, {__MODULE__, {key, reservation}}) end

    case Deadline.run(deadline, start, :miss) do
      {:error, {:already_started, pool}} -> call(pool, {:reserve, reservation}, deadline)
      result -> result
    end
  end

  def purge(nil, _deadline), do: :ok

  def purge(ref, deadline) do
    matches = [{{{ref, :_, :_, :_}, :"$1", :_}, [], [:"$1"]}]
    for pid <- Registry.select(@registry, matches), do: call(pid, :purge, deadline)
    :ok
  end

  # State keeps the idle entries and the keepalive of the latest reservation.
  # An empty pool lingers for that keepalive so a borrowed socket can return to
  # the same process, then stops when nothing arrives in time.
  @impl true
  def init({_, _, ttl} = reservation), do: {:ok, %{entries: [entry(reservation)], idle: ttl}}

  defp entry({conn, token, ttl}) do
    timer = Process.send_after(self(), {:expire, token}, ttl)
    %{conn: conn, token: token, timer: timer, ready: false}
  end

  @impl true
  def handle_call({:reserve, {_, _, ttl} = reservation}, _, %{entries: entries} = state)
      when length(entries) < @capacity,
      do: reply({:ok, self()}, %{state | entries: [entry(reservation) | entries], idle: ttl})

  def handle_call({:reserve, _}, _, state), do: reply(:full, state)

  def handle_call(:claim, _, %{entries: entries} = state) do
    case Enum.find(entries, & &1.ready) do
      nil ->
        reply(:miss, state)

      entry ->
        entries = [%{entry | ready: false} | List.delete(entries, entry)]
        reply({:ok, entry.token, entry.conn}, %{state | entries: entries})
    end
  end

  def handle_call({:take, token}, {owner, _}, %{entries: entries} = state) do
    case Enum.find(entries, &(&1.token == token)) do
      nil ->
        reply(:miss, state)

      entry ->
        Process.cancel_timer(entry.timer)

        result =
          case HTTP.controlling_process(entry.conn, owner) do
            {:ok, _} -> :ok
            _ -> discard(entry.conn)
          end

        reply(result, %{state | entries: List.delete(entries, entry)})
    end
  end

  def handle_call(:purge, _, state), do: {:stop, :normal, :ok, state}

  def handle_call({:ready, token}, _, %{entries: entries} = state) do
    entries =
      Enum.map(entries, fn entry ->
        if entry.token == token, do: %{entry | ready: true}, else: entry
      end)

    reply(:ok, %{state | entries: entries})
  end

  @impl true
  def handle_info({:expire, token}, %{entries: entries} = state) do
    {expired, remaining} = Enum.split_with(entries, &(&1.token == token))
    Enum.each(expired, &HTTP.close(&1.conn))

    if remaining == [],
      do: {:stop, :normal, %{state | entries: []}},
      else: noreply(%{state | entries: remaining})
  end

  def handle_info(:timeout, %{entries: []} = state), do: {:stop, :normal, state}
  def handle_info(_message, state), do: noreply(state)

  defp reply(result, %{entries: []} = state), do: {:reply, result, state, state.idle}
  defp reply(result, state), do: {:reply, result, state}
  defp noreply(%{entries: []} = state), do: {:noreply, state, state.idle}
  defp noreply(state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %{entries: entries}) do
    Enum.each(entries, &HTTP.close(&1.conn))
  end
end
