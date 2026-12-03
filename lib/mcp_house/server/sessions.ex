defmodule McpHouse.Server.Sessions do
  @moduledoc false
  import Plug.Conn
  alias McpHouse.Server.Execution

  def config(nil, _hooks), do: nil

  def config(opts, hooks) do
    {adapter, ref} = Keyword.fetch!(opts, :store)
    principal = Keyword.fetch!(opts, :principal)
    namespace = Keyword.fetch!(opts, :namespace)

    unless is_atom(adapter) and is_binary(namespace) and namespace != "" and
             is_function(principal, 1),
           do: raise(ArgumentError, "sessions require a store, binary namespace and principal/1")

    %{
      adapter: adapter,
      hooks: hooks,
      timeout: Execution.timeout!(Keyword.get(opts, :store_timeout, 5000), :store_timeout),
      ref: ref,
      namespace: namespace,
      principal: principal,
      idle: duration!(opts, :idle_timeout, 1_800_000),
      lifetime: duration!(opts, :max_lifetime, 86_400_000)
    }
  end

  defp duration!(opts, key, default) do
    case Keyword.get(opts, key, default) do
      n when is_integer(n) and n > 0 -> n
      _ -> raise ArgumentError, "expected positive #{key} in milliseconds"
    end
  end

  def run(nil, :open, conn, _rev), do: {:ok, conn}

  def run(nil, _action, conn, _rev) do
    if get_req_header(conn, "mcp-session-id") == [], do: {:ok, conn}, else: {:error, 404}
  end

  def run(config, action, conn, rev) do
    result =
      with {:ok, owner} <- owner(config.principal, conn) do
        operate(config, action, owner, conn, rev)
      end

    outcome =
      case result do
        {:ok, _} -> :ok
        {:error, status} -> status
      end

    :telemetry.execute([:mcp_house, :server, :session], %{count: 1}, %{
      operation: action,
      outcome: outcome
    })

    result
  end

  defp owner(callback, conn) do
    case callback.(conn) do
      value when is_binary(value) and byte_size(value) > 0 -> {:ok, value}
      _ -> {:error, 401}
    end
  rescue
    _ -> {:error, 503}
  catch
    _, _ -> {:error, 503}
  end

  defp operate(c, :open, owner, conn, rev) do
    case invoke(c, :open, [c.ref, c.namespace, owner, rev, c.idle, c.lifetime]) do
      {:ok, id} when is_binary(id) ->
        if Regex.match?(~r/\A[!-~]+\z/, id),
          do: {:ok, put_resp_header(conn, "mcp-session-id", id)},
          else: {:error, 503}

      _ ->
        {:error, 503}
    end
  end

  defp operate(c, action, owner, conn, rev) do
    case get_req_header(conn, "mcp-session-id") do
      [id] when id != "" ->
        args = [c.ref, c.namespace, id, owner, rev]

        result =
          if action == :close,
            do: invoke(c, :close, args),
            else: invoke(c, :admit, args ++ [action])

        case result do
          :ok -> {:ok, conn}
          {:error, :not_found} -> {:error, 404}
          {:error, :wrong_revision} -> {:error, 400}
          _ -> {:error, 503}
        end

      _ ->
        {:error, 400}
    end
  end

  defp invoke(%{timeout: :infinity, adapter: adapter}, fun, args), do: call(adapter, fun, args)

  defp invoke(%{adapter: adapter, timeout: ms, hooks: hooks}, fun, args) do
    deadline = System.monotonic_time(:millisecond) + ms

    if hooks == [] and Code.ensure_loaded?(adapter) and
         function_exported?(adapter, fun, length(args) + 1) do
      call(adapter, fun, args ++ [Execution.remaining(deadline)])
    else
      Execution.store_call(deadline, hooks, fn -> call(adapter, fun, args) end)
    end
  end

  defp call(adapter, fun, args) do
    apply(adapter, fun, args)
  rescue
    _ -> {:error, :unavailable}
  catch
    _, _ -> {:error, :unavailable}
  end
end
