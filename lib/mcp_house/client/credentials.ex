defmodule McpHouse.Client.Credentials do
  @moduledoc false

  alias McpHouse.Client.{Deadline, OAuth}

  @reserved ~w(accept accept-encoding connection content-encoding content-length content-type expect
               host keep-alive last-event-id proxy-authenticate proxy-authorization proxy-connection
               te trailer transfer-encoding upgrade mcp-method mcp-name mcp-protocol-version mcp-session-id)
  @max_headers 64

  def new(opts) do
    fields = [:headers, :request_headers, :cleanup_headers, :prepare_request, :header_max_bytes]

    bounded? =
      Keyword.has_key?(opts, :limits) or not is_nil(opts[:network_policy]) or
        opts[:request_headers_phase] == :before_dns

    managed? =
      Enum.any?(fields, &Keyword.has_key?(opts, &1)) or not is_nil(opts[:admit]) or
        (bounded? and not is_nil(opts[:bearer_token]))

    %{
      managed: managed?,
      bounded: bounded?,
      static: Keyword.get(opts, :headers, []),
      provider: opts[:request_headers],
      headers_phase: Keyword.get(opts, :request_headers_phase, :after_dns),
      prepare_request: opts[:prepare_request],
      cleanup: opts[:cleanup_headers],
      max_bytes: Keyword.get(opts, :header_max_bytes, 8192)
    }
  end

  def headers(config, _bearer, %{purpose: :cleanup} = context, wire, deadline)
      when config.managed or is_map_key(context, :cleanup_context) do
    with {:ok, headers} <- cleanup_headers(config.cleanup, context, deadline),
         :ok <- secure_headers(headers, context.endpoint) do
      validate(headers, wire, config.max_bytes)
    end
  end

  def headers(%{managed: false} = config, bearer, context, wire, deadline) do
    with {:ok, headers} <- bearer_headers(config, bearer, context.endpoint, deadline),
         do: {:ok, wire ++ headers}
  end

  def headers(config, bearer, context, wire, deadline) do
    with :ok <- secure_provider(config, bearer, context.endpoint),
         {:ok, static} <- validate(config.static, [], config.max_bytes),
         {:ok, bearer_headers} <- bearer_headers(config, bearer, context.endpoint, deadline),
         {:ok, provided} <- provider_headers(config.provider, context, deadline) do
      validate(static ++ bearer_headers ++ provided, wire, config.max_bytes)
    end
  end

  defp bearer_headers(%{bounded: true}, bearer, endpoint, deadline) when is_function(bearer, 0) do
    Deadline.run(
      deadline,
      fn -> bearer_headers(bearer, endpoint) end,
      {:error, :credentials_failed}
    )
  end

  defp bearer_headers(_config, bearer, endpoint, _deadline), do: bearer_headers(bearer, endpoint)

  defp secure_provider(%{static: [], provider: nil}, nil, _endpoint), do: :ok
  defp secure_provider(_config, _bearer, endpoint), do: secure_headers(:configured, endpoint)

  defp secure_headers([], _endpoint), do: :ok

  defp secure_headers(_headers, endpoint) do
    if OAuth.secure_endpoint?(endpoint), do: :ok, else: {:error, :insecure_authorization_endpoint}
  end

  defp provider_headers(nil, _context, _deadline), do: {:ok, []}

  defp provider_headers(provider, context, deadline) do
    invoke(provider, context, deadline, :credentials_failed, :credentials_denied)
  end

  defp cleanup_headers(nil, _context, _deadline), do: {:error, :cleanup_grant_required}

  defp cleanup_headers(provider, context, deadline) do
    invoke(provider, context, deadline, :cleanup_failed, :cleanup_denied)
  end

  defp invoke(provider, context, deadline, failure, denied) when is_function(provider, 1) do
    Deadline.run(deadline, fn -> call_provider(provider, context, failure, denied) end, {
      :error,
      failure
    })
  end

  defp invoke(_provider, _context, _deadline, failure, _denied), do: {:error, failure}

  defp call_provider(provider, context, failure, denied) do
    case provider.(context) do
      {:ok, headers} when is_list(headers) -> {:ok, headers}
      {:error, reason} when is_atom(reason) -> {:error, {denied, reason}}
      _ -> {:error, failure}
    end
  rescue
    _error -> {:error, failure}
  catch
    _kind, _reason -> {:error, failure}
  end

  defp bearer_headers(nil, _endpoint), do: {:ok, []}

  defp bearer_headers(token, endpoint) do
    with :ok <- secure_headers(:bearer, endpoint) do
      value = if is_function(token, 0), do: token.(), else: token
      encode_bearer(value)
    end
  rescue
    _error -> {:error, :credentials_failed}
  catch
    _kind, _reason -> {:error, :credentials_failed}
  end

  defp encode_bearer(value) when is_binary(value) do
    if Regex.match?(~r/\A[A-Za-z0-9._~+\/-]+=*\z/, value),
      do: {:ok, [{"authorization", "Bearer " <> value}]},
      else: {:error, :invalid_bearer_token}
  end

  defp encode_bearer(_value), do: {:error, :invalid_bearer_token}

  defp validate(headers, wire, max_bytes)
       when is_list(headers) and length(headers) <= @max_headers and
              is_integer(max_bytes) and max_bytes > 0 do
    names = MapSet.new(wire, fn {name, _value} -> String.downcase(name, :ascii) end)

    case Enum.reduce_while(headers, {Enum.reverse(wire), names, max_bytes}, &add_header/2) do
      {headers, _names, _remaining} -> {:ok, Enum.reverse(headers)}
      :invalid -> {:error, :invalid_credential_headers}
    end
  end

  defp validate(_headers, _wire, _max_bytes), do: {:error, :invalid_credential_headers}

  defp add_header({name, value}, {headers, names, remaining})
       when is_binary(name) and is_binary(value) do
    size = byte_size(name) + byte_size(value) + 4
    normalized = String.downcase(name, :ascii)

    if size <= remaining and valid_header?(name, normalized, value, names) do
      {:cont, {[{normalized, value} | headers], MapSet.put(names, normalized), remaining - size}}
    else
      {:halt, :invalid}
    end
  end

  defp add_header(_header, _acc), do: {:halt, :invalid}

  defp valid_header?(name, normalized, value, names) do
    normalized not in @reserved and not String.starts_with?(normalized, "mcp-param-") and
      not MapSet.member?(names, normalized) and
      Regex.match?(~r/\A[!#$%&'*+.^_`|~0-9A-Za-z-]+\z/, name) and
      Regex.match?(~r/\A[\x09\x20-\x7e]*\z/, value)
  end
end
