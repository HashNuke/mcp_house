defmodule McpHouse.Client.NetworkPolicy do
  @moduledoc """
  Address policy for outbound HTTP connections. Use `public_address?/1` in a
  host-supplied `:allow_address` callback to extend the default HTTPS policy
  with exceptions scoped to particular endpoint and address pairs.
  """

  import Bitwise

  @options [:resolver, :allow_endpoint, :allow_address, :allow_loopback_http, :cacerts]

  @doc false
  def targets(%URI{host: host}, nil), do: {:ok, [host], []}

  def targets(endpoint, opts), do: resolved_targets(endpoint, opts)

  @doc false
  def resolved_targets(endpoint, opts) do
    with {:ok, tls_opts} <- endpoint_options(endpoint, opts),
         {:ok, addresses} <- addresses(endpoint, opts) do
      {:ok, addresses, tls_opts}
    end
  end

  @doc """
  Checks the URI and its endpoint policy and returns the configured TLS options.
  The transport uses this check before invoking a host preflight or resolving addresses.

      iex> McpHouse.Client.NetworkPolicy.endpoint_options(URI.parse("http://example.test"), [])
      {:error, {:network_policy, :https_required}}
  """
  def endpoint_options(%URI{}, nil), do: {:ok, []}

  def endpoint_options(%URI{} = endpoint, opts) when is_list(opts) do
    with :ok <- validate_opts(opts),
         :ok <- allow_scheme(endpoint, opts),
         :ok <- allow_endpoint(endpoint, opts[:allow_endpoint]),
         {:ok, tls} <- tls_opts(opts) do
      {:ok, tls}
    else
      {:error, reason} -> {:error, {:network_policy, reason}}
    end
  end

  def endpoint_options(_endpoint, _opts), do: {:error, {:network_policy, :invalid_options}}

  @doc """
  Resolves an endpoint that has passed `endpoint_options/2` and applies its address policy.

      iex> uri = URI.parse("https://example.test")
      iex> McpHouse.Client.NetworkPolicy.addresses(uri, resolver: fn _ -> {:ok, [{10, 0, 0, 1}]} end)
      {:error, {:network_policy, :address_denied}}
  """
  def addresses(%URI{host: host}, nil), do: resolve(host, [])

  def addresses(%URI{host: host} = endpoint, opts) do
    with {:ok, addresses} <- resolve(host, opts),
         true <- Enum.all?(addresses, &allowed?(&1, endpoint, opts)) do
      {:ok, addresses}
    else
      false -> {:error, {:network_policy, :address_denied}}
      {:error, reason} -> {:error, {:network_policy, reason}}
    end
  end

  defp validate_opts(opts) do
    if Keyword.keyword?(opts) and
         match?({:ok, _}, Keyword.validate(opts, @options)) do
      :ok
    else
      {:error, :invalid_options}
    end
  end

  defp allow_scheme(%URI{scheme: "https"}, _opts), do: :ok

  defp allow_scheme(%URI{scheme: "http"}, opts) do
    if opts[:allow_loopback_http] == true, do: :ok, else: {:error, :https_required}
  end

  defp allow_endpoint(_endpoint, nil), do: :ok

  defp allow_endpoint(endpoint, policy) when is_function(policy, 1) do
    if policy.(endpoint) == true, do: :ok, else: {:error, :endpoint_denied}
  rescue
    _error -> {:error, :endpoint_denied}
  catch
    _kind, _reason -> {:error, :endpoint_denied}
  end

  defp allow_endpoint(_endpoint, _policy), do: {:error, :invalid_options}

  defp tls_opts(opts) do
    case Keyword.get(opts, :cacerts) do
      nil ->
        {:ok, []}

      certs when is_list(certs) and certs != [] ->
        if Enum.all?(certs, &is_binary/1),
          do: {:ok, [cacerts: certs]},
          else: {:error, :invalid_options}

      _ ->
        {:error, :invalid_options}
    end
  end

  defp resolve(host, opts) do
    resolver = Keyword.get(opts, :resolver, &default_resolver/1)

    case :inet.parse_address(String.to_charlist(host)) do
      {:ok, address} -> {:ok, [address]}
      {:error, _} -> resolve_host(resolver, host)
    end
  end

  defp resolve_host(resolver, host) when is_function(resolver, 1) do
    with {:ok, addresses} when is_list(addresses) and addresses != [] <- resolver.(host),
         true <- Enum.all?(addresses, &:inet.is_ip_address/1) do
      {:ok, Enum.uniq(addresses)}
    else
      _ -> {:error, :resolution_failed}
    end
  rescue
    _error -> {:error, :resolution_failed}
  catch
    _kind, _reason -> {:error, :resolution_failed}
  end

  defp resolve_host(_resolver, _host), do: {:error, :invalid_options}

  defp default_resolver(host) do
    hostname = String.to_charlist(host)

    addresses =
      Enum.flat_map([:inet, :inet6], fn family ->
        case :inet.getaddrs(hostname, family) do
          {:ok, addresses} -> addresses
          {:error, _} -> []
        end
      end)

    {:ok, addresses}
  end

  defp allowed?(address, %URI{scheme: "http"}, _opts), do: loopback?(address)

  defp allowed?(address, endpoint, opts) do
    case opts[:allow_address] do
      nil -> public_address?(address)
      allow when is_function(allow, 2) -> allow.(endpoint, address) == true
      _ -> false
    end
  rescue
    _error -> false
  catch
    _kind, _reason -> false
  end

  defp loopback?({127, _, _, _}), do: true
  defp loopback?({0, 0, 0, 0, 0, 0, 0, 1}), do: true
  defp loopback?(_address), do: false

  @doc """
  Returns whether an IP tuple passes the built-in public HTTPS address policy.

      iex> McpHouse.Client.NetworkPolicy.public_address?({93, 184, 215, 14})
      true
      iex> McpHouse.Client.NetworkPolicy.public_address?({10, 0, 0, 1})
      false
  """
  def public_address?(address), do: :inet.is_ip_address(address) and public?(address)

  defp public?({first, _, _, _}) when first in [0, 10, 127] or first >= 224, do: false
  defp public?({100, second, _, _}) when second in 64..127, do: false
  defp public?({169, 254, _, _}), do: false
  defp public?({172, second, _, _}) when second in 16..31, do: false
  defp public?({192, 0, third, _}) when third in [0, 2], do: false
  defp public?({192, 88, 99, _}), do: false
  defp public?({192, 168, _, _}), do: false
  defp public?({198, second, _, _}) when second in 18..19, do: false
  defp public?({198, 51, 100, _}), do: false
  defp public?({203, 0, 113, _}), do: false
  defp public?({_, _, _, _}), do: true
  defp public?({0x2001, second, _, _, _, _, _, _}) when second < 0x0200, do: false
  defp public?({0x2001, 0x0DB8, _, _, _, _, _, _}), do: false
  defp public?({0x2002, _, _, _, _, _, _, _}), do: false
  defp public?({first, _, _, _, _, _, _, _}) when (first &&& 0xFFF0) == 0x3FF0, do: false
  defp public?({first, _, _, _, _, _, _, _}), do: (first &&& 0xE000) == 0x2000
end
