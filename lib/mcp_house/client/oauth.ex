defmodule McpHouse.Client.OAuth do
  @moduledoc """
  OAuth discovery and authorization-code flow for an HTTP MCP resource.

  Call `discover/2` with the MCP endpoint and a trusted issuer. Use
  `begin_authorization/2` to build the browser URL, keep the returned
  transaction for the callback, and pass the callback parameters to
  `exchange_code/2`. The host supplies the registered client ID and redirect
  URI, presents the consent flow, and owns token storage. Pass the resulting
  access token to `McpHouse.Client.connect/2` as `:bearer_token`.
  """

  alias McpHouse.Client.{Deadline, HTTP, Limits}

  @package_version Mix.Project.config()[:version]

  @derive {Inspect, only: [:resource, :issuer]}
  defstruct [
    :resource,
    :issuer,
    :authorize,
    :token,
    :scope,
    :require_issuer,
    :timeout,
    :network_policy,
    :limits
  ]

  defmodule Transaction do
    @moduledoc """
    Pending authorization state returned by
    `McpHouse.Client.OAuth.begin_authorization/2`.

    Keep the transaction on the host until the matching browser callback.
    Pass it back to `McpHouse.Client.OAuth.exchange_code/2` to validate the
    callback and perform the token exchange.
    """
    @derive {Inspect, only: [:oauth]}
    defstruct [:oauth, :client_id, :redirect_uri, :verifier, :state]
  end

  @doc """
  Discovers metadata for a protected MCP URL and a caller-selected issuer.

  Supply the trusted issuer URL in `:issuer`. Discovery checks that the
  protected resource lists that issuer and that its metadata supports
  PKCE with `S256`. Returns `{:ok, oauth}` or `{:error, reason}`.

  Pass the same `:network_policy` used by `McpHouse.Client.connect/2` to
  validate destinations for discovery, token exchange, and refresh.
  Supply `:limits` to bound setup and request and response sizes.

      iex> McpHouse.Client.OAuth.discover("https://mcp.example/mcp", issuer: "http://auth.example")
      {:error, :invalid_oauth_url}
  """
  def discover(resource, opts) when is_binary(resource) do
    timeout = Keyword.get(opts, :timeout, 30_000)

    with {:ok, limits} <- Limits.new(Keyword.get(opts, :limits, []), timeout),
         transport =
           transport(
             timeout,
             limits,
             Keyword.get(opts, :network_policy),
             Limits.setup_timeout(limits, timeout)
           ),
         {:ok, endpoint} <- secure_uri(resource),
         {:ok, issuer} <- secure_uri(Keyword.get(opts, :issuer)),
         {:ok, challenge} <- challenge(endpoint, transport),
         {:ok, metadata} <- protected_metadata(endpoint, challenge, transport),
         :ok <- verify_issuer(metadata, Keyword.fetch!(opts, :issuer)),
         {:ok, oauth} <- authorization_metadata(issuer, Keyword.fetch!(opts, :issuer), transport) do
      scope = challenge_field(challenge, "scope") || metadata_scope(metadata)
      {:ok, %{oauth | resource: metadata["resource"], scope: scope}}
    end
  end

  @doc """
  Builds a browser authorization URL and a transaction for the callback.

  Pass a nonempty `:client_id` and the registered `:redirect_uri`. If
  `:scope` is omitted, the resource's discovered scope is used. Returns
  `{:ok, url, transaction}`. Redirect the user to the URL and keep the
  transaction on the host.

  The example supplies metadata directly so it can run locally.

      iex> oauth = %McpHouse.Client.OAuth{
      ...>   resource: "https://mcp.example/mcp",
      ...>   authorize: URI.new!("https://auth.example/authorize")
      ...> }
      iex> {:ok, url, transaction} = McpHouse.Client.OAuth.begin_authorization(oauth,
      ...>   client_id: "example", redirect_uri: "https://app.example/callback")
      iex> params = url |> URI.parse() |> Map.fetch!(:query) |> URI.decode_query()
      iex> {params["client_id"], params["code_challenge_method"], params["resource"]}
      {"example", "S256", "https://mcp.example/mcp"}
      iex> McpHouse.Client.OAuth.exchange_code(transaction, %{"code" => "example"})
      {:error, :invalid_oauth_callback}
  """
  def begin_authorization(%__MODULE__{} = oauth, opts) do
    with client_id when is_binary(client_id) and client_id != "" <- Keyword.get(opts, :client_id),
         redirect when is_binary(redirect) <- Keyword.get(opts, :redirect_uri),
         {:ok, _redirect} <- secure_uri(redirect) do
      transaction = %Transaction{
        oauth: oauth,
        client_id: client_id,
        redirect_uri: redirect,
        state: random_value(),
        verifier: random_value()
      }

      params = %{
        "response_type" => "code",
        "client_id" => client_id,
        "redirect_uri" => redirect,
        "state" => transaction.state,
        "code_challenge" => :sha256 |> :crypto.hash(transaction.verifier) |> base64(),
        "code_challenge_method" => "S256",
        "resource" => oauth.resource
      }

      scope = Keyword.get(opts, :scope, oauth.scope)
      params = if is_binary(scope), do: Map.put(params, "scope", scope), else: params

      {:ok, oauth.authorize |> URI.append_query(URI.encode_query(params)) |> URI.to_string(),
       transaction}
    else
      _ -> {:error, :invalid_oauth_client}
    end
  end

  @doc """
  Exchanges an authorization code after validating the browser callback.

  Pass the transaction returned by `begin_authorization/2` and a map with
  string keys `"state"` and `"code"`. Include the actual `"iss"` callback
  parameter when supplied. An issuer that advertises issuer identification
  requires this parameter. Returns `{:ok, tokens}` with an `"access_token"`
  or `{:error, reason}`.
  """
  def exchange_code(%Transaction{} = transaction, callback) when is_map(callback) do
    case callback do
      %{"state" => state, "code" => code}
      when is_binary(state) and is_binary(code) and code != "" ->
        if Plug.Crypto.secure_compare(state, transaction.state) and
             valid_callback_issuer?(transaction.oauth, callback["iss"]) do
          token_request(transaction.oauth, transaction.client_id, %{
            "grant_type" => "authorization_code",
            "code" => code,
            "redirect_uri" => transaction.redirect_uri,
            "code_verifier" => transaction.verifier
          })
        else
          {:error, :invalid_oauth_callback}
        end

      _ ->
        {:error, :invalid_oauth_callback}
    end
  end

  @doc """
  Requests a new access token from the discovered token endpoint.

  Pass the same OAuth client ID and the refresh token stored by the host.
  Returns `{:ok, tokens}` on success. Use a replacement refresh token when
  the issuer includes one in the returned map.
  """
  def refresh(%__MODULE__{} = oauth, client_id, refresh_token)
      when is_binary(client_id) and is_binary(refresh_token) do
    token_request(oauth, client_id, %{
      "grant_type" => "refresh_token",
      "refresh_token" => refresh_token
    })
  end

  defp valid_callback_issuer?(oauth, nil), do: not oauth.require_issuer
  defp valid_callback_issuer?(oauth, issuer), do: issuer == oauth.issuer

  defp token_request(oauth, client_id, params) do
    form =
      params
      |> Map.merge(%{"client_id" => client_id, "resource" => oauth.resource})
      |> URI.encode_query()

    headers = [
      {"content-type", "application/x-www-form-urlencoded"},
      {"accept", "application/json"}
    ]

    transport =
      transport(oauth.timeout, oauth.limits || %Limits{}, oauth.network_policy, oauth.timeout)

    case exchange(oauth.token, "POST", headers, form, :document, transport) do
      {:ok, 200, _headers, body} -> decode_tokens(body)
      {:ok, status, _headers, _body} -> {:error, {:oauth_token_http, status}}
      error -> error
    end
  end

  defp decode_tokens(body) do
    with {:ok, %{"token_type" => type, "access_token" => token} = credentials} <-
           Jason.decode(body),
         true <- is_binary(type) and String.downcase(type) == "bearer",
         true <- is_binary(token) and token != "" do
      {:ok, credentials}
    else
      _ -> {:error, :invalid_oauth_token}
    end
  end

  defp challenge(endpoint, transport) do
    version = "2026-07-28"

    headers = [
      {"accept", "application/json, text/event-stream"},
      {"content-type", "application/json"},
      {"mcp-protocol-version", version},
      {"mcp-method", "server/discover"}
    ]

    body =
      Jason.encode!(%{
        "jsonrpc" => "2.0",
        "id" => 1,
        "method" => "server/discover",
        "params" => %{
          "_meta" => %{
            "io.modelcontextprotocol/protocolVersion" => version,
            "io.modelcontextprotocol/clientInfo" => %{
              "name" => "mcp_house",
              "version" => @package_version
            },
            "io.modelcontextprotocol/clientCapabilities" => %{}
          }
        }
      })

    case exchange(endpoint, "POST", headers, body, :headers_only, transport) do
      {:ok, status, headers} when status in [401, 403] ->
        {:ok, Enum.filter(headers, fn {name, _} -> name == "www-authenticate" end)}

      {:ok, _status, _headers} ->
        {:ok, []}

      error ->
        error
    end
  end

  defp protected_metadata(endpoint, challenge, transport) do
    path = if(endpoint.path in [nil, "/"], do: "", else: endpoint.path)
    well_known = "/.well-known/oauth-protected-resource"

    locations = [
      {%{endpoint | path: well_known <> path}, endpoint},
      {%{endpoint | path: well_known, query: nil}, %{endpoint | path: "/", query: nil}}
    ]

    with {:ok, locations} <-
           metadata_locations(
             challenge_field(challenge, "resource_metadata"),
             endpoint,
             locations
           ),
         {:ok, %{"resource" => resource} = metadata, expected} <-
           fetch_metadata(locations, transport),
         {:ok, audience} <- secure_uri(resource),
         true <- same_resource?(audience, expected) do
      {:ok, metadata}
    else
      {:ok, _metadata, _expected} -> {:error, :oauth_resource_mismatch}
      false -> {:error, :oauth_resource_mismatch}
      error -> error
    end
  end

  defp metadata_locations(nil, _endpoint, locations),
    do: {:ok, Enum.uniq_by(locations, &elem(&1, 0))}

  defp metadata_locations(challenge_url, endpoint, locations) do
    with {:ok, uri} <- secure_uri(challenge_url),
         :ok <- same_origin(uri, endpoint) do
      {:ok, Enum.uniq_by([{uri, endpoint} | locations], &elem(&1, 0))}
    end
  end

  defp same_resource?(left, right) do
    same_origin(left, right) == :ok and left.query == right.query and
      resource_path(left) == resource_path(right)
  end

  defp resource_path(uri), do: uri.path || "/"

  defp verify_issuer(%{"authorization_servers" => issuers}, expected) when is_list(issuers) do
    if expected in issuers, do: :ok, else: {:error, :oauth_issuer_mismatch}
  end

  defp verify_issuer(_metadata, _issuer), do: {:error, :oauth_issuer_mismatch}

  defp authorization_metadata(issuer, issuer_string, transport) do
    path = String.trim_trailing(issuer.path || "", "/")

    urls = [
      %{issuer | path: "/.well-known/oauth-authorization-server" <> path},
      %{issuer | path: "/.well-known/openid-configuration" <> path},
      %{issuer | path: path <> "/.well-known/openid-configuration"}
    ]

    candidates = Enum.map(urls, &{&1, issuer})

    with {:ok, %{"issuer" => ^issuer_string} = metadata, _expected} <-
           fetch_metadata(candidates, transport),
         {:ok, authorize} <- secure_uri(metadata["authorization_endpoint"]),
         {:ok, token} <- secure_uri(metadata["token_endpoint"]),
         :ok <- issuer_endpoint(authorize, issuer),
         :ok <- issuer_endpoint(token, issuer),
         true <-
           is_list(metadata["code_challenge_methods_supported"]) and
             "S256" in metadata["code_challenge_methods_supported"] do
      {:ok,
       %__MODULE__{
         issuer: issuer_string,
         authorize: authorize,
         token: token,
         timeout: transport.timeout,
         network_policy: transport.network_policy,
         limits: transport.limits,
         require_issuer: metadata["authorization_response_iss_parameter_supported"] == true
       }}
    else
      {:ok, _unbound, _expected} -> {:error, :oauth_issuer_mismatch}
      false -> {:error, :oauth_pkce_unavailable}
      error -> error
    end
  end

  defp fetch_metadata([], _transport), do: {:error, :oauth_metadata_unavailable}

  defp fetch_metadata([{endpoint, expected} | rest], transport) do
    headers = [{"accept", "application/json"}]

    case exchange(endpoint, "GET", headers, nil, :document, transport) do
      {:ok, 200, _headers, body} ->
        case Jason.decode(body) do
          {:ok, metadata} when is_map(metadata) -> {:ok, metadata, expected}
          _ -> {:error, :invalid_oauth_metadata}
        end

      {:ok, status, _headers, _body} when status in [404, 405] ->
        fetch_metadata(rest, transport)

      {:ok, status, _headers, _body} ->
        {:error, {:oauth_metadata_http, status}}

      error ->
        error
    end
  end

  defp transport(timeout, limits, network_policy, budget) do
    %{
      timeout: timeout,
      limits: limits,
      network_policy: network_policy,
      deadline: Deadline.from_timeout(budget)
    }
  end

  defp exchange(endpoint, method, headers, body, response, transport) do
    HTTP.exchange(endpoint, method, headers, body, response, transport.timeout,
      network_policy: transport.network_policy,
      limits: transport.limits,
      deadline: transport.deadline
    )
  end

  defp challenge_field(headers, field) do
    pattern = Regex.compile!("^" <> field <> ~S/\s*=\s*(?:"((?:\\.|[^"\\])*)"|([^\s,]+))$/, "i")

    Enum.find_value(headers, fn {_header, value} ->
      value
      |> bearer_parameters()
      |> Enum.find_value(&challenge_parameter(&1, pattern))
    end)
  end

  defp bearer_parameters(value) do
    ~r/(?:[^",]|"(?:\\.|[^"\\])*")+/
    |> Regex.scan(value)
    |> Enum.reduce({false, []}, fn [part], state ->
      collect_bearer(String.trim(part), state)
    end)
    |> elem(1)
    |> Enum.reverse()
  end

  defp collect_bearer(part, {bearer?, parameters}) do
    cond do
      Regex.match?(~r/\ABearer\s+[^=\s]/i, part) ->
        {true, [Regex.replace(~r/\ABearer\s+/i, part, "") | parameters]}

      Regex.match?(~r/\A[^=\s]+\s+[^=\s]/, part) ->
        {false, parameters}

      bearer? ->
        {true, [part | parameters]}

      true ->
        {false, parameters}
    end
  end

  defp challenge_parameter(parameter, pattern) do
    case Regex.run(pattern, parameter) do
      [_, "", unquoted] -> unquoted
      [_, quoted] -> Regex.replace(~r/\\(.)/, quoted, "\\1")
      _ -> nil
    end
  end

  defp metadata_scope(%{"scopes_supported" => scopes}) when is_list(scopes) do
    if Enum.all?(scopes, &is_binary/1), do: Enum.join(scopes, " ")
  end

  defp metadata_scope(_metadata), do: nil

  @doc false
  def secure_endpoint?(%URI{scheme: "https"}), do: true

  def secure_endpoint?(%URI{scheme: "http", host: host}) when host in ["127.0.0.1", "::1"],
    do: true

  def secure_endpoint?(_uri), do: false

  defp secure_uri(value) when is_binary(value) do
    with {:ok, %URI{host: host, userinfo: nil, fragment: nil} = uri}
         when is_binary(host) and host != "" <- URI.new(value),
         true <- secure_endpoint?(uri) do
      {:ok, uri}
    else
      _ -> {:error, :invalid_oauth_url}
    end
  end

  defp secure_uri(_value), do: {:error, :invalid_oauth_url}

  defp issuer_endpoint(%URI{scheme: "https"}, %URI{scheme: "https"}), do: :ok
  defp issuer_endpoint(endpoint, issuer), do: same_origin(endpoint, issuer)

  defp same_origin(%URI{scheme: scheme, host: host, port: port}, %URI{
         scheme: scheme,
         host: host,
         port: port
       }),
       do: :ok

  defp same_origin(_left, _right), do: {:error, :oauth_origin_mismatch}

  defp random_value, do: 32 |> :crypto.strong_rand_bytes() |> base64()
  defp base64(bytes), do: Base.url_encode64(bytes, padding: false)
end
