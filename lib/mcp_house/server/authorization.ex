defmodule McpHouse.Server.Authorization do
  @moduledoc """
  Protects an MCP HTTP pipeline with a host-supplied bearer-token verifier.

  Route both the MCP mount and its path-specific
  `/.well-known/oauth-protected-resource` endpoint through this Plug.
  The metadata GET is public. Every other request in the pipeline requires
  a credential. Use the externally visible resource URL and trusted issuer URLs.

  The `:verify` callback receives the token and connection. The host checks
  issuer, audience, expiry and permissions and returns `{:ok, principal}`,
  `:invalid_token` or `{:insufficient_scope, required_scopes}`. A verified
  principal is available in `conn.assigns.mcp_principal` for tool handlers
  and session binding. Supply `:scopes_supported` to advertise available scopes.
  """

  @behaviour Plug
  import Plug.Conn

  @well_known "/.well-known/oauth-protected-resource"

  @doc """
  Builds the Plug configuration from the public resource URL and verifier.

      iex> opts = McpHouse.Server.Authorization.init(resource: "https://mcp.example/mcp", authorization_servers: ["https://auth.example"], verify: fn _, _ -> :invalid_token end)
      iex> req = Plug.Test.conn(:get, "/.well-known/oauth-protected-resource/mcp")
      iex> McpHouse.Server.Authorization.call(req, opts).status
      200
  """
  @impl true
  def init(opts) do
    resource = Keyword.fetch!(opts, :resource)
    uri = endpoint!(resource)
    issuers = Keyword.fetch!(opts, :authorization_servers)
    verify = Keyword.fetch!(opts, :verify)

    unless is_list(issuers) and issuers != [] and is_function(verify, 2),
      do: raise(ArgumentError, "expected authorization servers and a two-argument verifier")

    Enum.each(issuers, &endpoint!/1)
    path = @well_known <> if(uri.path in [nil, "/"], do: "", else: uri.path)
    url = URI.to_string(%{uri | path: path})

    metadata = %{
      resource: resource,
      authorization_servers: issuers,
      bearer_methods_supported: ["header"]
    }

    metadata =
      case Keyword.fetch(opts, :scopes_supported) do
        {:ok, scopes} -> Map.put(metadata, :scopes_supported, scopes!(scopes))
        :error -> metadata
      end

    %{
      path: path,
      metadata: Jason.encode!(metadata),
      challenge: ~s(Bearer resource_metadata="#{url}"),
      verify: verify
    }
  end

  @doc """
  Serves metadata, assigns the verified principal, or halts with a Bearer challenge.

      iex> opts = McpHouse.Server.Authorization.init(resource: "https://mcp.example/", authorization_servers: ["https://auth.example"], verify: fn _, _ -> :invalid_token end)
      iex> McpHouse.Server.Authorization.call(Plug.Test.conn(:post, "/"), opts).status
      401
  """
  @impl true
  def call(%{method: "GET", request_path: path} = conn, %{path: path} = opts) do
    conn |> put_resp_content_type("application/json") |> send_resp(200, opts.metadata) |> halt()
  end

  def call(conn, opts) do
    case get_req_header(conn, "authorization") do
      [] -> reject(conn, 401, opts.challenge)
      [header] -> authenticate(conn, header, opts)
      _ -> malformed(conn, opts)
    end
  end

  defp authenticate(conn, header, opts) do
    case Regex.run(~r/\A([^ \t]+)(?: +(.+))?\z/, header, capture: :all_but_first) do
      [scheme, token] ->
        if String.downcase(scheme, :ascii) == "bearer",
          do: verify_token(conn, token, opts),
          else: reject(conn, 401, opts.challenge)

      [scheme] ->
        if String.downcase(scheme, :ascii) == "bearer",
          do: malformed(conn, opts),
          else: reject(conn, 401, opts.challenge)

      _ ->
        malformed(conn, opts)
    end
  end

  defp verify_token(conn, token, opts) do
    with true <- Regex.match?(~r/\A[A-Za-z0-9._~+\/-]+=*\z/, token),
         {:ok, principal} when not is_nil(principal) <- opts.verify.(token, conn) do
      assign(conn, :mcp_principal, principal)
    else
      false ->
        malformed(conn, opts)

      {:insufficient_scope, scopes} ->
        challenge = opts.challenge <> ~s(, error="insufficient_scope")

        scope =
          if scopes != [] and valid_scopes?(scopes),
            do: ~s(, scope="#{Enum.join(scopes, " ")}"),
            else: ""

        reject(conn, 403, challenge <> scope)

      _ ->
        invalid(conn, opts)
    end
  end

  defp malformed(conn, opts),
    do: reject(conn, 400, opts.challenge <> ~s(, error="invalid_request"))

  defp invalid(conn, opts), do: reject(conn, 401, opts.challenge <> ~s(, error="invalid_token"))

  defp reject(conn, status, challenge) do
    conn |> put_resp_header("www-authenticate", challenge) |> send_resp(status, "") |> halt()
  end

  defp scopes!(scopes) do
    if valid_scopes?(scopes), do: scopes, else: raise(ArgumentError, "invalid OAuth scope")
  end

  defp valid_scopes?(scopes) do
    is_list(scopes) and
      Enum.all?(scopes, &(is_binary(&1) and Regex.match?(~r/\A[\x21\x23-\x5B\x5D-\x7E]+\z/, &1)))
  end

  defp endpoint!(url) do
    uri = URI.new!(url)

    secure =
      uri.scheme == "https" or
        (uri.scheme == "http" and uri.host in ["localhost", "127.0.0.1", "::1"])

    unless secure and uri.host not in [nil, ""] and is_nil(uri.userinfo) and is_nil(uri.fragment) and
             is_nil(uri.query),
           do:
             raise(ArgumentError, "expected an absolute HTTPS endpoint or loopback HTTP endpoint")

    uri
  end
end
