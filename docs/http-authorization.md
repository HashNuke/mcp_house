# HTTP authorization cookbook

Use this flow when a user connects your application to a protected MCP server. McpHouse discovers OAuth metadata, creates a PKCE transaction, checks the callback, and exchanges the code. Your application decides how to present the authorization URL, handles the redirect, and stores the credentials. The same helpers work from a Phoenix controller or a desktop application with a registered loopback HTTP callback such as `http://127.0.0.1:4000/callback`.

The examples use a public OAuth client registered with the issuer. `MyApp.Pending` and `MyApp.Grants` stand for storage functions you implement. In the examples, `owner` identifies the authenticated user and tenant, and `session` identifies the browser session that started consent.

## Start consent

Read the resource, trusted issuer, client ID, and registered redirect URI from your application's connection configuration. Use the same network policy for discovery and subsequent MCP requests. Here, `network_policy: []` selects the library's public-network policy.

```elixir
alias McpHouse.Client.OAuth

with {:ok, oauth} <- OAuth.discover(resource, issuer: issuer, network_policy: []),
     {:ok, url, transaction} <-
       OAuth.begin_authorization(oauth, client_id: client_id, redirect_uri: redirect_uri),
     :ok <- MyApp.Pending.put(owner, session, transaction.state, transaction) do
  {:ok, url}
end
```

Return the URL to your UI or redirect the user's browser there. The issuer presents consent. To request specific permissions, pass a space-delimited string such as `scope: "tools:read tools:write"` to `begin_authorization/2`. Omitting `:scope` uses the discovered scope.

Keep the transaction server-side with a short expiry. It contains the private PKCE verifier. Keying it by owner, session, and state allows two consent attempts in separate tabs to complete independently.

## Finish the callback

Read the query parameters as a string-keyed map. Have `Pending.take/3` atomically consume a matching, unexpired transaction. A missing, expired, or previously used state ends the attempt. Handle an issuer's denial after matching the state and before exchanging a code.

```elixir
with %{"state" => state} when is_binary(state) <- params,
     {:ok, tx} <- MyApp.Pending.take(owner, session, state) do
  if Map.has_key?(params, "error") do
    {:error, :authorization_declined}
  else
    with {:ok, tokens} <- OAuth.exchange_code(tx, params) do
      key = {owner, tx.oauth.resource, tx.oauth.issuer, tx.client_id}
      MyApp.Grants.put(key, tokens)
    end
  end
else
  _ -> {:error, :invalid_oauth_callback}
end
```

Pass the original callback parameters, including `"iss"` when present. McpHouse checks state, validates the issuer when supplied, and requires it when the issuer advertised callback identification. It then sends the code and verifier to the token endpoint. Store the returned string-keyed token map in your credential store and keep secrets out of browser state and logs. A failed exchange returns `{:error, reason}`; start a fresh transaction if the user tries again.

## Use the current access token

When the caller already has a token, start here. Capture the grant key in a function that retrieves the current access token as a **string** on each request. The store must be accessible from worker processes for asynchronous calls and subscriptions.

```elixir
alias McpHouse.Client

token = fn -> MyApp.Grants.access_token!(key) end
Client.connect(resource, bearer_token: token, network_policy: [])
```

`connect/2` returns `{:ok, client}` or `{:error, reason}`. With a session-bearing connection and managed credentials, also pass `:cleanup_headers` if the host authorizes retirement requests. For example, a host callback can check the grant, load an approved access-token string, and return `{:ok, [{"authorization", "Bearer " <> saved_access_token}]}` for a session DELETE. See `McpHouse.Client.connect/2` for the callback context.

## Refresh on the caller's schedule

If your application already handles refresh, write the resulting access token to the same grant. The next request reads it through the token provider above. To perform the exchange with McpHouse, call `OAuth.refresh/3` explicitly. Supply discovery metadata for the same resource and issuer, the registered client ID, and the stored refresh token.

```elixir
MyApp.Grants.with_lock(key, fn ->
  with {:ok, %{"refresh_token" => current}} when is_binary(current) and current != "" <-
         MyApp.Grants.fetch(key),
       {:ok, issued} <- OAuth.refresh(oauth, client_id, current) do
    MyApp.Grants.replace(key, Map.put_new(issued, "refresh_token", current))
  else
    {:ok, _grant_without_refresh_token} -> {:error, :consent_required}
    {:error, reason} -> {:error, reason}
  end
end)
```

Here the host’s lock serializes refresh per grant across the read, exchange, and write. Save the new access token and any rotated refresh token atomically. When the issuer omits a replacement refresh token, the example retains the previous one. If the grant has no refresh token, offer a new consent flow. Token endpoint rejections return `{:error, {:oauth_token_http, status}}`. An HTTP 400 alone does not identify an expired or revoked grant. Treat a network failure during a tool call as an unknown outcome; a fresh token alone does not establish that the tool is safe to invoke again.

## Protect an MCP server you host

Route `/mcp` and `/.well-known/oauth-protected-resource/mcp` through a dedicated Plug pipeline. Run the authorization Plug before your module server. For example, a compiled pipeline can mount both Plugs in this order:

```elixir
defmodule MyApp.AuthorizedMCP do
  use Plug.Builder

  plug McpHouse.Server.Authorization,
    resource: "https://mcp.example/mcp",
    authorization_servers: ["https://auth.example"],
    scopes_supported: ["tools:read", "tools:write"],
    verify: &MyApp.Identity.verify_mcp_token/2

  plug MyApp.MCP
end
```

Your verifier receives the bearer token and the current `Plug.Conn`. Validate the token against your trusted issuer, resource audience, expiry, and operation permissions. Its return value controls the request.

| Verifier result | What the caller sees |
| --- | --- |
| `{:ok, principal}` | The request continues. Handlers receive `conn.assigns.mcp_principal`. |
| `:invalid_token` | HTTP 401 with a Bearer challenge and the resource metadata URL. |
| `{:insufficient_scope, ["tools:write"]}` | HTTP 403 with the required scope in the challenge. |

A client calling without a token also receives a 401 pointing to the public metadata document. For a session-bearing mount, configure the session principal callback to return a stable, nonempty string derived from the verified identity.

The repository exercises both sides with the official Python SDK. [Client consent and explicit refresh](https://github.com/HashNuke/mcp_house/blob/main/test/mcp_house/client_python_oauth_test.exs) · [Protected server and verifier](https://github.com/HashNuke/mcp_house/blob/main/test/mcp_house/server_authorization_test.exs)
