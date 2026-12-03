defmodule McpHouse.ClientAuthorizationTest do
  use ExUnit.Case, async: true

  import Plug.Conn

  alias McpHouse.Client
  alias McpHouse.Client.OAuth

  test "uses the caller's token for each request and keeps it out of inspected clients" do
    url =
      endpoint(fn conn ->
        {:ok, body, conn} = read_body(conn)
        request = Jason.decode!(body)

        case request["method"] do
          "server/discover" ->
            assert get_req_header(conn, "authorization") == ["Bearer first-token"]
            reply(conn, request, %{"supportedVersions" => ["2026-07-28"]})

          "tools/list" ->
            assert get_req_header(conn, "authorization") == ["Bearer second-token"]
            reply(conn, request, %{"tools" => []})
        end
      end)

    Process.put(:mcp_token, "first-token")
    assert {:ok, client} = Client.connect(url, bearer_token: fn -> Process.get(:mcp_token) end)
    Process.put(:mcp_token, "second-token")
    assert {:ok, %{"tools" => []}} = Client.list_tools(client)

    static_url =
      endpoint(fn conn ->
        assert get_req_header(conn, "authorization") == ["Bearer static-token"]
        {:ok, body, conn} = read_body(conn)
        reply(conn, Jason.decode!(body), %{"supportedVersions" => ["2026-07-28"]})
      end)

    assert {:ok, static_client} = Client.connect(static_url, bearer_token: "static-token")
    refute inspect(static_client) =~ "static-token"
  end

  test "refuses unsafe token values and unencrypted non-loopback endpoints" do
    assert {:error, :invalid_bearer_token} =
             Client.connect("http://127.0.0.1:1/mcp", bearer_token: "a\r\nb")

    assert {:error, :insecure_authorization_endpoint} =
             Client.connect("http://example.test/mcp", bearer_token: "secret")
  end

  test "does not forward an authorization header across a redirect" do
    test_process = self()

    destination =
      endpoint(fn conn ->
        send(test_process, :forwarded)
        send_resp(conn, 418, "")
      end)

    origin =
      endpoint(fn conn ->
        assert get_req_header(conn, "authorization") == ["Bearer secret"]
        conn |> put_resp_header("location", destination) |> send_resp(307, "")
      end)

    assert {:error, {:http, 307}} = Client.connect(origin, bearer_token: "secret")
    refute_received :forwarded
  end

  test "discovers OAuth metadata and exchanges an issuer-bound PKCE code" do
    test_process = self()

    oauth_url =
      endpoint(fn conn ->
        origin = "http://127.0.0.1:#{conn.port}"
        issuer = origin <> "/issuer"
        resource = origin <> "/mcp"

        case {conn.method, conn.request_path} do
          {"POST", "/mcp"} ->
            {:ok, body, conn} = read_body(conn)
            meta = Jason.decode!(body)["params"]["_meta"]

            assert meta["io.modelcontextprotocol/clientInfo"]["version"] ==
                     to_string(Application.spec(:mcp_house, :vsn))

            challenge =
              ~s(Basic realm="example, ignored", Bearer resource_metadata="#{origin}/oauth-meta", Basic realm="next", scope="wrong")

            conn |> put_resp_header("www-authenticate", challenge) |> send_resp(401, "")

          {"GET", "/oauth-meta"} ->
            json(conn, %{
              "resource" => resource,
              "authorization_servers" => [issuer],
              "scopes_supported" => ["read"]
            })

          {"GET", path}
          when path in [
                 "/.well-known/oauth-authorization-server/issuer",
                 "/.well-known/openid-configuration/issuer"
               ] ->
            send_resp(conn, 404, "")

          {"GET", "/issuer/.well-known/openid-configuration"} ->
            json(conn, %{
              "issuer" => issuer,
              "authorization_endpoint" => origin <> "/authorize",
              "token_endpoint" => origin <> "/token",
              "code_challenge_methods_supported" => ["S256"],
              "authorization_response_iss_parameter_supported" => true
            })

          {"POST", "/token"} ->
            {:ok, body, conn} = read_body(conn)
            form = URI.decode_query(body)
            assert form["resource"] == resource
            assert form["client_id"] == "client"
            send(test_process, {:token_request, form})

            json(conn, %{
              "token_type" => "Bearer",
              "access_token" => "issued",
              "refresh_token" => "renew"
            })
        end
      end)

    issuer = String.replace_suffix(oauth_url, "/mcp", "/issuer")
    assert {:ok, oauth} = OAuth.discover(oauth_url, issuer: issuer)

    assert {:ok, url, transaction} =
             OAuth.begin_authorization(oauth,
               client_id: "client",
               redirect_uri: "http://127.0.0.1:4000/callback"
             )

    query = url |> URI.parse() |> Map.fetch!(:query) |> URI.decode_query()
    assert query["code_challenge_method"] == "S256"
    assert query["scope"] == "read"
    assert query["resource"] == oauth_url

    assert {:error, :invalid_oauth_callback} =
             OAuth.exchange_code(transaction, %{
               "state" => "wrong",
               "iss" => issuer,
               "code" => "one"
             })

    refute_received {:token_request, _}

    assert {:ok, %{"access_token" => "issued"}} =
             OAuth.exchange_code(transaction, %{
               "state" => query["state"],
               "iss" => issuer,
               "code" => "one"
             })

    assert_receive {:token_request,
                    %{
                      "code_verifier" => verifier,
                      "grant_type" => "authorization_code",
                      "code" => "one"
                    }}

    assert Base.url_encode64(:crypto.hash(:sha256, verifier), padding: false) ==
             query["code_challenge"]

    assert {:ok, %{"access_token" => "issued"}} = OAuth.refresh(oauth, "client", "renew")

    assert_receive {:token_request,
                    %{"grant_type" => "refresh_token", "refresh_token" => "renew"}}
  end

  test "accepts a root audience discovered via root metadata and rejects sibling and foreign resources" do
    for {advertised_path, expected} <- [
          {"/", :ok},
          {"/scop", :oauth_resource_mismatch},
          {"http://127.0.0.1:1/scope", :oauth_resource_mismatch}
        ] do
      base =
        endpoint(fn conn ->
          origin = "http://127.0.0.1:#{conn.port}"

          case {conn.method, conn.request_path} do
            {"POST", "/scope/mcp"} ->
              send_resp(conn, 401, "")

            {"GET", "/.well-known/oauth-protected-resource/scope/mcp"} ->
              send_resp(conn, 404, "")

            {"GET", "/.well-known/oauth-protected-resource"} ->
              advertised =
                if String.starts_with?(advertised_path, "/"),
                  do: origin <> advertised_path,
                  else: advertised_path

              json(conn, %{"resource" => advertised, "authorization_servers" => [origin]})

            {"GET", "/.well-known/oauth-authorization-server"} ->
              json(conn, %{
                "issuer" => origin,
                "authorization_endpoint" => origin <> "/authorize",
                "token_endpoint" => origin <> "/token",
                "code_challenge_methods_supported" => ["S256"]
              })
          end
        end)

      issuer = String.replace_suffix(base, "/mcp", "")
      result = OAuth.discover(issuer <> "/scope/mcp", issuer: issuer)

      if expected == :ok do
        assert {:ok, oauth} = result
        assert oauth.resource == issuer <> "/"
      else
        assert {:error, ^expected} = result
      end
    end
  end

  defp json(conn, result) do
    put_resp_content_type(conn, "application/json") |> send_resp(200, Jason.encode!(result))
  end

  defp endpoint(handler) do
    plug = fn conn, _opts -> handler.(conn) end

    server =
      start_supervised!({Bandit, plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false})

    {:ok, {{127, 0, 0, 1}, port}} = ThousandIsland.listener_info(server)
    "http://127.0.0.1:#{port}/mcp"
  end

  defp reply(conn, request, result) do
    body = Jason.encode!(%{"jsonrpc" => "2.0", "id" => request["id"], "result" => result})
    conn |> put_resp_content_type("application/json") |> send_resp(200, body)
  end
end
