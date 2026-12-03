defmodule McpHouse.Client do
  @moduledoc """
  Discover and call MCP servers from an Elixir application.

  `connect/2` supports Streamable HTTP and legacy HTTP+SSE endpoints.
  It returns a client holding the negotiated capabilities and session. A client can
  be shared across processes when its callbacks can run there. Use
  `connect_stdio/3` for a local subprocess.

  Calls for resources, prompts, and completions return
  `{:error, {:unsupported_capability, capability}}` when the server does not
  advertise the required capability.

  ## List and call a tool

  This example uses Bandit to run a local `McpHouse.Server` on an ephemeral
  port. Run it in an environment with Bandit installed, such as this project's
  test environment. To talk to a running MCP server, pass its endpoint to
  `connect/2`.

      iex> echo = %{
      ...>   name: "echo",
      ...>   description: "Return the supplied text",
      ...>   input_schema: %{
      ...>     "type" => "object",
      ...>     "required" => ["text"],
      ...>     "properties" => %{"text" => %{"type" => "string"}}
      ...>   },
      ...>   handler: fn %{"text" => text}, _conn -> {:ok, text} end
      ...> }
      iex> opts = McpHouse.Server.init(name: "Example", version: "1.0", tools: [echo])
      iex> plug = fn conn, _opts -> McpHouse.Server.call(conn, opts) end
      iex> {:ok, listener} = Bandit.start_link(plug: plug, port: 0, ip: {127, 0, 0, 1}, startup_log: false)
      iex> {:ok, {_, port}} = ThousandIsland.listener_info(listener)
      iex> try do
      ...>   {:ok, client} = McpHouse.Client.connect("http://127.0.0.1:\#{port}/mcp")
      ...>   {:ok, %{"tools" => [tool]}} = McpHouse.Client.list_tools(client)
      ...>   {:ok, %{"content" => [%{"text" => text}]}} =
      ...>     McpHouse.Client.call_tool(client, tool, %{"text" => "hello"})
      ...>   operation = McpHouse.Client.start_tool_call(client, tool, %{"text" => "again"})
      ...>   {:ok, %{"content" => [%{"text" => later}]}} = McpHouse.Client.await(operation)
      ...>   :ok = McpHouse.Client.close(client)
      ...>   {tool["name"], text, later}
      ...> after
      ...>   Supervisor.stop(listener)
      ...> end
      {"echo", "hello", "again"}
  """

  require Logger

  alias McpHouse.Client.Credentials
  alias McpHouse.Client.Deadline
  alias McpHouse.Client.Elicitation
  alias McpHouse.Client.HTTP
  alias McpHouse.Client.LegacySSE
  alias McpHouse.Client.Limits
  alias McpHouse.Client.Operation
  alias McpHouse.Client.Stdio
  alias McpHouse.Client.Subscription
  alias McpHouse.Client.ToolHeaders

  @revision "2026-07-28"
  @http_handshakes ~w(2025-11-25 2025-06-18 2025-03-26)
  @handshakes @http_handshakes ++ ["2024-11-05"]
  @max_tool_pages 64
  @meta_prefix "io.modelcontextprotocol/"

  @package_version Mix.Project.config()[:version]

  @derive {Inspect, except: [:bearer_token, :credentials, :session_id, :message_endpoint]}
  @enforce_keys [:endpoint, :timeout, :client_info]
  defstruct [
    :endpoint,
    :legacy_stream,
    :message_endpoint,
    :timeout,
    :limits,
    :deadline,
    :client_info,
    :protocol_version,
    :server_info,
    :capabilities,
    :session_id,
    :bearer_token,
    :credentials,
    :network_policy,
    :request_id,
    :on_notification,
    :on_dispatched,
    :stream_options,
    :connection_ref,
    :on_elicitation,
    :input_max_rounds,
    :admit,
    :submission,
    :wire_attempt
  ]

  @doc """
  Discovers the server at an HTTP or HTTPS MCP endpoint and returns
  `{:ok, client}` or `{:error, reason}`. Pass the MCP endpoint path, such
  as `https://example.com/mcp`.

  Set `:timeout` to a positive number of milliseconds per operation (default
  30,000). Set `:client_info` to a map with string keys `"name"` and
  `"version"` to identify the host application.

  Pass a `:limits` keyword list to tune `:setup_timeout`, `:cleanup_timeout`,
  `:dns_timeout`, `:connect_timeout`, `:stream_handshake_timeout`,
  `:stream_idle_timeout`, `:request_bytes`, `:response_bytes`, `:sse_frame_bytes`,
  `:sse_stream_bytes`, and `:keepalive_timeout`. Each client retains up to eight
  idle HTTP connections per origin for 2,000 ms by default. `close/1` releases
  idle connections. Setup defaults to the operation timeout, cleanup
  to at most 5 seconds, and open subscription idle time to 60 seconds. Body
  limits default to 8 MiB per request, 16 MiB per response, 1 MiB per SSE frame,
  and 32 MiB across an SSE stream and its resumptions. Optional DNS, TCP/TLS
  connect and stream GET response-header limits are positive milliseconds.
  Each phase takes at most the remaining setup, request, cleanup or reconnect
  budget. The DNS limit covers target validation and resolution. A connect
  limit shares the remaining time among the candidate addresses. Expiry returns
  `{:error, :timeout}`, subject to submission classification on tool calls. A successful standalone GET
  switches to the stream idle timeout.

  The default `:protocol_version` is `:auto`, which probes 2026-07-28 first.
  Pass a revision string to require that revision. The three 2025 revisions
  start with an initialization POST. For `"2024-11-05"`, pass the SSE URL.
  The calling process owns its stream until it exits or calls `close/1`.

  For a protected HTTP endpoint, pass a token or zero-arity token provider
  as `:bearer_token`. A provider supplies the current token on each request.
  When using `:limits` or `:network_policy`, the bearer provider and stream
  callbacks run in worker processes within the active deadline.
  Supply static custom `:headers` or a unary `:request_headers` provider returning
  `{:ok, headers}` or `{:error, reason}`, where reason is an atom. The client
  validates header names and values and scopes them to the configured endpoint.
  To prepare ordinary credentials once per attempt before resolving the hostname,
  set `:request_headers_phase` to `:before_dns`. Endpoint policy runs first.
  With a network policy the default, `:after_dns`, first vets resolved addresses.
  Both modes enforce the configured address policy before dialing and run `:admit` before writing.
  Set `:header_max_bytes` to change the combined credential header limit (8192
  by default). The client accepts up to 64 fields and charges the byte lengths
  of name and value plus four bytes per field. For example, 32 fields with
  128-byte names and 8192-byte values need a budget of 266368 bytes. A bearer
  token of 8192 bytes alone needs 8216 bytes. Values accept printable ASCII
  and internal horizontal tabs. HTTP peers may trim edge whitespace or impose a
  smaller field limit. Hosts that require exact bytes should reject credentials
  with leading or trailing whitespace during import. Transport headers, MCP session/version/method/name,
  the `mcp-param-` family, and case-insensitive duplicates are reserved.
  Other extension names such as `mcp-example` can carry host credentials.
  A `:cleanup_headers` provider separately authorizes retirement
  requests with a complete set of existing headers. Use a saved snapshot in
  this provider so it can retire a session without renewing its credentials.
  Optionally supply `:prepare_request`, a unary, non-consuming check that returns
  `:ok` or `{:error, reason}` with an atom reason. It receives the same attempt
  context as `:admit` for every wire attempt after endpoint approval and before DNS or dialing,
  including on cancellation POSTs and resumed cleanup GETs. Denial returns
  `{:error, {:admission_denied, reason}}`. Keep any one-use claim in
  `:cleanup_headers`, which runs after connection establishment.
  When using scoped headers, admission, or a bounded bearer provider,
  retirement requires this grant.

  Pass a `:network_policy` keyword list to require verified HTTPS and public
  addresses. Inside that list, set `:allow_endpoint` to check the URI before
  resolution. An optional unary `:resolver` returns `{:ok, addresses}` with IPv4
  or IPv6 tuples. Every returned address must pass the policy before dialing.
  Supply an `:allow_address` callback of arity two (endpoint URI and address) to define
  the permitted HTTPS addresses. Use `McpHouse.Client.NetworkPolicy.public_address?/1`
  to compose the default with endpoint-specific exceptions. These callbacks run in a worker process
  within the request budget. The `:cacerts` option supplies trusted DER CA
  certificates. Set `:allow_loopback_http` to `true` for local test fixtures.

  Set `:on_elicitation` to a unary handler that accepts the server's request
  parameters and returns a map with an `"action"` of `"accept"`, `"decline"`,
  or `"cancel"`. Include `"content"` in an accepted form answer. Set `:input_max_rounds` to
  limit modern continuations (default 10).

  Set `:admit` to a function receiving the HTTP request context immediately
  before the write. Return `:ok` or `{:error, reason}`, where reason is an atom.
  The context includes `:endpoint`, `:http_method`, `:rpc_method`, `:session_id`,
  the monotonic `:deadline` in milliseconds, and `:purpose`
  (`:operation`, `:resume`, or `:cleanup`). The context flags resumed requests
  with `:resuming?`. Header and admission callbacks run in worker processes.
  Retirement uses `:cleanup_headers` for admission.

      iex> McpHouse.Client.connect("ftp://example.com/mcp")
      {:error, :invalid_endpoint}

      iex> McpHouse.Client.connect("https://mcp.example/mcp",
      ...>   network_policy: [allow_endpoint: fn uri -> uri.host == "internal.example" end])
      {:error, {:network_policy, :endpoint_denied}}
  """
  def connect(url, opts \\ []) when is_binary(url) do
    with :ok <- validate_headers_phase(opts),
         {:ok, endpoint} <- parse_endpoint(url),
         {:ok, limits} <-
           Limits.new(Keyword.get(opts, :limits, []), Keyword.get(opts, :timeout, 30_000)) do
      client = endpoint |> new_client(opts) |> Map.put(:limits, limits)
      client = with_deadline(client, Limits.setup_timeout(limits, client.timeout))

      with {:ok, connected} <-
             connect_revision(client, Keyword.get(opts, :protocol_version, :auto)) do
        {:ok, %{connected | deadline: nil}}
      end
    end
  end

  @doc """
  Launches an MCP server over stdio. The calling process owns its lifetime.

  Pass an executable path or an executable name on PATH and its arguments
  as a list of strings. The optional `:erlexec` dependency enables this
  transport. The result is `{:ok, client}` after protocol negotiation.
  Incoming lines are limited to 16 MiB including JSON framing and excluding the newline.
  Set `limits: [response_bytes: bytes]` to change this cap. Overflow closes the child
  and returns `{:error, {:size_limit, :response_bytes}}` to pending requests.
  See `connect/2` for protocol selection and timeout options.

      iex> McpHouse.Client.connect_stdio("")
      {:error, :stdio_executable_not_found}

      iex> McpHouse.Client.connect_stdio(System.find_executable("elixir"), [], limits: [response_bytes: 0])
      {:error, :invalid_limits}
  """
  def connect_stdio(executable, arguments \\ [], opts \\ [])
      when is_binary(executable) and is_list(arguments) do
    case System.find_executable(executable) do
      nil -> {:error, :stdio_executable_not_found}
      path -> start_stdio(path, arguments, opts)
    end
  end

  defp start_stdio(path, arguments, opts) do
    with {:ok, limits} <-
           Limits.new(Keyword.get(opts, :limits, []), Keyword.get(opts, :timeout, 30_000)),
         {:ok, transport} <- Stdio.start(path, arguments, limits.response_bytes) do
      client = %{new_client({:stdio, transport}, opts) | limits: limits}

      with {:ok, client} <- connect_revision(client, Keyword.get(opts, :protocol_version, :auto)),
           :ok <- install_stdio_handler(client, transport) do
        {:ok, client}
      else
        error ->
          Stdio.close(transport)
          error
      end
    end
  end

  defp install_stdio_handler(%{protocol_version: rev} = client, transport)
       when rev in @handshakes do
    Stdio.handle_peer_requests(
      transport,
      &Elicitation.encode_legacy_reply(&1, client.on_elicitation),
      rev
    )
  end

  defp install_stdio_handler(_client, _transport), do: :ok

  defp validate_headers_phase(opts) do
    if Keyword.get(opts, :request_headers_phase, :after_dns) in [:before_dns, :after_dns],
      do: :ok,
      else: {:error, :invalid_request_headers_phase}
  end

  defp new_client(endpoint, opts) do
    %__MODULE__{
      endpoint: endpoint,
      timeout: Keyword.get(opts, :timeout, 30_000),
      client_info:
        Keyword.get(opts, :client_info, %{
          "name" => "mcp_house",
          "version" => @package_version
        }),
      bearer_token: Keyword.get(opts, :bearer_token),
      credentials: Credentials.new(opts),
      network_policy: Keyword.get(opts, :network_policy),
      connection_ref: make_ref(),
      on_elicitation: Keyword.get(opts, :on_elicitation),
      input_max_rounds: Keyword.get(opts, :input_max_rounds, 10),
      admit: Keyword.get(opts, :admit)
    }
  end

  defp with_deadline(%{endpoint: %URI{}} = client, timeout),
    do: %{client | deadline: Deadline.from_timeout(timeout)}

  defp with_deadline(client, _timeout), do: client

  defp ensure_deadline(%{deadline: nil} = client), do: with_deadline(client, client.timeout)
  defp ensure_deadline(client), do: client

  @doc """
  Returns `{:ok, %{"tools" => tools}}` for one page of tools. If the result
  includes a `"nextCursor"`, pass it as `:cursor` to fetch the next page.
  On HTTP, pass a positive `:timeout` in milliseconds to bound this page.
  Each tool definition can be passed directly to `call_tool/4`.
  """
  def list_tools(%__MODULE__{} = client, opts \\ []) do
    with {:ok, client} <- operation_deadline(client, opts),
         {:ok, page} <- request(client, "tools/list", cursor_params(opts), [], %{}) do
      filter_tools(client, page)
    end
  end

  defp filter_tools(%{protocol_version: @revision}, %{"tools" => tools} = page)
       when is_list(tools),
       do: {:ok, %{page | "tools" => Enum.filter(tools, &valid_tool?/1)}}

  defp filter_tools(_client, page), do: {:ok, page}

  @doc """
  Returns `{:ok, page}` with one page of available resources under the
  `"resources"` key.

  Pass the previous result's `"nextCursor"` as `:cursor` to fetch another
  page. Requires the server's `"resources"` capability.
  """
  def list_resources(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "resources", "resources/list", cursor_params(opts))
  end

  @doc """
  Returns `{:ok, page}` with one page of URI templates under the
  `"resourceTemplates"` key.

  Pass the previous result's `"nextCursor"` as `:cursor` to fetch another
  page. Expand a template to a resource URI before passing it to
  `read_resource/2`.
  """
  def list_resource_templates(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "resources", "resources/templates/list", cursor_params(opts))
  end

  @doc """
  Reads a resource by its URI and returns `{:ok, result}` on success.

  The `"contents"` list can contain text entries with `"text"` or binary
  entries with a Base64-encoded `"blob"`. The URI is sent to the connected
  MCP server.
  """
  def read_resource(%__MODULE__{} = client, uri) when is_binary(uri) do
    feature_request(client, "resources", "resources/read", %{"uri" => uri}, uri)
  end

  @doc """
  Returns `{:ok, page}` with one page of prompt definitions under the
  `"prompts"` key.

  Pass the previous result's `"nextCursor"` as `:cursor` to fetch another
  page. Use `get_prompt/3` with a listed name to render it.
  """
  def list_prompts(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "prompts", "prompts/list", cursor_params(opts))
  end

  @doc """
  Renders a named prompt with a map of string arguments.

  Returns `{:ok, result}` with a `"messages"` list. Arguments
  default to an empty map. Requires the server's `"prompts"` capability.
  """
  def get_prompt(%__MODULE__{} = client, name, arguments \\ %{})
      when is_binary(name) and is_map(arguments) do
    feature_request(
      client,
      "prompts",
      "prompts/get",
      %{"name" => name, "arguments" => arguments},
      name
    )
  end

  @doc """
  Completes an argument for a prompt or resource template.

  Pass a string-keyed MCP reference and an argument map with `"name"` and
  `"value"`. Use `:context_arguments` to include previously resolved argument
  values. Returns `{:ok, result}` with candidates under `"completion"`.

  ```elixir
  McpHouse.Client.complete(
    client,
    %{"type" => "ref/prompt", "name" => "greet"},
    %{"name" => "person", "value" => "Ad"}
  )
  ```
  """
  def complete(%__MODULE__{} = client, reference, argument, opts \\ [])
      when is_map(reference) and is_map(argument) do
    params = %{"ref" => reference, "argument" => argument}

    params =
      case Keyword.fetch(opts, :context_arguments) do
        {:ok, arguments} -> Map.put(params, "context", %{"arguments" => arguments})
        :error -> params
      end

    feature_request(client, "completions", "completion/complete", params)
  end

  defp cursor_params(opts) do
    Map.new(Keyword.take(opts, [:cursor]), fn {:cursor, cursor} -> {"cursor", cursor} end)
  end

  defp feature_request(client, capability, method, params, name \\ nil) do
    if is_map(client.capabilities) and is_map(Map.get(client.capabilities, capability)) do
      headers = if name, do: [{"mcp-name", ToolHeaders.encode_value(name)}], else: []
      request(client, method, params, headers, %{})
    else
      {:error, {:unsupported_capability, capability}}
    end
  end

  @doc """
  Calls a tool with a map of arguments and returns `{:ok, result}` or
  `{:error, reason}`.

  Tool execution errors arrive in the result's `"isError"` field. JSON-RPC
  errors return `{:error, {:rpc, error}}` by default. Pass `:on_progress` to
  receive progress parameter maps while the call runs. Supply an explicit
  `:progress_token` when you need to correlate those notifications yourself.

  Pass a tool definition from `list_tools/2` to send annotated parameter
  headers on the first attempt. On a `2026-07-28` header mismatch, the client
  looks up the current definition and retries once if the headers changed.

  On HTTP, set `:submission_errors` to `true` to classify failures as
  `:not_submitted`, `:remote_error`, or `:outcome_unknown` in an
  `{:error, {category, reason}}` tuple. Pass `:timeout` to override the
  operation timeout for this call.
  """
  def call_tool(%__MODULE__{} = client, tool, arguments, opts \\ []) when is_map(arguments) do
    submission = client.submission || new_submission(client, opts)

    result =
      with {:ok, client} <- operation_deadline(client, opts) do
        run_tool_call(%{client | submission: submission}, tool, arguments, opts)
      end

    classify_submission(result, submission)
  end

  defp operation_deadline(%{endpoint: %URI{}} = client, opts) do
    case Keyword.fetch(opts, :timeout) do
      :error ->
        {:ok, ensure_deadline(client)}

      {:ok, timeout} when is_integer(timeout) and timeout > 0 ->
        deadline =
          if client.deadline,
            do: Deadline.cap(client.deadline, timeout),
            else: Deadline.from_timeout(timeout)

        {:ok, %{client | deadline: deadline}}

      _ ->
        {:error, :invalid_timeout}
    end
  end

  defp operation_deadline(client, _opts), do: {:ok, client}

  defp run_tool_call(client, tool, arguments, opts) do
    {name, schema} = tool_definition(tool)
    {meta, notify} = progress_options(opts)
    client = %{client | on_notification: notify}

    if client.protocol_version == @revision and is_struct(client.endpoint, URI) do
      call_modern_tool(client, name, schema, arguments, meta)
    else
      send_tool_call(client, name, arguments, [], meta)
    end
  end

  defp new_submission(%{endpoint: %URI{}}, opts) do
    if Keyword.get(opts, :submission_errors) == true, do: :atomics.new(1, [])
  end

  defp new_submission(_client, _opts), do: nil

  defp classify_submission({:error, {:correlated_rpc, error}}, submission)
       when not is_nil(submission),
       do: {:error, {:remote_error, {:rpc, error}}}

  defp classify_submission({:error, reason}, submission) when not is_nil(submission) do
    category = if :atomics.get(submission, 1) == 0, do: :not_submitted, else: :outcome_unknown
    {:error, {category, reason}}
  end

  defp classify_submission(result, _submission), do: result

  defp call_modern_tool(client, name, schema, arguments, meta) do
    with {:ok, json} <- Jason.encode(arguments, maps: :strict),
         {:ok, headers} <- ToolHeaders.for_arguments(schema, json) do
      body = Jason.Fragment.new(json)

      case send_tool_call(client, name, body, headers, meta) do
        {:error, {:http_header_mismatch, error}} ->
          refresh_tool_call(client, name, json, headers, meta, error)

        result ->
          result
      end
    end
  end

  @doc """
  Opens the optional standalone SSE GET on a negotiated 2025 Streamable HTTP
  connection. The operation belongs to the calling process. Only one listener
  (standalone or filtered) can read the same session at a time.

  Pass a zero-arity `:on_ready` callback to observe the first successful SSE
  handshake and a unary `:on_notification` callback to receive notifications.
  A returned handle means the operation started. If the peer declines the GET,
  `await/2` returns `{:error, {:http, 405}}` and other session requests can
  continue. Set `:result_ttl` as described in `start_tool_call/4` to tune terminal
  result retention. Invalid TTLs return `{:error, :invalid_stream_options}`.
  Use `cancel/1` to stop listening before closing the session.

      iex> client = %McpHouse.Client{endpoint: URI.parse("https://example.com/mcp"),
      ...>   protocol_version: "2026-07-28", timeout: 1000, client_info: %{}}
      iex> McpHouse.Client.open_session_stream(client)
      {:error, :unsupported_transport}
  """
  def open_session_stream(client, opts \\ [])

  def open_session_stream(%__MODULE__{endpoint: %URI{}, protocol_version: rev} = client, opts)
      when rev in @http_handshakes do
    with true <- Keyword.keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, [:on_ready, :on_notification, :result_ttl]),
         true <- is_nil(opts[:on_ready]) or is_function(opts[:on_ready], 0),
         true <- is_nil(opts[:on_notification]) or is_function(opts[:on_notification], 1),
         {:ok, ttl} <- result_ttl(opts) do
      client = with_deadline(client, Limits.setup_timeout(client.limits, client.timeout))
      run = fn -> session_get(client, opts[:on_notification], opts[:on_ready]) end
      start_listener(client, ttl, fn _continue? -> {:ok, run, nil} end)
    else
      _ -> {:error, :invalid_stream_options}
    end
  end

  def open_session_stream(%__MODULE__{}, _opts), do: {:error, :unsupported_transport}

  @doc """
  Starts a Streamable HTTP subscription and delivers matching notification
  maps to `on_event`. Returns `{:ok, operation}` once the operation starts.
  The `:on_ready` callback receives the supported filter when the stream is
  ready. On revision `2026-07-28`, `on_event` also receives the
  `"notifications/subscriptions/acknowledged"` notification. Use `cancel/1`
  to stop the subscription and `await/2` to read its terminal result.

  Filters take string keys such as `"toolsListChanged"`, `"promptsListChanged"`,
  or `"resourcesListChanged"` with value `true`. For updates to specific
  resources, pass a list of URIs under `"resourceSubscriptions"`.
  Open one subscription per session on revision `2025-11-25`. When its GET stream
  disconnects, the listener reopens it with the latest event ID if available.
  Recovery honors the stream idle deadline and runs the header and admission
  callbacks again. The ready callback runs once. `:result_ttl` has the same meaning as in
  `start_tool_call/4`. Invalid TTLs return `{:error, :invalid_stream_options}`.
  """
  def subscribe(%__MODULE__{endpoint: %URI{}} = client, filter, on_event, opts \\ [])
      when is_map(filter) and is_function(on_event, 1) do
    with {:ok, filter} <- Subscription.supported(filter, client.capabilities),
         {:ok, ttl} <- result_ttl(opts) do
      client = with_deadline(client, Limits.setup_timeout(client.limits, client.timeout))

      start_subscription(
        client,
        filter,
        on_event,
        Keyword.get(opts, :on_ready),
        ttl
      )
    end
  end

  defp start_subscription(%{protocol_version: @revision} = client, filter, on_event, ready, ttl) do
    id = System.unique_integer([:positive])

    handler = &Subscription.modern_event(&1, &2, id, on_event, ready)

    operation =
      Operation.start(
        fn ->
          params = %{"notifications" => filter}
          {params, headers} = request_metadata(client, "subscriptions/listen", params, [], %{})

          receiver = %{
            client
            | on_notification: {handler, {:awaiting_ack, filter}},
              stream_options: [long_lived: :after_ack, on_closed_before_ack: ready]
          }

          case post(receiver, "subscriptions/listen", params, headers, id) do
            {:ok, result, _headers} -> {:ok, result}
            error -> error
          end
        end,
        fn -> :ok end,
        :async,
        nil,
        ttl
      )

    {:ok, operation}
  end

  defp start_subscription(
         %{protocol_version: rev} = client,
         filter,
         on_event,
         ready,
         ttl
       )
       when rev in @handshakes do
    uris = filter["resourceSubscriptions"] || []

    start_listener(
      client,
      ttl,
      &setup_legacy_subscription(client, filter, on_event, ready, uris, &1)
    )
  end

  defp start_listener(client, ttl, setup) do
    key = {client.endpoint, client.session_id || client.connection_ref}
    acquire = fn -> lease_legacy_subscription(key) end
    {:ok, Operation.start_setup(acquire, setup, ttl)}
  end

  defp setup_legacy_subscription(client, filter, on_event, ready, uris, continue?) do
    with :ok <- register_resources(client, uris, [], continue?) do
      run = fn -> legacy_notification_stream(client, filter, on_event, ready) end
      {:ok, run, fn -> unregister_resources(client, uris) end}
    end
  end

  defp lease_legacy_subscription(key) do
    case Registry.register(McpHouse.Client.Subscriptions, key, nil) do
      {:ok, _owner} ->
        {:ok, fn -> Registry.unregister(McpHouse.Client.Subscriptions, key) end}

      {:error, {:already_registered, _owner}} ->
        {:error, :subscription_already_open}
    end
  end

  defp legacy_notification_stream(%{legacy_stream: stream}, filter, on_event, ready)
       when is_pid(stream) do
    LegacySSE.listen(stream, &Subscription.legacy_event(&1, filter, on_event), fn ->
      if ready, do: ready.(filter)
    end)
  end

  defp legacy_notification_stream(client, filter, on_event, ready) do
    session_get(client, &Subscription.legacy_event(&1, filter, on_event), fn ->
      if ready, do: ready.(filter)
    end)
  end

  defp session_get(client, notify, ready) do
    receiver = %{
      client
      | on_notification: notify,
        stream_options: [resume: true, long_lived: :sse, on_open: ready]
    }

    headers = [{"accept", "text/event-stream"} | session_headers(client)]
    http_exchange(receiver, "GET", headers, nil, :subscription)
  end

  defp register_resources(_client, [], _registered, _continue?), do: :ok

  defp register_resources(client, [uri | rest], registered, continue?) do
    with true <- continue?.(),
         {:ok, _result} <- resource_registration(client, "resources/subscribe", uri) do
      register_resources(client, rest, [uri | registered], continue?)
    else
      false ->
        rollback_registration(client, registered, {:error, :cancelled})

      {:error, reason} = error ->
        possibly_registered =
          if uncertain_registration?(reason), do: [uri | registered], else: registered

        rollback_registration(client, possibly_registered, error)
    end
  end

  defp uncertain_registration?({:transport, _reason}), do: true
  defp uncertain_registration?({:http, status}), do: status in 200..299

  defp uncertain_registration?(reason),
    do: reason in [:timeout, :invalid_response, :incomplete_stream]

  defp rollback_registration(client, registered, error) do
    case unregister_resources(client, registered) do
      :ok -> error
      {:error, reason} -> {:error, {:operation_cleanup_failed, reason}}
    end
  end

  defp unregister_resources(client, uris) do
    client = cleanup_client(client)

    Enum.reduce(uris, :ok, fn uri, previous ->
      case resource_registration(client, "resources/unsubscribe", uri) do
        {:ok, _result} -> previous
        error -> error
      end
    end)
  end

  defp resource_registration(client, method, uri) do
    request(client, method, %{"uri" => uri}, [], %{})
  rescue
    _error -> {:error, :resource_registration_failed}
  end

  @doc """
  Starts a tool call in the background and returns a `McpHouse.Client.Operation`.

  Accepts the same tool, arguments and options as `call_tool/4`. Use
  `await/2` to collect the result or `cancel/1` to stop the operation.
  Callbacks and bearer token providers must work from another process.
  Set `:result_ttl` to a nonnegative millisecond count (default 60,000) or
  `:infinity` to retain the result until collection or owner exit. An invalid
  TTL gives `{:error, :invalid_result_ttl}` from `await/2` before any wire request.
  """
  def start_tool_call(%__MODULE__{} = client, tool, arguments, opts \\ []) do
    case result_ttl(opts) do
      {:ok, ttl} -> start_tool_call(client, tool, arguments, opts, ttl)
      {:error, _} -> Operation.start(fn -> {:error, :invalid_result_ttl} end, fn -> :ok end)
    end
  end

  defp start_tool_call(client, tool, arguments, opts, ttl) do
    submission = new_submission(client, opts)

    client = %{
      client
      | request_id: System.unique_integer([:positive]),
        submission: submission,
        wire_attempt: new_wire_attempt(client)
    }

    dispatch_order = if match?({:stdio, _}, client.endpoint), do: :serialized, else: :async

    Operation.start(
      fn dispatched ->
        call_tool(%{client | on_dispatched: dispatched}, tool, arguments, opts)
      end,
      &cancel_attempt(client, &1),
      dispatch_order,
      cancellation_result(submission),
      ttl
    )
  end

  defp result_ttl(opts) do
    case Keyword.get(opts, :result_ttl, 60_000) do
      ttl when ttl == :infinity or (is_integer(ttl) and ttl >= 0) -> {:ok, ttl}
      _ -> {:error, :invalid_stream_options}
    end
  end

  defp new_wire_attempt(%{protocol_version: rev, endpoint: %URI{}}) when rev in @handshakes,
    do: :atomics.new(1, [])

  defp new_wire_attempt(_client), do: nil

  defp cancel_attempt(%{wire_attempt: attempt} = client, nil) when not is_nil(attempt) do
    case :atomics.get(attempt, 1) do
      0 -> :ok
      id -> cancel_attempt(client, id)
    end
  end

  defp cancel_attempt(_client, nil), do: :ok

  defp cancel_attempt(client, id) do
    case notify_cancelled(%{client | request_id: id}) do
      :ok when not is_nil(client.wire_attempt) -> :legacy_cancel_sent
      outcome -> outcome
    end
  end

  defp cancellation_result(nil), do: nil

  defp cancellation_result(submission) do
    fn
      {:error, :cancelled} = error -> classify_submission(error, submission)
      {:error, {:operation_exit, _reason}} = error -> classify_submission(error, submission)
      result -> result
    end
  end

  @doc """
  Collects the terminal result of a tool call or subscription.

  The wait defaults to 5,000 milliseconds. You can pass `:infinity` to
  wait until the operation finishes. A wait timeout returns
  `{:error, :await_timeout}` and leaves the operation running. After result expiry,
  awaiting returns `{:error, :operation_closed}`.
  """
  defdelegate await(operation, timeout \\ 5_000), to: Operation

  @doc """
  Stops an operation and releases its stream. Returns `:ok` or a cleanup
  error. Use `await/2` to collect the terminal tool or subscription result.
  An operation that completed before cancellation retains its result.
  When a legacy HTTP peer answers a local cancellation with RPC code `-32800`,
  `await/2` reports cancellation. Other correlated replies retain their result.
  """
  defdelegate cancel(operation), to: Operation

  defp notify_cancelled(%{protocol_version: @revision, endpoint: %URI{}}), do: :ok

  defp notify_cancelled(client) do
    client = cleanup_client(client)

    method = "notifications/cancelled"
    params = %{"requestId" => client.request_id}
    {params, headers} = request_metadata(client, method, params, [], %{})
    post(client, method, params, headers, :notification)
  end

  defp tool_definition(name) when is_binary(name), do: {name, nil}

  defp tool_definition(%{"name" => name} = tool) when is_binary(name),
    do: {name, tool["inputSchema"]}

  defp progress_options(opts) do
    callback = Keyword.get(opts, :on_progress)

    token =
      Keyword.get_lazy(opts, :progress_token, fn ->
        is_function(callback, 1) && System.unique_integer([:positive])
      end)

    if is_binary(token) or is_integer(token) do
      notify = if is_function(callback, 1), do: &report_progress(&1, token, callback)
      {%{"progressToken" => token}, notify}
    else
      {%{}, nil}
    end
  end

  defp report_progress(
         %{
           "method" => "notifications/progress",
           "params" => %{"progressToken" => token} = params
         },
         token,
         callback
       ),
       do: callback.(params)

  defp report_progress(_message, _token, _callback), do: :ok

  defp valid_tool?(%{"name" => name} = tool) when is_binary(name) do
    case ToolHeaders.annotations(tool["inputSchema"]) do
      {:ok, _annotations} ->
        true

      {:error, reason} ->
        Logger.warning(
          "Excluding MCP tool #{inspect(name)} with an invalid x-mcp-header annotation: #{reason}"
        )

        false
    end
  end

  defp valid_tool?(_tool), do: false

  defp send_tool_call(client, name, arguments, headers, meta) do
    request(
      client,
      "tools/call",
      %{"name" => name, "arguments" => arguments},
      [{"mcp-name", ToolHeaders.encode_value(name)} | headers],
      meta
    )
  end

  defp refresh_tool_call(client, name, json, previous_headers, meta, error) do
    with {:ok, tool} <- find_tool(client, name, [], MapSet.new()),
         {:ok, headers} <- ToolHeaders.for_arguments(tool["inputSchema"], json),
         false <- Map.new(headers) == Map.new(previous_headers) do
      %{client | request_id: nil}
      |> send_tool_call(name, Jason.Fragment.new(json), headers, meta)
      |> tool_rpc_error(client)
    else
      _ -> tool_rpc_error({:error, {:http_header_mismatch, error}}, client)
    end
  end

  defp tool_rpc_error({:error, {:http_header_mismatch, error}}, %{submission: submission})
       when not is_nil(submission),
       do: {:error, {:correlated_rpc, error}}

  defp tool_rpc_error(result, _client), do: rpc_error(result)

  defp rpc_error({:error, {:http_header_mismatch, error}}), do: {:error, {:rpc, error}}
  defp rpc_error(result), do: result

  defp find_tool(client, name, opts, seen) do
    with true <- Deadline.remaining(client.deadline) > 0 and MapSet.size(seen) < @max_tool_pages,
         {:ok, %{"tools" => tools} = page} when is_list(tools) <-
           list_tools(client, opts) do
      case Enum.find(tools, &match?(%{"name" => ^name}, &1)) do
        nil -> find_tool_on_next_page(client, name, page["nextCursor"], seen)
        tool -> {:ok, tool}
      end
    else
      _ -> :error
    end
  end

  defp find_tool_on_next_page(client, name, cursor, seen) when is_binary(cursor) do
    if MapSet.member?(seen, cursor) do
      :error
    else
      find_tool(client, name, [cursor: cursor], MapSet.put(seen, cursor))
    end
  end

  defp find_tool_on_next_page(_client, _name, _cursor, _seen), do: :error

  @doc """
  Terminates a server-assigned HTTP session or stops the stdio subprocess.

  Returns `:ok` on success, for a stateless HTTP client, or if the server
  does not support session termination. If scoped cleanup is configured,
  the cleanup provider must authorize the HTTP DELETE.
  """
  def close(%__MODULE__{endpoint: {:stdio, transport}}), do: Stdio.close(transport)

  def close(%__MODULE__{legacy_stream: stream} = client) when is_pid(stream) do
    LegacySSE.close(stream)
  after
    HTTP.Pool.purge(client.connection_ref, cleanup_client(client).deadline)
  end

  def close(%__MODULE__{session_id: nil, connection_ref: nil}), do: :ok

  def close(%__MODULE__{} = client), do: close(client, [])

  @doc """
  Retires a Streamable HTTP session within the configured cleanup budget.
  Pass a positive `:timeout` in milliseconds to shorten that budget. An opaque
  `:context` is delivered to the configured cleanup provider as `:cleanup_context`.
  Supplying context without a cleanup provider returns `{:error, :cleanup_grant_required}`
  for a server-assigned session. The provider can claim a one-use grant immediately
  before DELETE. Cancel and await active session listeners before closing.

      iex> client = %McpHouse.Client{endpoint: URI.parse("https://example.com/mcp"),
      ...>   timeout: 1000, client_info: %{}}
      iex> McpHouse.Client.close(client, timeout: 50)
      :ok
  """
  def close(%__MODULE__{endpoint: %URI{}, legacy_stream: nil} = client, opts) do
    with true <- Keyword.keyword?(opts),
         {:ok, opts} <- Keyword.validate(opts, [:timeout, :context]),
         true <-
           not Keyword.has_key?(opts, :timeout) or
             (is_integer(opts[:timeout]) and opts[:timeout] > 0) do
      client = cleanup_client(client)
      client = %{client | deadline: Deadline.cap(client.deadline, opts[:timeout])}

      try do
        retire_session(client, opts)
      after
        HTTP.Pool.purge(client.connection_ref, client.deadline)
      end
    else
      _ -> {:error, :invalid_cleanup_options}
    end
  end

  def close(%__MODULE__{}, _opts), do: {:error, :unsupported_transport}

  defp retire_session(%{session_id: nil}, _opts), do: :ok

  defp retire_session(client, opts) do
    context =
      if Keyword.has_key?(opts, :context), do: %{cleanup_context: opts[:context]}, else: %{}

    http_exchange(client, "DELETE", session_headers(client), nil, :delete, nil, :cleanup, context)
  end

  defp cleanup_client(%{limits: nil} = client), do: ensure_deadline(client)

  defp cleanup_client(client),
    do: with_deadline(client, Limits.cleanup_timeout(client.limits, client.timeout))

  defp connect_revision(client, :auto) do
    case connect_revision(client, @revision) do
      {:error, {:rpc, %{"code" => code}}} when code in [-32_600, -32_601] ->
        connect_handshake(client)

      {:error, {:http, status}} when status in [400, 404, 405, 422] ->
        connect_handshake(client)

      {:error, {:unsupported_protocol_version, versions}} = error ->
        case Enum.filter(handshake_versions(client), &(&1 in versions)) do
          [] -> error
          mutual -> initialize(client, mutual)
        end

      result ->
        result
    end
  end

  defp connect_revision(client, @revision) do
    with {:ok, result} <- request(client, "server/discover", %{}, [], %{}) do
      accept_discovery(client, result)
    end
  end

  defp connect_revision(%{endpoint: %URI{}} = client, "2024-11-05") do
    read = fn frame ->
      handle = fn event -> handle_legacy_frame(frame.(event), client) end
      receiver = %{client | stream_options: [long_lived: :sse, on_frame: handle]}
      http_exchange(receiver, "GET", [{"accept", "text/event-stream"}], nil, :legacy_stream)
    end

    with {:ok, stream, url} <- LegacySSE.open(client.endpoint, client.deadline, read) do
      case initialize(%{client | legacy_stream: stream, message_endpoint: url}, ["2024-11-05"]) do
        {:ok, _client} = result ->
          result

        error ->
          LegacySSE.close(stream)
          error
      end
    end
  end

  defp connect_revision(%{endpoint: {:stdio, _}} = client, version) when version in @handshakes,
    do: initialize(client, [version])

  defp connect_revision(client, version) when version in @http_handshakes,
    do: initialize(client, [version])

  defp connect_revision(_client, version),
    do: {:error, {:unsupported_protocol_version, [version]}}

  defp handle_legacy_frame({:request, url, request}, client) do
    peer = %{client | endpoint: url, protocol_version: "2024-11-05", deadline: nil}

    with {:ok, body} <- Elicitation.encode_legacy_reply(request, nil) do
      http_exchange(
        peer,
        "POST",
        [{"content-type", "application/json"}],
        body,
        :notification,
        request["method"]
      )
    end
  end

  defp handle_legacy_frame(result, _client), do: result

  defp connect_handshake(client) do
    case initialize(client, handshake_versions(client)) do
      {:error, {:http, status}}
      when is_struct(client.endpoint, URI) and status in [400, 404, 405] ->
        connect_revision(client, "2024-11-05")

      {:error, {:rpc, %{"code" => code}}}
      when is_struct(client.endpoint, URI) and code in [-32_600, -32_601] ->
        connect_revision(client, "2024-11-05")

      result ->
        result
    end
  end

  defp handshake_versions(%{endpoint: {:stdio, _}}), do: @handshakes
  defp handshake_versions(_client), do: @http_handshakes

  defp initialize(client, [offer | _] = allowed) do
    client = %{client | protocol_version: offer}

    params = %{
      "protocolVersion" => offer,
      "clientInfo" => client.client_info,
      "capabilities" => legacy_capabilities(offer, client.on_elicitation)
    }

    case post(client, "initialize", params, []) do
      {:ok, result, headers} ->
        finish_initialization(%{client | session_id: HTTP.session_id(headers)}, result, allowed)

      {:error, {:initialize_failed, reason, session_id}} ->
        close(%{client | session_id: session_id})
        {:error, reason}

      error ->
        error
    end
  end

  defp finish_initialization(client, result, allowed) do
    with {:ok, client} <- accept_initialization(client, result, allowed),
         :ok <- post(client, "notifications/initialized", %{}, [], :notification) do
      {:ok, client}
    else
      error ->
        if is_struct(client.endpoint, URI) and client.session_id, do: close(client)
        error
    end
  end

  defp legacy_capabilities(version, handler) when version < "2025-06-18" or is_nil(handler),
    do: %{}

  defp legacy_capabilities("2025-06-18", _handler), do: %{"elicitation" => %{}}
  defp legacy_capabilities(_, handler), do: Elicitation.capabilities(handler)

  defp accept_initialization(client, %{"protocolVersion" => version} = result, allowed) do
    if version in allowed do
      {:ok,
       %{
         client
         | protocol_version: version,
           server_info: result["serverInfo"],
           on_elicitation: if(version >= "2025-06-18", do: client.on_elicitation),
           capabilities: result["capabilities"]
       }}
    else
      {:error, {:unsupported_protocol_version, [version]}}
    end
  end

  defp accept_initialization(_client, _result, _allowed),
    do: {:error, :invalid_initialize_response}

  defp parse_endpoint(url) do
    case URI.new(url) do
      {:ok, %URI{scheme: scheme, host: host, userinfo: nil, fragment: nil} = endpoint}
      when scheme in ["http", "https"] and is_binary(host) and host != "" ->
        {:ok, endpoint}

      _ ->
        {:error, :invalid_endpoint}
    end
  end

  defp accept_discovery(client, %{"supportedVersions" => versions} = result)
       when is_list(versions) do
    if @revision in versions do
      {:ok,
       %{
         client
         | protocol_version: @revision,
           server_info: get_in(result, ["_meta", @meta_prefix <> "serverInfo"]),
           capabilities: result["capabilities"]
       }}
    else
      {:error, {:unsupported_protocol_version, versions}}
    end
  end

  defp accept_discovery(_client, _result), do: {:error, :invalid_discovery_response}

  defp request(client, method, params, extra_headers, extra_meta) do
    client = ensure_deadline(client)
    {params, headers} = request_metadata(client, method, params, extra_headers, extra_meta)

    case post(client, method, params, headers) do
      {:ok, result, _headers} ->
        resolve_input(client, method, params, headers, result, client.input_max_rounds, 50)

      {:error, {:http, 404}} when not is_nil(client.session_id) ->
        {:error, :session_expired}

      error ->
        error
    end
  end

  defp resolve_input(
         %{protocol_version: @revision} = client,
         method,
         params,
         headers,
         %{"resultType" => "input_required"} = result,
         rounds,
         delay
       )
       when method in ["tools/call", "prompts/get", "resources/read"] do
    if is_integer(rounds) and rounds > 0 do
      continue_input(client, method, params, headers, result, rounds, delay)
    else
      {:error, :input_round_limit}
    end
  end

  defp resolve_input(_client, _method, _params, _headers, result, _rounds, _delay),
    do: {:ok, result}

  defp continue_input(client, method, params, headers, result, rounds, delay) do
    with {:ok, continuation, state_only?} <-
           invocation(client, fn -> Elicitation.continuation(result, client.on_elicitation) end),
         :ok <- input_delay(client, state_only?, delay) do
      delay = if state_only?, do: min(delay * 2, 250), else: 50

      case post(%{client | request_id: nil}, method, Map.merge(params, continuation), headers) do
        {:ok, result, _headers} ->
          resolve_input(client, method, params, headers, result, rounds - 1, delay)

        error ->
          tool_rpc_error(error, client)
      end
    end
  end

  defp invocation(%{credentials: %{bounded: true}, deadline: deadline}, callback)
       when is_integer(deadline),
       do: Deadline.run(deadline, callback, {:error, :elicitation_failed})

  defp invocation(_client, callback), do: callback.()

  defp input_delay(_client, false, _delay), do: :ok
  defp input_delay(%{deadline: nil}, true, delay), do: Process.sleep(delay)
  defp input_delay(client, true, delay), do: Deadline.sleep(client.deadline, delay)

  defp request_metadata(%{protocol_version: rev}, _method, params, _headers, meta)
       when rev in @handshakes do
    params = if map_size(meta) == 0, do: params, else: Map.put(params, "_meta", meta)
    {params, []}
  end

  defp request_metadata(client, method, params, extra_headers, extra_meta) do
    meta =
      Map.merge(extra_meta, %{
        (@meta_prefix <> "protocolVersion") => @revision,
        (@meta_prefix <> "clientInfo") => client.client_info,
        (@meta_prefix <> "clientCapabilities") => Elicitation.capabilities(client.on_elicitation)
      })

    {Map.put(params, "_meta", meta), [{"mcp-method", method} | extra_headers]}
  end

  defp session_headers(%{legacy_stream: stream}) when is_pid(stream), do: []

  defp session_headers(client) do
    version = {"mcp-protocol-version", client.protocol_version || @revision}

    case client.session_id do
      nil -> [version]
      id -> [version, {"mcp-session-id", id}]
    end
  end

  defp post(client, method, params, extra_headers, response \\ nil) do
    response = response || request_id(client, method)

    headers = [
      {"accept", "application/json, text/event-stream"},
      {"content-type", "application/json"}
      | session_headers(client) ++ extra_headers
    ]

    envelope = %{"jsonrpc" => "2.0", "method" => method}
    envelope = if params == %{}, do: envelope, else: Map.put(envelope, "params", params)
    envelope = if response == :notification, do: envelope, else: Map.put(envelope, "id", response)

    with {:ok, body} <- Jason.encode(envelope) do
      client
      |> exchange(method, headers, body, response)
      |> finish_post(client, method)
    end
  end

  defp finish_post(result, %{protocol_version: @revision}, "tools/call"), do: result
  defp finish_post(result, client, "tools/call"), do: tool_rpc_error(result, client)
  defp finish_post(result, _client, _method), do: rpc_error(result)

  defp request_id(%{request_id: id}, "tools/call") when is_integer(id), do: id
  defp request_id(_client, _method), do: System.unique_integer([:positive])

  defp exchange(%{endpoint: {:stdio, transport}} = client, _method, _headers, body, response),
    do:
      Stdio.exchange(
        transport,
        body,
        response,
        client.timeout,
        client.on_notification,
        client.on_dispatched
      )

  defp exchange(%{legacy_stream: stream} = client, method, headers, body, response)
       when is_pid(stream) do
    client = ensure_deadline(client)

    LegacySSE.exchange(stream, response, client, fn ->
      http_exchange(
        %{client | endpoint: client.message_endpoint},
        "POST",
        headers,
        body,
        {:accepted, response},
        method
      )
    end)
  end

  defp exchange(client, rpc_method, headers, body, response),
    do: http_exchange(client, "POST", headers, body, response, rpc_method)

  defp server_request_handler(%{protocol_version: rev} = client) when rev in @handshakes,
    do: &reply_to_server_request(client, &1, &2, &3)

  defp server_request_handler(_client), do: nil

  defp reply_to_server_request(client, request, context, deadline) do
    client = %{client | deadline: deadline, session_id: context[:session_id] || client.session_id}

    headers = [
      {"accept", "application/json, text/event-stream"},
      {"content-type", "application/json"} | session_headers(client)
    ]

    with {:ok, body} <-
           invocation(client, fn ->
             Elicitation.encode_legacy_reply(request, client.on_elicitation)
           end) do
      http_exchange(
        client,
        "POST",
        headers,
        body,
        :notification,
        request["method"],
        context[:purpose]
      )
    end
  end

  defp http_exchange(
         client,
         method,
         headers,
         body,
         response,
         rpc_method \\ nil,
         purpose \\ nil,
         context \\ %{}
       ) do
    client = ensure_deadline(client)
    purpose = purpose || purpose(method, rpc_method)

    opts = [
      connection_ref: client.connection_ref,
      deadline: client.deadline,
      limits: client.limits,
      authorize: fn context, wire, deadline ->
        Credentials.headers(client.credentials, client.bearer_token, context, wire, deadline)
      end,
      request_headers_phase: Map.get(client.credentials, :headers_phase, :after_dns),
      prepare_request: Map.get(client.credentials, :prepare_request),
      bounded_callbacks: client.credentials.bounded,
      network_policy: client.network_policy,
      admit: client.admit,
      request_context:
        Map.merge(context, %{
          rpc_method: rpc_method,
          session_id: client.session_id,
          purpose: purpose
        }),
      submission: if(rpc_method == "tools/call", do: client.submission),
      wire_attempt: if(rpc_method == "tools/call", do: client.wire_attempt),
      on_notification: client.on_notification,
      on_request: server_request_handler(client),
      on_dispatched: client.on_dispatched,
      batches: client.protocol_version == "2025-03-26",
      capture_initialize: rpc_method == "initialize",
      resume:
        method == "POST" and is_integer(response) and
          client.protocol_version in @http_handshakes
    ]

    HTTP.exchange(
      client.endpoint,
      method,
      headers,
      body,
      response,
      client.timeout,
      Keyword.merge(opts, client.stream_options || [])
    )
  end

  defp purpose("DELETE", _rpc), do: :cleanup

  defp purpose(_method, rpc) when rpc in ["resources/unsubscribe", "notifications/cancelled"],
    do: :cleanup

  defp purpose(_method, _rpc), do: :operation
end
