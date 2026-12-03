defmodule McpHouse.Client do
  @moduledoc """
  A client for MCP tools over Streamable HTTP, using protocol revisions 2026-07-28 and 2025-11-25.

  A connected client holds discovery information and can be shared across
  processes. Each request opens and closes its own HTTP connection.
  """

  require Logger

  alias McpHouse.Client.Credentials
  alias McpHouse.Client.Deadline
  alias McpHouse.Client.Elicitation
  alias McpHouse.Client.HTTP
  alias McpHouse.Client.Limits
  alias McpHouse.Client.Operation
  alias McpHouse.Client.Stdio
  alias McpHouse.Client.Subscription
  alias McpHouse.Client.ToolHeaders

  @revision "2026-07-28"
  @handshake_revision "2025-11-25"
  @max_tool_pages 64
  @meta_prefix "io.modelcontextprotocol/"

  @derive {Inspect, except: [:bearer_token, :credentials, :session_id]}
  @enforce_keys [:endpoint, :timeout, :client_info]
  defstruct [
    :endpoint,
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
  Discovers the server at an HTTP or HTTPS MCP endpoint.

  Set `:timeout` to a positive number of milliseconds per operation (default
  30,000). Set `:client_info` to a map with string keys `"name"` and
  `"version"` to identify the host application.

  Pass a :limits keyword list to tune :setup_timeout, :cleanup_timeout,
  :stream_idle_timeout, :request_bytes, :response_bytes, :sse_frame_bytes,
  and :sse_stream_bytes. Setup defaults to the operation timeout, cleanup
  to at most 5 seconds, and open subscription idle time to 60 seconds. Body
  limits default to 8 MiB per request, 16 MiB per response, 1 MiB per SSE frame,
  and 32 MiB across an SSE stream and its resumptions.

  The default `:protocol_version` is `:auto`, which probes 2026-07-28 first.
  Pass a revision string to require that revision. Passing `"2025-11-25"`
  starts with the initialization handshake.

  For a protected HTTP endpoint, pass a token or zero-arity token provider
  as :bearer_token. A provider supplies the current token on each request.
  When using :limits or :network_policy, the bearer provider and stream
  callbacks run in worker processes within the active deadline.
  Supply static custom :headers or a unary :request_headers provider returning
  {:ok, headers} or {:error, reason}, where reason is an atom. The client
  validates header names and values and scopes them to the configured endpoint.
  Set :header_max_bytes to change the combined credential header limit (8192
  by default). A :cleanup_headers provider separately authorizes retirement
  requests with a complete set of existing headers. Use a saved snapshot in
  this provider so it can retire a session without renewing its credentials.
  When using scoped headers, admission, or a bounded bearer provider,
  retirement requires this grant.

  Pass a :network_policy keyword list to require verified HTTPS and public
  addresses. Pass :allow_endpoint to check the endpoint URI before resolution.
  An optional unary :resolver returns {:ok, addresses} with IPv4
  or IPv6 tuples. Every returned address must pass the policy before dialing.
  Supply a binary :allow_address callback (endpoint URI and address) to define
  the permitted HTTPS addresses. These callbacks run in a worker process
  within the request budget. The :cacerts option supplies trusted DER CA
  certificates. Set :allow_loopback_http to true for local test fixtures.

  Set :on_elicitation to a unary handler that accepts the server's request
  parameters and returns a map with action accept, decline, or cancel.
  Include content in an accepted form answer. Set :input_max_rounds to
  limit modern continuations (default 10).

  Set :admit to a function receiving the HTTP request context immediately
  before the write. Return :ok or {:error, reason}, where reason is an atom.
  The context includes the endpoint, HTTP and RPC methods, session ID, and
  purpose (:operation, :resume, or :cleanup). The context flags resumed
  requests with :resuming?. Header and admission callbacks
  run in worker processes. Retirement uses :cleanup_headers for admission.
  """
  def connect(url, opts \\ []) when is_binary(url) do
    with {:ok, endpoint} <- parse_endpoint(url),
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

  Pass an executable path or an executable name on PATH, plus its arguments
  as a list of strings. See connect/2 for protocol and timeout options.
  """
  def connect_stdio(executable, arguments \\ [], opts \\ [])
      when is_binary(executable) and is_list(arguments) do
    case System.find_executable(executable) do
      nil -> {:error, :stdio_executable_not_found}
      path -> start_stdio(path, arguments, opts)
    end
  end

  defp start_stdio(path, arguments, opts) do
    with {:ok, transport} <- Stdio.start(path, arguments) do
      client = new_client({:stdio, transport}, opts)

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

  defp install_stdio_handler(%{protocol_version: @handshake_revision} = client, transport) do
    Stdio.handle_peer_requests(
      transport,
      &Elicitation.encode_legacy_reply(&1, client.on_elicitation)
    )
  end

  defp install_stdio_handler(_client, _transport), do: :ok

  defp new_client(endpoint, opts) do
    %__MODULE__{
      endpoint: endpoint,
      timeout: Keyword.get(opts, :timeout, 30_000),
      client_info:
        Keyword.get(opts, :client_info, %{"name" => "mcp_house", "version" => "0.1.0"}),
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
  Lists one page of tools. Pass the previous result's `"nextCursor"` as
  `:cursor` to fetch another page.
  """
  def list_tools(%__MODULE__{} = client, opts \\ []) do
    case request(client, "tools/list", cursor_params(opts), [], %{}) do
      {:ok, %{"tools" => tools} = result}
      when client.protocol_version == @revision and is_list(tools) ->
        {:ok, %{result | "tools" => Enum.filter(tools, &valid_tool?/1)}}

      result ->
        result
    end
  end

  @doc "Lists one page of resources. Pass the previous nextCursor as :cursor."
  def list_resources(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "resources", "resources/list", cursor_params(opts))
  end

  @doc "Lists one page of resource templates. Pass the previous nextCursor as :cursor."
  def list_resource_templates(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "resources", "resources/templates/list", cursor_params(opts))
  end

  @doc "Reads the resource at the specified URI."
  def read_resource(%__MODULE__{} = client, uri) when is_binary(uri) do
    feature_request(client, "resources", "resources/read", %{"uri" => uri}, uri)
  end

  @doc "Lists one page of prompts. Pass the previous nextCursor as :cursor."
  def list_prompts(%__MODULE__{} = client, opts \\ []) do
    feature_request(client, "prompts", "prompts/list", cursor_params(opts))
  end

  @doc "Renders a named prompt with a map of string arguments."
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

  Pass the MCP reference and argument as maps. Use the context_arguments option
  to include previously resolved argument values.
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
  Calls a tool with a map of arguments and returns the MCP result as a map.

  Tool execution errors arrive in the result's `"isError"` field. JSON-RPC
  errors return `{:error, {:rpc, error}}`. Use `:progress_token` to request
  progress notifications. The client consumes those events while waiting for
  the final tool result.

  Pass a tool definition from list_tools/2 to send annotated parameter
  headers on the first attempt. On a 2026-07-28 header mismatch, the client
  looks up the current definition and retries once if the headers changed.

  On HTTP, set :submission_errors to true to classify failures as
  :not_submitted, :remote_error, or :outcome_unknown in an
  {:error, {category, reason}} tuple. Pass :timeout to override the
  operation timeout for this call.
  """
  def call_tool(%__MODULE__{} = client, tool, arguments, opts \\ []) when is_map(arguments) do
    submission = client.submission || new_submission(client, opts)

    result =
      with {:ok, client} <- tool_deadline(client, opts) do
        run_tool_call(%{client | submission: submission}, tool, arguments, opts)
      end

    classify_submission(result, submission)
  end

  defp tool_deadline(%{endpoint: %URI{}} = client, opts) do
    case Keyword.get(opts, :timeout, client.timeout) do
      timeout when is_integer(timeout) and timeout > 0 -> {:ok, with_deadline(client, timeout)}
      _ -> {:error, :invalid_timeout}
    end
  end

  defp tool_deadline(client, _opts), do: {:ok, client}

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
  Opens a Streamable HTTP subscription and delivers matching notification maps
  to a callback. The on_ready option receives the supported filter once the
  stream is open. Close the returned operation with cancel/1.

  Open one subscription per session on 2025-11-25.
  """
  def subscribe(%__MODULE__{endpoint: %URI{}} = client, filter, on_event, opts \\ [])
      when is_map(filter) and is_function(on_event, 1) do
    with {:ok, filter} <- Subscription.supported(filter, client.capabilities) do
      client = with_deadline(client, Limits.setup_timeout(client.limits, client.timeout))
      start_subscription(client, filter, on_event, Keyword.get(opts, :on_ready))
    end
  end

  defp start_subscription(%{protocol_version: @revision} = client, filter, on_event, ready) do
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
        fn -> :ok end
      )

    {:ok, operation}
  end

  defp start_subscription(
         %{protocol_version: @handshake_revision} = client,
         filter,
         on_event,
         ready
       ) do
    key = {client.endpoint, client.session_id || client.connection_ref}
    uris = filter["resourceSubscriptions"] || []

    acquire = fn -> lease_legacy_subscription(key) end

    setup = &setup_legacy_subscription(client, filter, on_event, ready, uris, &1)
    {:ok, Operation.start_setup(acquire, setup)}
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

  defp legacy_notification_stream(client, filter, on_event, ready) do
    receiver = %{
      client
      | on_notification: &Subscription.legacy_event(&1, filter, on_event),
        stream_options: [long_lived: :sse, on_open: fn -> if ready, do: ready.(filter) end]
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
  Starts a tool call. Use await/2 or cancel/1 to collect or stop it.

  Callbacks and a bearer token provider must be callable from another process.
  Use a token string when the credential only lives in the initiating process.
  """
  def start_tool_call(%__MODULE__{} = client, tool, arguments, opts \\ []) do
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
      cancellation_result(submission)
    )
  end

  defp new_wire_attempt(%{protocol_version: @handshake_revision, endpoint: %URI{}}),
    do: :atomics.new(1, [])

  defp new_wire_attempt(_client), do: nil

  defp cancel_attempt(%{wire_attempt: attempt} = client, nil) when not is_nil(attempt) do
    case :atomics.get(attempt, 1) do
      0 -> :ok
      id -> cancel_attempt(client, id)
    end
  end

  defp cancel_attempt(_client, nil), do: :ok
  defp cancel_attempt(client, id), do: notify_cancelled(%{client | request_id: id})

  defp cancellation_result(nil), do: nil

  defp cancellation_result(submission) do
    fn
      {:error, :cancelled} = error -> classify_submission(error, submission)
      {:error, {:operation_exit, _reason}} = error -> classify_submission(error, submission)
      result -> result
    end
  end

  @doc "Waits for an operation. A wait timeout leaves it running."
  defdelegate await(operation, timeout \\ 5_000), to: Operation

  @doc "Cancels an operation and releases its stream."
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
  Terminates a server-assigned HTTP session. Returns `:ok` for stateless
  clients or when the server does not allow explicit termination.
  """
  def close(%__MODULE__{endpoint: {:stdio, transport}}), do: Stdio.close(transport)
  def close(%__MODULE__{session_id: nil}), do: :ok

  def close(%__MODULE__{} = client) do
    client = cleanup_client(client)
    http_exchange(client, "DELETE", session_headers(client), nil, :delete)
  end

  defp cleanup_client(%{limits: nil} = client), do: client

  defp cleanup_client(client),
    do: with_deadline(client, Limits.cleanup_timeout(client.limits, client.timeout))

  defp connect_revision(client, :auto) do
    case connect_revision(client, @revision) do
      {:error, {:rpc, %{"code" => code}}} when code in [-32_600, -32_601] ->
        initialize(client)

      {:error, {:http, status}} when status in [400, 405, 422] ->
        initialize(client)

      {:error, {:unsupported_protocol_version, versions}} = error ->
        if @handshake_revision in versions, do: initialize(client), else: error

      result ->
        result
    end
  end

  defp connect_revision(client, @revision) do
    with {:ok, result} <- request(client, "server/discover", %{}, [], %{}) do
      accept_discovery(client, result)
    end
  end

  defp connect_revision(client, @handshake_revision), do: initialize(client)

  defp connect_revision(_client, version),
    do: {:error, {:unsupported_protocol_version, [version]}}

  defp initialize(client) do
    client = %{client | protocol_version: @handshake_revision}

    params = %{
      "protocolVersion" => @handshake_revision,
      "clientInfo" => client.client_info,
      "capabilities" => Elicitation.capabilities(client.on_elicitation)
    }

    case post(client, "initialize", params, []) do
      {:ok, result, headers} ->
        finish_initialization(%{client | session_id: HTTP.session_id(headers)}, result)

      {:error, {:initialize_failed, reason, session_id}} ->
        close(%{client | session_id: session_id})
        {:error, reason}

      error ->
        error
    end
  end

  defp finish_initialization(client, result) do
    with {:ok, client} <- accept_initialization(client, result),
         :ok <- post(client, "notifications/initialized", %{}, [], :notification) do
      {:ok, client}
    else
      error ->
        if is_struct(client.endpoint, URI) and client.session_id, do: close(client)
        error
    end
  end

  defp accept_initialization(client, %{"protocolVersion" => @handshake_revision} = result) do
    {:ok,
     %{
       client
       | server_info: result["serverInfo"],
         capabilities: result["capabilities"]
     }}
  end

  defp accept_initialization(_client, %{"protocolVersion" => version}),
    do: {:error, {:unsupported_protocol_version, [version]}}

  defp accept_initialization(_client, _result),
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

  defp request_metadata(%{protocol_version: @handshake_revision}, _method, params, _headers, meta) do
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

  defp exchange(client, rpc_method, headers, body, response),
    do: http_exchange(client, "POST", headers, body, response, rpc_method)

  defp server_request_handler(%{protocol_version: @handshake_revision} = client),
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

  defp http_exchange(client, method, headers, body, response, rpc_method \\ nil, purpose \\ nil) do
    client = ensure_deadline(client)
    purpose = purpose || purpose(method, rpc_method)

    opts = [
      deadline: client.deadline,
      limits: client.limits,
      authorize: fn context, wire, deadline ->
        Credentials.headers(client.credentials, client.bearer_token, context, wire, deadline)
      end,
      bounded_callbacks: client.credentials.bounded,
      network_policy: client.network_policy,
      admit: client.admit,
      request_context: %{rpc_method: rpc_method, session_id: client.session_id, purpose: purpose},
      submission: if(rpc_method == "tools/call", do: client.submission),
      wire_attempt: if(rpc_method == "tools/call", do: client.wire_attempt),
      on_notification: client.on_notification,
      on_request: server_request_handler(client),
      on_dispatched: client.on_dispatched,
      capture_initialize: rpc_method == "initialize",
      resume:
        method == "POST" and is_integer(response) and
          client.protocol_version == @handshake_revision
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
