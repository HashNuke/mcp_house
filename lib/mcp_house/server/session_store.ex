defmodule McpHouse.Server.SessionStore do
  @moduledoc """
  Provisional atomic session adapter for a host-mounted MCP endpoint.

  Generate each ID from at least 128 cryptographically random bits, encoded
  as visible ASCII (for example unpadded base64url). Each operation is atomic with
  respect to other operations on the same session. Check the namespace and
  principal before reporting a revision mismatch. Expired, closed, foreign
  and unknown sessions all return `{:error, :not_found}`. An outage returns
  `{:error, :unavailable}`.

  TTLs are positive millisecond durations measured by the adapter's own clock.
  Successful admission refreshes idle expiry up to the absolute expiry.
  Rejection never refreshes it. The initialized notification advances the
  phase idempotently; admission may occur immediately after initialize.
  Closing prevents new admissions. Already admitted work can finish.

  For each operation an adapter can implement the optional callback with an
  extra trailing timeout in milliseconds. On a mount with a finite store
  timeout and no context hooks the request process calls that arity directly.
  The adapter must bound the entire call, including name resolution, and return
  `{:error, :unavailable}` on timeout. Each operation must remain atomic.
  A queued operation may commit after timeout but must never leave a partially
  updated session. Other finite calls use an isolated worker and the ordinary
  arity. An infinite timeout calls the ordinary arity inline.

  Adapter authors can load `priv/session_store_contract.exs` in ExUnit and
  use `McpHouse.Server.SessionStore.Contract` with an isolated store and clock.
  """
  @type ref :: term()
  @type namespace :: binary()
  @type principal :: binary()
  @type rejection :: {:error, :not_found | :wrong_revision | :unavailable}
  @callback open(ref, namespace, principal, binary(), pos_integer(), pos_integer()) ::
              {:ok, binary()} | {:error, :unavailable}
  @callback admit(ref, namespace, binary(), principal, binary(), :initialized | :request) ::
              :ok | rejection
  @callback close(ref, namespace, binary(), principal, binary()) :: :ok | rejection
  @callback open(
              ref,
              namespace,
              principal,
              binary(),
              pos_integer(),
              pos_integer(),
              non_neg_integer()
            ) ::
              {:ok, binary()} | {:error, :unavailable}
  @callback admit(
              ref,
              namespace,
              binary(),
              principal,
              binary(),
              :initialized | :request,
              non_neg_integer()
            ) ::
              :ok | rejection
  @callback close(ref, namespace, binary(), principal, binary(), non_neg_integer()) ::
              :ok | rejection
  @optional_callbacks open: 7, admit: 7, close: 6
end
