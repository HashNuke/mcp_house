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
end
