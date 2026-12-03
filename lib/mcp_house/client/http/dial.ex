defmodule McpHouse.Client.HTTP.Dial do
  @moduledoc false
  use GenServer

  alias McpHouse.Client.Deadline

  # Mint loads TLS trust material before its socket timeout starts. The OTP
  # startup timeout bounds preparation and dialing together. The same worker
  # owns the socket through the exchange, including when its caller dies.
  def run(deadline, connect, exchange) do
    with {:ok, worker} <-
           GenServer.start_link(__MODULE__, connect, timeout: Deadline.remaining(deadline)) do
      # An established listener can run until cancelled. The exchange enforces
      # its own header, operation and idle deadlines.
      GenServer.call(worker, {:exchange, exchange}, :infinity)
    end
  end

  @impl true
  def init(connect) do
    {:ok, connect.()}
  catch
    _kind, _reason -> {:ok, {:error, :connect_failed}}
  end

  @impl true
  def handle_call({:exchange, exchange}, {caller, _}, result) do
    result = with {:ok, conn} <- result, do: exchange.(conn)
    Process.unlink(caller)
    {:stop, :normal, result, nil}
  end
end
