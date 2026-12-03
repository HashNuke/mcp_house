defmodule McpHouse.Test.SQLiteStore do
  @moduledoc false
  @behaviour McpHouse.Server.SessionStore
  @script Path.expand("sqlite_session_store.py", __DIR__)
  def create(db), do: run(db, ["create"])
  def advance(db, ms), do: run(db, ["advance", ms])
  @impl true
  def open(db, ns, owner, rev, idle, lifetime),
    do:
      run(db, [
        "open",
        Base.encode64(ns),
        Base.encode64(owner),
        Base.encode64(rev),
        idle,
        lifetime
      ])

  @impl true
  def admit(db, ns, id, owner, rev, op),
    do:
      run(db, [op, Base.encode64(ns), Base.encode64(id), Base.encode64(owner), Base.encode64(rev)])

  @impl true
  def close(db, ns, id, owner, rev),
    do:
      run(db, [
        "close",
        Base.encode64(ns),
        Base.encode64(id),
        Base.encode64(owner),
        Base.encode64(rev)
      ])

  defp run(db, args) do
    case System.cmd("python3", [@script, db | Enum.map(args, &to_string/1)]) do
      {"ok\n", 0} -> :ok
      {"not_found\n", 0} -> {:error, :not_found}
      {"wrong_revision\n", 0} -> {:error, :wrong_revision}
      {"id " <> id, 0} -> {:ok, String.trim(id)}
      _ -> {:error, :unavailable}
    end
  end
end
