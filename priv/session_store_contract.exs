defmodule McpHouse.Server.SessionStore.Contract do
  @moduledoc """
  Use in an ExUnit case. Each test needs an isolated `store: {module, ref}`
  and an `advance` function advancing the store's test clock in milliseconds.
  """
  defmacro __using__(_) do
    quote do
      test "opens distinct live sessions and preserves exact principal bytes", %{
        store: {mod, ref}
      } do
        owner = <<0, 255, 1>>
        {:ok, first} = mod.open(ref, "a", owner, "v", 20, 40)
        {:ok, second} = mod.open(ref, "a", owner, "v", 20, 40)
        refute first == second
        assert {:error, :not_found} = mod.admit(ref, "a", <<255>>, owner, "v", :request)
        assert {:error, :wrong_revision} = mod.close(ref, "a", first, owner, <<255>>)
        assert {:error, :not_found} = mod.admit(ref, "a", first, <<0, 255, 2>>, "v", :request)
        assert :ok = mod.close(ref, "a", first, owner, "v")
        assert :ok = mod.admit(ref, "a", second, owner, "v", :request)
      end

      test "sessions bind namespace, owner and revision", %{store: {mod, ref}} do
        assert {:ok, id} = mod.open(ref, "mount", "alice", "v1", 100, 500)
        assert is_binary(id) and Regex.match?(~r(\A[!-~]+\z), id)
        assert {:error, :not_found} = mod.admit(ref, "other", id, "alice", "v1", :request)
        assert {:error, :not_found} = mod.close(ref, "mount", id, "bob", "v2")
        assert {:error, :wrong_revision} = mod.close(ref, "mount", id, "alice", "v2")
        assert :ok = mod.admit(ref, "mount", id, "alice", "v1", :initialized)
        assert :ok = mod.close(ref, "mount", id, "alice", "v1")
        assert {:error, :not_found} = mod.close(ref, "mount", id, "alice", "v1")
        assert {:error, :not_found} = mod.admit(ref, "mount", id, "alice", "v1", :request)
      end

      test "only accepted operations refresh idle TTL, bounded by absolute lifetime", %{
        store: {mod, ref},
        advance: advance
      } do
        {:ok, id} = mod.open(ref, "A", "alice", "v1", 10, 25)
        advance.(9)
        assert {:error, :wrong_revision} = mod.admit(ref, "A", id, "alice", "v2", :request)
        advance.(1)
        assert {:error, :not_found} = mod.admit(ref, "A", id, "alice", "v1", :request)
        {:ok, id} = mod.open(ref, "A", "alice", "v1", 10, 25)

        for _ <- 1..3 do
          advance.(8)
          assert :ok = mod.admit(ref, "A", id, "alice", "v1", :request)
        end

        advance.(1)
        assert {:error, :not_found} = mod.admit(ref, "A", id, "alice", "v1", :request)
      end

      test "concurrent admissions cannot resurrect a closed session", %{store: {mod, ref}} do
        {:ok, id} = mod.open(ref, "A", "alice", "v1", 100, 500)

        tasks =
          for op <- [:close, :request, :initialized, :close] do
            Task.async(fn ->
              receive do
                :go ->
                  if op == :close,
                    do: mod.close(ref, "A", id, "alice", "v1"),
                    else: mod.admit(ref, "A", id, "alice", "v1", op)
              end
            end)
          end

        Enum.each(tasks, &send(&1.pid, :go))
        [first, a, b, last] = Task.await_many(tasks)
        assert Enum.sort([first, last]) == Enum.sort([:ok, {:error, :not_found}])
        assert a in [:ok, {:error, :not_found}]
        assert b in [:ok, {:error, :not_found}]
        assert {:error, :not_found} = mod.admit(ref, "A", id, "alice", "v1", :request)
      end
    end
  end
end
