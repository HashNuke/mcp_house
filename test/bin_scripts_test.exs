defmodule McpHouse.BinScriptsTest do
  use ExUnit.Case, async: true

  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    File.cp!("mix.exs", Path.join(dir, "mix.exs"))
    File.mkdir_p!(Path.join(dir, "bin"))
    Enum.each(Path.wildcard("bin/*"), &File.cp!(&1, Path.join([dir, "bin", Path.basename(&1)])))
    :ok
  end

  test "bumps each stable version component and resets lower components", %{tmp_dir: dir} do
    for {part, expected} <- [{"patch", "1.2.4"}, {"minor", "1.3.0"}, {"major", "2.0.0"}] do
      path = Path.join(dir, "mix.exs")
      File.write!(path, ~s(      version: "1.2.3",\n))
      assert {_, 0} = run_script(dir, "bump-version", [part])
      assert File.read!(path) == ~s(      version: "#{expected}",\n)
    end

    assert {_, 2} = run_script(dir, "bump-version", ["other"])
  end

  test "release requires committed metadata and creates a unique local version tag", %{
    tmp_dir: dir
  } do
    git = fn args -> System.cmd("git", args, cd: dir, stderr_to_stdout: true) end
    assert {_, 0} = git.(["init", "--bare", "origin.git"])
    assert {_, 0} = git.(["init"])
    assert {_, 0} = git.(["remote", "add", "origin", "origin.git"])
    assert {_, 0} = git.(["add", "mix.exs"])

    assert {_, 0} =
             git.([
               "-c",
               "user.name=Test",
               "-c",
               "user.email=test@example.org",
               "commit",
               "-m",
               "fixture"
             ])

    [_, version] =
      Regex.run(~r/version: "(\d+\.\d+\.\d+)"/, File.read!(Path.join(dir, "mix.exs")))

    tag = "v" <> version

    File.write!(Path.join(dir, "mix.exs"), "\n", [:append])
    assert {_, 1} = run_script(dir, "release")
    assert {_, 0} = git.(["restore", "mix.exs"])
    assert {_, 0} = run_script(dir, "release")
    assert {_, 1} = run_script(dir, "release")
    assert {"", 0} = git.(["ls-remote", "--tags", "origin"])
    assert {_, 0} = git.(["push", "origin", "refs/tags/#{tag}"])
    assert {_, 0} = git.(["tag", "-d", tag])
    assert {_, 1} = run_script(dir, "release")
    assert {"", 0} = git.(["tag", "--list"])
  end

  test "setup rejects an existing SDK at a different revision", %{tmp_dir: dir} do
    assert {_, 0} = System.cmd("git", ["init", "sdk"], cd: dir)
    {message, status} = run_script(dir, "setup-tests", [], [{"MCP_PYTHON_SDK_PATH", "sdk"}])
    assert status == 1
    assert message =~ "Expected Python MCP SDK"
  end

  defp run_script(dir, name, args \\ [], env \\ []) do
    System.cmd(Path.join([dir, "bin", name]), args,
      cd: dir,
      env: env,
      stderr_to_stdout: true
    )
  end
end
