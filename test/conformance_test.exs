defmodule McpHouse.ConformanceTest do
  use ExUnit.Case, async: false

  @moduletag :conformance
  @moduletag timeout: 180_000

  for {pin, role, scenario, expected, count} <- [
        {"modern", "server", "tools-call-simple-text", "tools-call-simple-text", 2},
        {"modern", "client", "tools_call", "tool-add-numbers", 2},
        {"modern", "client", "http-custom-headers", "sep-2243-client-omit-null", 18},
        {"legacy", "server", "tools-call-simple-text", "tools-call-simple-text", 1},
        {"modern", "server", "resources-read-binary", "resources-read-binary", 2},
        {"legacy", "server", "resources-read-binary", "resources-read-binary", 1},
        {"modern", "server", "prompts-list", "prompts-list", 2},
        {"legacy", "server", "prompts-list", "prompts-list", 1},
        {"modern", "server", "prompts-get-with-args", "prompts-get-with-args", 2},
        {"legacy", "server", "prompts-get-with-args", "prompts-get-with-args", 1},
        {"legacy", "client", "tools_call", "tool-add-numbers", 1}
      ] do
    @tag scenario: scenario
    test "#{pin} #{role} passes #{scenario}" do
      {output, status} =
        System.cmd(
          Path.expand("scripts/conformance"),
          [unquote(pin), unquote(role), unquote(scenario)],
          stderr_to_stdout: true
        )

      assert status == 0, output
      [_, directory] = Regex.run(~r/^Results: (.+)$/m, output)
      report = directory |> Path.join("report.json") |> File.read!() |> Jason.decode!()
      assert report["runner_exit"] == 0
      [result] = report["scenarios"]
      assert result["scenario"] == unquote(scenario)

      assert report["counts"]["SUCCESS"] == unquote(count)
      assert %{"id" => unquote(expected), "status" => "SUCCESS"} in result["checks"]
    end
  end
end
