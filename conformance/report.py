"""Export only scenario names, check IDs and outcomes from the pinned runner."""
import collections
import json
from pathlib import Path
import re
import subprocess
import sys

directory, profile, role, status, *selection = sys.argv[1:]
root = Path(directory)
drivers = set(Path("conformance/client-scenarios.txt").read_text().split())
scenarios = []
counts = collections.Counter()
for path in sorted(root.rglob("checks.json")):
    name = path.parent.relative_to(root).as_posix()
    name = re.sub(r"-\d{4}-\d\d-\d\dT[\d-]+Z$", "", name)
    if role == "server":
        name = name.removeprefix("server-")
    checks = [
        {"id": check["id"], "status": check["status"]}
        for check in json.loads(path.read_text())
    ]
    scenarios.append({"scenario": name, "checks": checks})
    if role == "client":
        scenarios[-1]["has_scenario_driver"] = name in drivers
    counts.update(check["status"] for check in checks)

manifest = json.loads(Path("conformance/package.json").read_text())
report = {
    "implementation_sha": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    "working_tree_dirty": bool(subprocess.check_output(["git", "status", "--porcelain"])),
    "runner": manifest["dependencies"][profile],
    "node": manifest["engines"]["node"],
    "role": role,
    "transport": "Streamable HTTP",
    "protocol_version": "2026-07-28" if profile == "modern" else "2025-11-25",
    "selection": selection,
    "fixture": "tools (test_simple_text), resources, prompts" if role == "server" else "public client with default capabilities",
    "runner_exit": int(status),
    "counts": counts,
    "scenarios": scenarios,
}
(root / "report.json").write_text(json.dumps(report, indent=2) + "\n")
print(dict(counts))
if "--scenario" in selection:
    expected = selection[selection.index("--scenario") + 1]
    if [row["scenario"] for row in scenarios] != [expected]:
        sys.exit(f"Missing scenario result for {expected}")
    if role == "client" and expected not in drivers:
        sys.exit(f"Missing client fixture for {expected}")
if not counts["SUCCESS"] + counts["FAILURE"]:
    sys.exit("Runner produced zero executed checks")
if counts["FAILURE"]:
    sys.exit("Runner recorded failed checks")
