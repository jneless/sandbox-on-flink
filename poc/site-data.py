#!/usr/bin/env python3
"""Turns the JSON printed by `bin/sof export` into docs/assets/data.js for the architecture site.

    bin/sof export ~/Desktop/agent-eval-lance --run <run_id> | python3 poc/site-data.py > docs/assets/data.js

Local paths and the host name are dropped, so the site carries nothing about the machine it ran on.
"""
import json
import sys

DROP = {"atif_json", "artifacts_uri", "host"}

dump = json.load(sys.stdin)
executions = [{k: v for k, v in row.items() if k not in DROP} for row in dump["trial_executions"]]
if not executions:
    sys.exit("no executions in the export; check the directory and the --run id")

site = {
    "run_id": executions[0]["run_id"],
    "executions": sorted(executions, key=lambda r: (r["task_id"], r["model_name"], r["finished_at"])),
    "steps": sorted(dump["trajectory_steps"], key=lambda r: (r["execution_id"], r["step_id"])),
    "events": sorted(dump["trial_events"], key=lambda r: (r["execution_id"], r["ts"])),
}
sys.stdout.write(
    "// Real output of the local PoC run, exported from the Lance tables with `bin/sof export`.\n"
    "// Local paths and the host name were removed. Do not edit by hand.\n"
    "window.SOF_RUN = " + json.dumps(site, ensure_ascii=False, indent=1) + ";\n"
)
