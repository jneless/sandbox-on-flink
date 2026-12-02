#!/usr/bin/env python3
"""sof mini agent.

A minimal tool-calling agent that runs inside the task sandbox. It talks to an
OpenAI-compatible chat-completions endpoint, executes the bash commands the model asks for,
and records everything as an ATIF v1.8 trajectory. Python standard library only.

Exit codes: 0 = finished, 2 = endpoint or protocol error, 3 = rate limited (retryable).
"""
import argparse
import datetime
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

AGENT_NAME = "mini"
AGENT_VERSION = "0.1.0"
MAX_TURNS = 20
COMMAND_TIMEOUT_SEC = 60
MAX_OBSERVATION_CHARS = 8000

SYSTEM_PROMPT = (
    "You are a coding agent working in a Linux container. Use the bash tool to complete the "
    "task. When the task is complete, reply without calling any tool."
)

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "bash",
            "description": "Run a bash command in the container and return its output.",
            "parameters": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        },
    }
]


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def chat(base_url, api_key, payload, trial_id):
    request = urllib.request.Request(
        base_url.rstrip("/") + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + api_key,
            "X-Sof-Trial-Id": trial_id,
        },
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


def run_bash(command):
    try:
        proc = subprocess.run(
            ["bash", "-lc", command], capture_output=True, text=True, timeout=COMMAND_TIMEOUT_SEC
        )
        output = (proc.stdout + proc.stderr)[:MAX_OBSERVATION_CHARS]
        return output + "\n[exit code: %d]" % proc.returncode
    except subprocess.TimeoutExpired:
        return "[command timed out after %ds]" % COMMAND_TIMEOUT_SEC


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--instruction", required=True)
    parser.add_argument("--trajectory", required=True)
    args = parser.parse_args()

    base_url = os.environ["SOF_LLM_BASE_URL"]
    api_key = os.environ.get("SOF_LLM_API_KEY", "")
    model = os.environ["SOF_MODEL"]
    session_id = os.environ.get("SOF_SESSION_ID", "session")
    trial_id = os.environ.get("SOF_TRIAL_ID", session_id)

    with open(args.instruction, encoding="utf-8") as f:
        instruction = f.read()

    trajectory = {
        "schema_version": "ATIF-v1.8",
        "session_id": session_id,
        "agent": {"name": AGENT_NAME, "version": AGENT_VERSION, "model_name": model},
        "steps": [],
        "final_metrics": {},
    }
    totals = {"prompt": 0, "completion": 0, "cached": 0, "cost": 0.0}

    def add_step(step):
        step["step_id"] = len(trajectory["steps"]) + 1
        step["timestamp"] = now()
        trajectory["steps"].append(step)
        flush()

    def flush():
        trajectory["final_metrics"] = {
            "total_prompt_tokens": totals["prompt"],
            "total_completion_tokens": totals["completion"],
            "total_cached_tokens": totals["cached"],
            "total_cost_usd": round(totals["cost"], 6),
            "total_steps": len(trajectory["steps"]),
        }
        os.makedirs(os.path.dirname(args.trajectory), exist_ok=True)
        tmp = args.trajectory + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(trajectory, f, ensure_ascii=False, indent=2)
        os.replace(tmp, args.trajectory)

    add_step({"source": "system", "message": SYSTEM_PROMPT})
    add_step({"source": "user", "message": instruction})
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": instruction},
    ]

    for _ in range(MAX_TURNS):
        try:
            response = chat(base_url, api_key, {"model": model, "messages": messages, "tools": TOOLS}, trial_id)
        except urllib.error.HTTPError as e:
            trajectory.setdefault("extra", {})["error"] = "HTTP %d from model endpoint" % e.code
            flush()
            print("model endpoint returned HTTP %d" % e.code, file=sys.stderr)
            return 3 if e.code == 429 else 2
        except Exception as e:  # noqa: BLE001 - any transport failure ends the run
            trajectory.setdefault("extra", {})["error"] = "model endpoint unreachable: %s" % e
            flush()
            print("model endpoint unreachable: %s" % e, file=sys.stderr)
            return 2

        message = response["choices"][0]["message"]
        usage = response.get("usage") or {}
        prompt_tokens = int(usage.get("prompt_tokens") or 0)
        completion_tokens = int(usage.get("completion_tokens") or 0)
        cached_tokens = int((usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
        cost = float(usage.get("cost_usd") or 0.0)
        totals["prompt"] += prompt_tokens
        totals["completion"] += completion_tokens
        totals["cached"] += cached_tokens
        totals["cost"] += cost

        step = {
            "source": "agent",
            "model_name": response.get("model", model),
            "message": message.get("content") or "",
            "metrics": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "cached_tokens": cached_tokens,
                "cost_usd": cost,
            },
        }
        if message.get("reasoning_content"):
            step["reasoning_content"] = message["reasoning_content"]

        tool_calls = message.get("tool_calls") or []
        if tool_calls:
            messages.append({"role": "assistant", "content": message.get("content"), "tool_calls": tool_calls})
            step["tool_calls"] = []
            results = []
            for call in tool_calls:
                try:
                    arguments = json.loads(call["function"].get("arguments") or "{}")
                except ValueError:
                    arguments = {}
                step["tool_calls"].append(
                    {
                        "tool_call_id": call["id"],
                        "function_name": call["function"]["name"],
                        "arguments": arguments,
                    }
                )
                if call["function"]["name"] == "bash" and "command" in arguments:
                    output = run_bash(arguments["command"])
                else:
                    output = "[unknown tool or missing arguments]"
                messages.append({"role": "tool", "tool_call_id": call["id"], "content": output})
                results.append({"source_call_id": call["id"], "content": output})
            step["observation"] = {"results": results}
        add_step(step)
        if not tool_calls:
            break

    flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
