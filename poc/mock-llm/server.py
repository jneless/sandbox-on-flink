#!/usr/bin/env python3
"""Mock OpenAI-compatible LLM endpoint for the sandbox-on-flink PoC.

It serves POST /v1/chat/completions and answers with scripted tool calls, so a real agent loop
can run without a real model. Python standard library only.

The reply depends on two things in the request:
  * the task, recognised by a keyword in the first user message;
  * the model name:
      mock-good    solves every task;
      mock-sloppy  makes a plausible mistake on every task;
      mock-flaky   answers HTTP 429 to the first request of each trial, then behaves like mock-good.

The server is stateless apart from remembering which trials mock-flaky has already rejected. The
position in a script is derived from the number of assistant turns in the request.
"""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# task keyword -> variant -> list of (reasoning, bash command)
SCRIPTS = {
    "hello.txt": {
        "good": [
            ("The file must contain exactly the greeting, so I will write it with printf.",
             "mkdir -p /app && printf 'Hello, world!\\n' > /app/hello.txt"),
            ("Let me check the file content.", "cat /app/hello.txt"),
        ],
        "sloppy": [
            ("I will just echo a greeting into the file.",
             "mkdir -p /app && echo 'hello world' > /app/hello.txt"),
        ],
    },
    "data.txt": {
        "good": [
            ("First look at the input.", "cat /app/data.txt"),
            ("Count the words and store only the number.",
             "wc -w < /app/data.txt | tr -d ' ' > /app/answer.txt"),
            ("Verify the answer file.", "cat /app/answer.txt"),
        ],
        "sloppy": [
            ("wc should give me the count.",
             "wc -l < /app/data.txt | tr -d ' ' > /app/answer.txt"),
        ],
    },
    "sum.py": {
        "good": [
            ("Read the script to find the bug.", "cat /app/sum.py"),
            ("The script subtracts instead of adding. Fix the operator.",
             "sed -i 's/a - b/a + b/' /app/sum.py"),
            ("Run it to confirm.", "python3 /app/sum.py 2 3"),
        ],
        "sloppy": [
            ("Read the script.", "cat /app/sum.py"),
            ("Run it to see what happens.", "python3 /app/sum.py 2 3"),
        ],
    },
}

_flaky_seen = set()
_flaky_lock = threading.Lock()


def estimate_tokens(text):
    return max(1, len(text) // 4)


def pick_script(messages, model):
    first_user = next((m.get("content") or "" for m in messages if m.get("role") == "user"), "")
    variant = "sloppy" if "sloppy" in model else "good"
    for keyword, variants in SCRIPTS.items():
        if keyword in first_user:
            return variants[variant]
    return None


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        print("[mock-llm] " + fmt % args, flush=True)

    def _send(self, code, body):
        data = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path in ("/healthz", "/v1/models"):
            self._send(200, {"status": "ok", "models": ["mock-good", "mock-sloppy", "mock-flaky"]})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/v1/chat/completions":
            self._send(404, {"error": "not found"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        try:
            request = json.loads(self.rfile.read(length) or b"{}")
        except ValueError:
            self._send(400, {"error": "invalid JSON"})
            return
        model = request.get("model", "mock-good")
        messages = request.get("messages") or []
        trial_id = self.headers.get("X-Sof-Trial-Id", "")

        if "flaky" in model:
            with _flaky_lock:
                first_time = trial_id not in _flaky_seen
                _flaky_seen.add(trial_id)
            if first_time:
                self._send(429, {"error": {"type": "rate_limit_error", "message": "mock rate limit"}})
                return

        script = pick_script(messages, model)
        turn = sum(1 for m in messages if m.get("role") == "assistant")
        message = {"role": "assistant"}
        if script is None:
            message["content"] = "I do not know how to do this task."
            finish = "stop"
        elif turn < len(script):
            reasoning, command = script[turn]
            message["content"] = reasoning
            message["reasoning_content"] = reasoning
            message["tool_calls"] = [
                {
                    "id": "call_%d" % (turn + 1),
                    "type": "function",
                    "function": {"name": "bash", "arguments": json.dumps({"command": command})},
                }
            ]
            finish = "tool_calls"
        else:
            message["content"] = "The task is complete."
            finish = "stop"

        prompt_tokens = sum(estimate_tokens(json.dumps(m)) for m in messages)
        completion_tokens = estimate_tokens(json.dumps(message))
        self._send(
            200,
            {
                "id": "chatcmpl-mock-%d" % (turn + 1),
                "object": "chat.completion",
                "model": model,
                "choices": [{"index": 0, "message": message, "finish_reason": finish}],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                    # A made-up price so the cost column is not empty.
                    "cost_usd": round(prompt_tokens * 3e-6 + completion_tokens * 15e-6, 6),
                },
            },
        )


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    print("[mock-llm] listening on :8000", flush=True)
    server.serve_forever()
