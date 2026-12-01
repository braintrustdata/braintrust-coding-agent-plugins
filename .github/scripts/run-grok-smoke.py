#!/usr/bin/env python3
"""Exercise an installed Grok plugin with loopback inference and a debug sink."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MODEL = "grok-4.1-fast"
PROMPT = "Reply with the Grok tracing smoke marker."
ANSWER = "Grok tracing smoke passed."


class Inference(BaseHTTPRequestHandler):
    def do_GET(self):
        data = json.dumps({"object": "list", "data": [
            {"id": MODEL, "object": "model", "owned_by": "xai"},
        ]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        if self.path not in ("/v1/responses", "/v1/chat/completions"):
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        if self.path == "/v1/responses":
            self.send_responses_stream()
        else:
            self.send_chat_stream()
        self.wfile.write(b"data: [DONE]\n\n")

    def send_responses_stream(self):
        message = {
            "id": "msg_test", "type": "message", "role": "assistant", "status": "completed",
            "content": [{"type": "output_text", "text": ANSWER, "annotations": []}],
        }
        response = {
            "id": "resp_test", "object": "response", "created_at": 1,
            "model": MODEL, "status": "completed", "output": [message],
            "usage": {"input_tokens": 2, "output_tokens": 1, "total_tokens": 3,
                      "input_tokens_details": {"cached_tokens": 0},
                      "output_tokens_details": {"reasoning_tokens": 0}},
        }
        events = [
            ("response.created", {"response": {**response, "status": "in_progress", "output": []}}),
            ("response.output_item.added", {"output_index": 0, "item": {
                **message, "status": "in_progress", "content": [],
            }}),
            ("response.output_text.delta", {"output_index": 0, "content_index": 0,
                                            "item_id": "msg_test", "delta": ANSWER}),
            ("response.output_item.done", {"output_index": 0, "item": message}),
            ("response.completed", {"response": response}),
        ]
        for index, (event, fields) in enumerate(events):
            chunk = {"type": event, "sequence_number": index, **fields}
            self.wfile.write(f"event: {event}\ndata: {json.dumps(chunk)}\n\n".encode())

    def send_chat_stream(self):
        for delta, reason in [({"role": "assistant", "content": ANSWER}, None), ({}, "stop")]:
            chunk = {
                "id": "chatcmpl-test", "object": "chat.completion.chunk", "created": 1,
                "model": MODEL, "choices": [{"delta": delta, "index": 0, "finish_reason": reason}],
            }
            self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())


def wait_for_trace(data_dir, trace_source):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        rows = [next(iter(json.loads(line).values()))
                for path in (data_dir / "spans").glob("*.ndjson")
                for line in path.read_text().split("\n")[:-1]]
        span_by_id = {}
        for row in rows:
            span = span_by_id.setdefault(row["span_id"], {})
            span.update(row)
        # The debug sink emits sparse merges. Find the original root and turn
        # rows for metadata and use any later merge for their completion.
        root = next((row for row in rows
                     if row.get("metadata", {}).get("trace_source") == trace_source
                     and row["span_id"] == row["root_span_id"]), None)
        turn = next((row for row in rows
                     if row.get("name", "").startswith("Turn ") and PROMPT in str(row.get("input"))), None)
        if root and turn and turn["parent_span_ids"] == [root["span_id"]]:
            completed_root = span_by_id[root["span_id"]]
            completed_turn = span_by_id[turn["span_id"]]
            has_llm = any(row.get("span_type") == "llm" for row in rows)
            if (completed_root.get("end_ms") is not None
                    and completed_turn.get("end_ms") is not None
                    and completed_root["end_ms"] >= completed_turn["end_ms"]
                    and ANSWER in json.dumps(completed_turn.get("output"))
                    and has_llm == (trace_source == "session_transcript")):
                print(f"Verified completed {trace_source} session and turn spans")
                return
        time.sleep(0.1)
    raise RuntimeError(f"Expected a completed {trace_source} trace, saw {len(rows)} span operations")


def smoke(args, home, endpoint):
    work = home / "work"
    work.mkdir()
    bin_dir = home / "bin"
    bin_dir.mkdir()
    socket = home / "bt.sock"
    data_dir = home / "data"
    wrapper = Path(__file__).resolve().parents[2] / "src/plugins/cursor/test/bt-standalone-wrapper.sh"
    shutil.copy2(wrapper, bin_dir / "bt")
    env = {
        "HOME": str(home), "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "XAI_API_KEY": "mock-inference-key", "GROK_XAI_API_BASE_URL": endpoint,
        "GROK_MODELS_BASE_URL": endpoint, "BT_DAEMON_BIN": str(args.daemon.resolve()),
        "BRAINTRUST_DAEMON_SOCKET": str(socket),
    }
    grok = str(args.grok.resolve())
    version = subprocess.check_output([grok, "--version"], env=env, text=True, timeout=15).strip()
    print(version, flush=True)
    if version.split()[:2] != ["grok", args.version]:
        raise RuntimeError(f"Expected Grok {args.version}, got {version}")
    for command in [["install", str(args.plugin.resolve()), "--trust"], ["enable", "trace-grok"]]:
        subprocess.run([grok, "plugin", *command], cwd=work, env=env, check=True, timeout=30)
    (home / ".grok/braintrust.json").write_text(json.dumps({
        "trace_to_braintrust": True,
        "route": {"auth": {"source": "environment", "org_name": "grok-smoke"},
                  "destination": {"type": "project_logs", "project_name": "grok-smoke"}},
    }))
    with subprocess.Popen([env["BT_DAEMON_BIN"], "serve", "--socket", str(socket),
                           "--data-dir", str(data_dir), "--debug-sink"], env=env) as daemon:
        try:
            deadline = time.monotonic() + 10
            while not socket.exists():
                if daemon.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("The tracing daemon did not start")
                time.sleep(0.05)
            subprocess.run([grok, "-m", MODEL, "--no-memory", "-p", PROMPT],
                           cwd=work, env=env, check=True, timeout=90)
            wait_for_trace(data_dir, args.trace_source)
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=10)
            except subprocess.TimeoutExpired:
                daemon.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grok", type=Path, required=True)
    parser.add_argument("--daemon", type=Path, required=True)
    parser.add_argument("--plugin", type=Path, required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--trace-source", choices=("session_transcript", "hook"), required=True)
    args = parser.parse_args()
    # Keep the daemon socket below the platform's Unix socket path limit.
    with tempfile.TemporaryDirectory(prefix="grok-smoke-", dir="/tmp") as temp:
        with ThreadingHTTPServer(("127.0.0.1", 0), Inference) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                smoke(args, Path(temp), f"http://127.0.0.1:{server.server_port}/v1")
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    main()
