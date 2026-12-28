#!/usr/bin/env python3
"""A stand-in for llama-server and llama-fit-params with known best settings.

The benchmark checks real replies but charges a fixed cost per turn. One
slot wins at every width. ubatch 1024 is fastest with correct answers, and
2048 is faster still but corrupts answers. FAKE_GATE is a local port: each turn
connects and waits there until the test hangs up.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import socket
import sys


def option(name, default=None):
    return sys.argv[sys.argv.index(name) + 1] if name in sys.argv else default


def main():
    if "--fit-print" in sys.argv:
        print(f"Fake {int(option('--parallel')) * 10} {int(option('--ctx-size')) // 1024} 100")
        print("Host 0 0 0")
        return
    if "--list-devices" in sys.argv:
        print("Available devices:\n  FAKE0: Fake (8192 MiB, 8000 MiB free)")
        return
    ubatch = int(option("--ubatch-size", 512))
    cost = {512: 80, 1024: 40, 2048: 20}.get(ubatch, 150) * (4 + int(option("--parallel")))
    model = option("--alias")
    key = Path(option("--api-key-file")).read_text().strip()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, body, kind="application/json"):
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

        def do_GET(self):
            if self.path == "/turn-cost":
                return self.reply(cost)
            self.reply({"data": [{"id": model}]} if self.path == "/v1/models" else {"status": "ok"})

        def do_POST(self):
            if self.headers["Authorization"] != "Bearer " + key:
                self.send_error(401)
                return
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.path == "/tokenize":
                self.reply({"tokens": list(range(len(body["content"]) // 4))})
                return
            if gate := os.environ.get("FAKE_GATE"):
                with socket.create_connection(("127.0.0.1", int(gate))) as conn:
                    conn.recv(1)
            prompt = body["messages"][0]["content"]
            lines = prompt.splitlines()
            numbers = re.search(r"Copy records ([\d, ]+) exactly", prompt)[1].split(", ")
            text = "\n".join(lines[int(n) - 1] for n in numbers)
            if ubatch >= 2048:
                text = text.replace("a", "e")
            events = [{"choices": [{"delta": {"content": text}}]},
                      {"choices": [], "usage": {"completion_tokens": body["max_tokens"]}}]
            data = b"".join(b"data: " + json.dumps(e).encode() + b"\n\n" for e in events)
            self.reply(data + b"data: [DONE]\n\n", "text/event-stream")

    ThreadingHTTPServer.request_queue_size = 64
    ThreadingHTTPServer(("127.0.0.1", int(option("--port"))), Handler).serve_forever()


def benchmark():
    import bench

    measure = bench.measure

    def fixed_time(engine, size, turn_tokens, widths, limit=None):
        # Keep the HTTP turns and correctness checks. Host load must not
        # decide the winner or cut a candidate off before it answers.
        phases, _ = measure(engine, size, turn_tokens, widths)
        cost = json.loads(engine.call("GET", "/turn-cost"))
        total = 0
        for phase in phases:
            phase["elapsed_ms"] = cost * len(phase["first_ms"])
            total += phase["elapsed_ms"]
            if limit is not None and total > limit:
                raise bench.Slower
        return phases, total

    bench.measure = fixed_time
    bench.main(json.loads(sys.argv[2]))


if sys.argv[1:2] == ["--benchmark"]:
    benchmark()
else:
    main()
