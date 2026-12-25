#!/usr/bin/env python3
"""A stand-in for llama-server and llama-fit-params with known best settings.

One device lock makes turns share the accelerator. Decoding several turns at
once costs more than taking them in order, every slot slows each turn, so the
best settings win at every width, ubatch 1024 is fastest, and ubatch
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
import threading
import time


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
    parallel, ubatch = int(option("--parallel")), int(option("--ubatch-size", 512))
    batch, model = int(option("--batch-size", 2048)), option("--alias")
    key = Path(option("--api-key-file")).read_text().strip()
    slots, active, lock = threading.Semaphore(parallel), [0], threading.Lock()
    cost = {512: 0.08, 1024: 0.04, 2048: 0.02}.get(ubatch, 0.15) * (1 if batch == 2048 else 1.5) * (1 + parallel / 4)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, body, kind="application/json"):
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.end_headers()
            self.wfile.write(body if isinstance(body, bytes) else json.dumps(body).encode())

        def do_GET(self):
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
            with slots:
                with lock:
                    active[0] += 1
                try:
                    # Work is done in slices, slower per slice when streams mix.
                    for _ in range(4):
                        time.sleep(cost / 4 * active[0] ** 1.6)
                finally:
                    with lock:
                        active[0] -= 1
            events = [{"choices": [{"delta": {"content": text}}]},
                      {"choices": [], "usage": {"completion_tokens": body["max_tokens"]}}]
            data = b"".join(b"data: " + json.dumps(e).encode() + b"\n\n" for e in events)
            self.reply(data + b"data: [DONE]\n\n", "text/event-stream")

    ThreadingHTTPServer.request_queue_size = 64
    ThreadingHTTPServer(("127.0.0.1", int(option("--port"))), Handler).serve_forever()


main()
