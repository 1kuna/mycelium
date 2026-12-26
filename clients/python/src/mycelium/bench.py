"""Attempt main for one tuning trial: is one changed setting faster, with correct answers?

    python3 bench.py CONFIG

Runs the service's own engine command twice with its current settings and
twice with the candidate's, in one attempt on one device, so nothing but the
setting differs. Order: current, candidate, candidate, current. It stops as
soon as the candidate cannot win. Only a trial that ran to the end, or to a
decided loss, leaves a report: a stopped attempt leaves nothing to count.
Prompts are generated here. No caller's text is used.
"""
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import random
import secrets
import signal
import socket
import subprocess
import sys
import time

OUTPUT_TOKENS = 256
MARGIN = 4096  # the relay's own allowance for draft and batch tokens
WIDTHS = (1, 2, 4, 8)
WORDS = """amber anchor autumn basket beacon bridge candle canyon carbon cedar circle copper cotton crystal
desert dragon ember falcon forest garden ginger glacier granite harbor hazel helmet island ivory jungle kettle
ladder lagoon lantern lemon linen marble meadow mirror needle nickel ocean olive orchard oxygen paper pebble
pepper planet prairie quartz raven ribbon river saddle silver spruce summit thunder timber tunnel velvet violet
walnut willow window winter""".split()


class EngineFailed(Exception):
    pass


class WrongAnswer(Exception):
    pass


class Slower(Exception):
    pass


def now():
    return time.monotonic_ns() // 1_000_000


def question(seed, size):
    """Records spread through the whole prompt must be copied exactly, then prose follows."""
    rng = random.Random(seed)
    lines, total = [], 0
    while total < size or len(lines) < 8:
        lines.append(f"Record {len(lines) + 1}: {' '.join(rng.choices(WORDS, k=6))}")
        total += len(lines[-1]) + 1
    picks = [i * (len(lines) - 1) // 7 for i in range(8)]
    numbers = ", ".join(str(i + 1) for i in picks)
    prompt = ("\n".join(lines) + f"\n\nCopy records {numbers} exactly as written above, one per line and in that "
              "order, with no introduction. Then explain in several paragraphs how a library keeps its catalogue in order.")
    return prompt, [lines[i] for i in picks]


class Engine:
    running = None

    def __init__(self, config, steps, index):
        self.key = secrets.token_hex(32)
        self.started = now()
        directory = Path(f"run-{index}")
        directory.mkdir()
        # A launcher may unpack into its directory. Give each start a clean one.
        for path in Path.cwd().iterdir():
            if not path.name.startswith("run-") and path.name != "relay.key":
                (directory / path.name).symlink_to(path)
        (directory / "relay.key").write_text(self.key)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]
        from engine_pool import SETTINGS_FILE, device_key
        env = dict(os.environ, **config["env"], MYCE_SIDECAR_PORT=str(self.port),
                   MYCE_SIDECAR_ENGINE_PORT=str(self.port), MYCE_SIDECAR_ENGINE_URL=f"http://127.0.0.1:{self.port}",
                   ENGINE_SETTINGS=json.dumps({device_key(): steps}))
        command = [word.replace("{port}", str(self.port)) for word in config["command"]]
        self.process = Engine.running = subprocess.Popen(command, cwd=directory, env=env, start_new_session=True)
        try:
            self.wait_ready(config["health"], self.started + 1000 * config["ready_seconds"])
            self.load_ms = now() - self.started
            if not (directory / SETTINGS_FILE).exists():
                raise EngineFailed("the engine command does not start through engine_pool.py")
            launched = json.loads((directory / SETTINGS_FILE).read_text())
            self.settings, self.window = launched["settings"], launched["window"]
            self.pool, self.parallel = launched["pool"], launched["parallel"]
            self.model = json.loads(self.call("GET", "/v1/models"))["data"][0]["id"]
        except BaseException:
            self.stop()
            raise

    def wait_ready(self, path, deadline):
        while now() < deadline:
            if self.process.poll() is not None:
                raise EngineFailed(f"the engine exited with {self.process.returncode} before it was ready")
            try:
                self.call("GET", path)
                return
            except (OSError, HTTPException, EngineFailed):
                time.sleep(0.2)
        raise EngineFailed("the engine was not ready in time")

    def call(self, method, path, body=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=60)
        try:
            conn.request(method, path, body, {"Authorization": "Bearer " + self.key, "Content-Type": "application/json"})
            response = conn.getresponse()
            data = response.read()
            if response.status != 200:
                raise EngineFailed(f"{path} answered {response.status}")
            return data
        finally:
            conn.close()

    def tokens(self, prompt):
        return len(json.loads(self.call("POST", "/tokenize", json.dumps({"content": prompt})))["tokens"])

    def answer(self, prompt, expected, start, deadline):
        """Milliseconds from the phase's start to the first and last token."""
        body = dict(model=self.model, messages=[{"role": "user", "content": prompt}], max_tokens=OUTPUT_TOKENS,
                    temperature=0, seed=42, stream=True, stream_options={"include_usage": True},
                    cache_prompt=False, ignore_eos=True, reasoning_effort="none")
        left = None if deadline is None else (deadline - now()) / 1000
        if left is not None and left <= 0:
            raise Slower
        conn = HTTPConnection("127.0.0.1", self.port, timeout=left)
        text, first, usage, done = [], None, None, False
        try:
            conn.request("POST", "/v1/chat/completions", json.dumps(body),
                         {"Authorization": "Bearer " + self.key, "Content-Type": "application/json"})
            response = conn.getresponse()
            if response.status != 200:
                raise EngineFailed(f"a turn answered {response.status}")
            for line in response:
                if deadline is not None and now() > deadline:
                    raise Slower
                if not line.startswith(b"data:"):
                    continue
                if line[5:].strip() == b"[DONE]":
                    done = True
                    break
                event = json.loads(line[5:])
                usage = event.get("usage") or usage
                for choice in event.get("choices") or []:
                    if piece := (choice.get("delta") or {}).get("content"):
                        first = first or now()
                        text.append(piece)
        except socket.timeout:
            raise Slower from None
        except (OSError, HTTPException, ValueError) as exc:
            raise EngineFailed(f"a turn broke off: {type(exc).__name__}") from exc
        finally:
            conn.close()
        if not done or not usage:
            raise EngineFailed("a turn ended early")
        reply, at = "".join(text), 0
        for line in expected:
            at = reply.find(line, at)
            if at < 0:
                raise WrongAnswer("a copied record was missing or changed")
            at += len(line)
        if usage["completion_tokens"] != OUTPUT_TOKENS:
            raise WrongAnswer(f"{usage['completion_tokens']} tokens instead of {OUTPUT_TOKENS}")
        return first - start, now() - start

    def stop(self):
        # Never SIGKILL: an accelerator driver may still be unwinding.
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGTERM)
        self.process.wait()


def measure(engine, size, turn_tokens, widths, limit=None):
    """Time the same turns at each width. Give up once the total passes the limit."""
    phases, total = [], 0
    for width in widths:
        elapsed, firsts = 0, []
        for repeat in range(2 if width == 1 else 1):
            turns = [question(f"{width}/{repeat}/{i}", size) for i in range(width)]
            # The relay queues turns the pool cannot hold, and so does this.
            together = max(1, min(width, engine.parallel, (engine.pool - MARGIN) // turn_tokens))
            start = now()
            deadline = None if limit is None else start + limit - total - elapsed
            with ThreadPoolExecutor(together) as pool:
                rows = [f.result() for f in [pool.submit(engine.answer, *turn, start, deadline) for turn in turns]]
            elapsed += max(end for _, end in rows)
            firsts += [first for first, _ in rows]
        phases.append(dict(width=width, elapsed_ms=elapsed, first_ms=firsts))
        total += elapsed
    return phases, total


def main(config):
    def give_way(*_):
        # Unwinding stops the engine, which also ends any open turn.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if Engine.running and Engine.running.poll() is None:
            os.killpg(Engine.running.pid, signal.SIGTERM)
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, give_way)
    report = dict(schema=1, runs=[], stopped=None)
    size = config["prompt_bytes"]
    turn_tokens = widths = limit = None
    starts = 0
    for arm in ("incumbent", "candidate", "candidate", "incumbent"):
        steps = config[arm]
        for retry in (True, False):
            starts += 1
            try:
                engine = Engine(config, steps, starts)
                try:
                    if turn_tokens is None:
                        while True:
                            turn_tokens = engine.tokens(question("size", size)[0]) + OUTPUT_TOKENS + 256
                            if turn_tokens <= engine.window:
                                break
                            if size == 0:
                                report.update(stopped="incumbent_context_too_small",
                                              detail=f"smallest trial needs {turn_tokens} tokens, engine window is {engine.window}")
                                break
                            size = size * 3 // 4
                        if report["stopped"]:
                            break
                        report.update(prompt_bytes=size, turn_tokens=turn_tokens, output_tokens=OUTPUT_TOKENS)
                        widths = WIDTHS if config["knob"] == "parallel" else [w for w in WIDTHS if w <= engine.parallel]
                    if arm == "candidate" and engine.settings == report["runs"][0]["settings"]:
                        report["stopped"] = "same_settings"
                    else:
                        phases, total = measure(engine, size, turn_tokens, widths, limit if arm == "candidate" else None)
                        report["runs"].append(dict(arm=arm, settings=engine.settings, load_ms=engine.load_ms,
                                                   phases=phases, total_ms=total))
                        limit = limit or total
                finally:
                    engine.stop()
                break
            except Slower:
                report["stopped"] = "slower"
                break
            except (EngineFailed, WrongAnswer) as exc:
                # A download or a port can fail once. A setting that fails twice is refused.
                if retry and isinstance(exc, EngineFailed):
                    continue
                report.update(stopped=arm + ("_wrong" if isinstance(exc, WrongAnswer) else "_failed"), detail=str(exc))
                break
        if report["stopped"]:
            break
    Path("report.json").write_text(json.dumps(report))


if __name__ == "__main__":
    main(json.loads(sys.argv[1]))
