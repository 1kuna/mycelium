"""Exercise HTTPS, real attempts and preemption with a disposable two-worker queue."""
import asyncio
import base64
from collections import Counter
import contextlib
import importlib.util
import io
import ipaddress
import itertools
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch
from urllib.parse import urlsplit


def certificates(directory):
    """Serve a leaf plus intermediate, with a separately trusted root."""
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=directory, check=True, capture_output=True)

    for serial, (name, issuer) in enumerate([("root", None), ("intermediate", "root"),
                                            ("localhost", "intermediate")], start=1):
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={name}",
                "-keyout", name + ".key", "-out", "request.csr")
        extensions = "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign"
        if name == "localhost":
            extensions = "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth"
        (directory / "extensions").write_text(extensions + "\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n")
        signer = ["-CA", issuer + ".pem", "-CAkey", issuer + ".key"] if issuer else ["-signkey", "root.key"]
        openssl("x509", "-req", "-in", "request.csr", "-days", "1", "-set_serial", str(serial),
                "-extfile", "extensions", "-out", name + ".pem", *signer)
    chain = directory / "chain.pem"
    chain.write_bytes((directory / "localhost.pem").read_bytes() + (directory / "intermediate.pem").read_bytes())
    return chain


def engine(origin):
    """The fake worker stages this file as its loopback engine."""
    from aiohttp import ClientSession, web

    async def health(request):
        return web.Response(text="ready")

    async def template(request):
        return web.json_response({"prompt": json.dumps((await request.json())["messages"])})

    async def tokenize(request):
        return web.json_response({"tokens": [1, 2, 3]})

    async def chat(request):
        if "MYCE_ATTEMPT_PROOF" in os.environ or "X-Mycelium-Attempt-Proof" in request.headers:
            raise web.HTTPForbidden()
        data = await request.json()
        job = os.environ["MYCE_JOB_ID"]
        text = data["messages"][0]["content"]
        if text == "crash engine":
            os._exit(1)
        if text == "interrupt":
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            await response.write(f"data: {job}\n\n".encode())
            await asyncio.Future()
        if text == job:
            # Hold a visible stream until the test observes the planner's drain.
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            await response.write(f"data: {job}\n\n".encode())
            async with ClientSession() as client:
                async with client.post(origin + "/started", ssl=ssl.create_default_context(cafile="root.pem")) as ack:
                    ack.raise_for_status()
            await response.write(b"data: [DONE]\n\n")
            return response
        if data.get("stream"):
            return web.Response(body=b'data: {"choices":[]}\n\ndata: [DONE]\n\n', content_type="text/event-stream")
        return web.json_response({"id": job, "model": data["model"],
                                  "choices": [{"message": {"role": "assistant", "content": text}}]})

    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_post("/apply-template", template)
    app.router.add_post("/tokenize", tokenize)
    app.router.add_post("/v1/chat/completions", chat)
    web.run_app(app, host=socket.gethostbyname("localhost"), port=int(os.environ["MYCE_SIDECAR_PORT"]),
                access_log=None, shutdown_timeout=0.1)


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class RelayCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_cancels_pending_load_reports(self):
        from aiohttp import WSMsgType
        from mycelium.relay import Pool, Turn, relay

        writing = asyncio.Event()
        writes = []

        async def send(frame):
            self.assertIn("load", frame)
            writes.append(asyncio.current_task())
            if len(writes) == 2:
                writing.set()
            await asyncio.Future()

        async def messages():
            yield SimpleNamespace(type=WSMsgType.TEXT, json=lambda: {"id": 1})
            await asyncio.wait_for(writing.wait(), 1)

        async def complete(session, ws, engine, headers, request, pool, **kwargs):
            turn = Turn(1, 1, pool.window)
            await pool.admit(turn)
            pool.release(turn)

        class Socket:
            closed = False
            __aiter__ = staticmethod(messages)
            send_json = staticmethod(send)

        def pool(filename, changed):
            return Pool(8192, 4096, 1, changed)

        try:
            with patch.object(Pool, "load", side_effect=pool), patch("mycelium.relay.complete", complete):
                await relay(None, Socket(), "", {}, asyncio.Event())
            self.assertEqual(len(writes), 2)
            self.assertTrue(all(task.cancelled() for task in writes), "load reports survived disconnect")
        finally:
            for task in writes:
                task.cancel()
            await asyncio.gather(*writes, return_exceptions=True)


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class QualifiedEventsTests(unittest.TestCase):
    def test_valid_identity_precedes_output_across_all_chunk_boundaries(self):
        from mycelium.serving import InvalidEngineResponse, QualifiedEvents

        good = 'data: {"model":\r\ndata: "exact", "text": "é"}\r\n\r\n'.encode()
        wrong = b'data: {"model": "exact", "model": "other"}\n\n'
        for split in range(1, len(good)):
            with self.subTest(split=split):
                events = QualifiedEvents("exact")
                self.assertEqual(list(events.feed(good[:split])), [])
                self.assertEqual(list(events.feed(good[split:])), [good.replace(b"\r", b"")])
                with self.assertRaises(InvalidEngineResponse):
                    list(events.feed(wrong))


@unittest.skipUnless(os.name == "posix", "gateway requires POSIX locks")
class QualificationTests(unittest.TestCase):
    def setUp(self):
        from mycelium.qualification import digest

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.client = Mock(url="test")
        self.store = self.reopen()

        def shard(name):
            return dict(name=name, size_bytes=100, sha256=digest(name))

        weights = dict(repo="example/target", revision="a" * 40, quantization="Q4_K_M",
                       files=[shard(f"Target-Q4_K_M-{n:05}-of-00003.gguf") for n in range(1, 4)])
        draft = dict(repo="another/draft", revision="b" * 40, quantization="BF16",
                     files=[shard("Draft-BF16.gguf")])
        target = dict(model="Chat", native_window=1048576, reference=weights, adapters=[], processors=[],
                      tokenizer=digest("tokenizer"), template=digest("template"))
        engine = dict(source="llama.cpp", revision="c" * 40, archive=digest("archive"),
                      binary=digest("server"), environment=digest("lock"), adapter="gguf-v1")
        speculator = dict(source=digest(draft), method="draft-dflash2", depth=4,
                          kv_k="f16", kv_v="f16", verifier="target")
        self.candidate = dict(target=digest(target), weights=digest(weights), provenance="reference",
                              engine=engine, draft=speculator, kv_k="q8_0", kv_v="q8_0",
                              batch=512, microbatch=256, cores=1, threads=1, offload="all",
                              cards=1, slots=1, window=272000, flags={"fit": "off", "kv-unified": True})
        grid = {name + suffix: dict(prompt_tokens=n, output_tokens=m)
                for suffix, m in (("", 32), ("-sustained", 1024))
                for name, n in (("short", 64), ("middle", 8192), ("long", 272000 - m))}
        self.manifest = dict(schema=1, target=target, draft_sources=[draft], candidates=[self.candidate],
                             suite=digest("suite"), policy=digest("policy"), workloads=grid)
        self.hardware = dict(os="linux", arch="arm64", cpu="example", isa="asimd", backend="cuda",
                             device="accelerator", layout="unified", ram_bytes=64 << 30, device_bytes=None,
                             topology="one", driver="1", runtime="2")
        self.files = {"target/" + part["name"]: part["sha256"] for part in weights["files"]}
        self.files["draft/Draft-BF16.gguf"] = draft["files"][0]["sha256"]
        self.files["engine/archive"] = engine["archive"]
        self.files["relay.key"] = digest("private")
        self.job_id = "eval"
        self.bind_report()

    def reopen(self):
        from mycelium.qualification import QualificationStore
        return QualificationStore(self.root, self.client)

    def bind_report(self):
        from mycelium.qualification import digest
        cells = {}
        for name, bucket in self.manifest["workloads"].items():
            cells[name] = [dict(bucket, sequences=n, repeat=i, cpu_us=1000, combined_bytes=26 << 30,
                                prefill_us=1000, decode_us=i * 10, elapsed_us=1000 + i * 10)
                           for n in range(1, self.candidate["slots"] + 1) for i in range(1, 4)]
        self.report = dict(schema=1, manifest=digest(self.manifest), candidate=digest(self.candidate),
                           execution=digest(self.hardware), harness="v1", trial="one", disposition="pass",
                           cells=cells, limits=dict(combined_bytes=27 << 30, cores=1, cards=1), failures=[])

    def observe(self, *, argv=None, overrides=None):
        import hashlib
        from mycelium.qualification import sidecar_command

        device = dict(id="cuda:0", platform="cuda", fingerprint="card",
                      unified=self.hardware["layout"] == "unified", memory_bytes=self.hardware["device_bytes"])
        kind = dict(os="linux", arch="arm64", memory_layout=self.hardware["layout"])
        inventory = dict(kind=kind, ram_bytes=64 << 30, fingerprint="host", devices=[device])
        self.client.status.return_value = dict(machines=[dict(id="worker", fresh=True, inventory=inventory)])
        ref = dict(id=self.job_id, attempt=1)
        inputs = {name: dict(sha256=sha, size_bytes=100) for name, sha in self.files.items()}
        source = dict(sha256=self.candidate["engine"]["environment"], size_bytes=100)
        launch = dict(ref=ref, project="fixture", devices=["cuda:0"], cores=1, inputs=inputs,
                      source=source, variant={"isolation": "sandboxed"})
        launch["class"] = "eval"
        attempt = self.root / self.job_id
        attempt.mkdir(exist_ok=True)
        custody = dict(ref=ref, session="session", started_at="2026-12-13T09:00:00Z",
                       custody={"leader": 1, "ref": ref, "dirs": {"Root": str(attempt)}, "eval": True}, launch=launch)
        (self.root / f"{self.job_id}-1.json").write_text(json.dumps(custody))
        if argv is None:
            argv = sidecar_command(self.manifest, self.candidate, backend=device["platform"])
        sidecar = dict(ref=ref, leader=1, machine="worker", inventory="host",
                       session_sha256=hashlib.sha256(b"session").hexdigest(),
                       devices=["cuda:0"], device_fingerprints=["card"], cores=1, files=inputs,
                       port=8000, argv=[v.replace("{port}", "8000") for v in argv],
                       source=source, binary=self.candidate["engine"]["binary"])
        sidecar.update(overrides or {})
        (attempt / ".myce-eval.json").write_text(json.dumps(sidecar))
        self.accept()
        self.client.get.return_value.update(state="running", release_confirmed=False)
        self.capture()

    def capture(self):
        self.store.observe(self.job_id, self.root, {("host", ("card",)): self.hardware},
                           self.manifest, self.candidate, lambda port: self.report)

    def accept(self):
        import hashlib
        data = json.dumps(self.report).encode()
        ref = dict(sha256=hashlib.sha256(data).hexdigest(), size_bytes=len(data))
        peak = dict(attempt=1, session="session", machine="worker", memory_peak={"pools_gb": {"ram": 26}})
        self.client.get.return_value = dict(id=self.job_id, attempt=1, state="succeeded", exit_code=0,
                                            session="session", machine="worker", allocated_devices=["cuda:0"],
                                            memory_attempts=[peak],
                                            release_confirmed=True, finished_at="2026-12-13T10:00:00Z",
                                            spec={"class": "eval", "project": "fixture"},
                                            output_refs={"report.json": ref})
        return data

    def record(self):
        self.observe()
        self.accept()
        return self.store.record(self.manifest, self.hardware, self.job_id)

    def test_canonical_identity_and_complete_sources(self):
        from mycelium.qualification import digest, parse_manifest
        self.assertEqual(digest(self.manifest), digest(dict(reversed(list(self.manifest.items())))))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            parse_manifest('{"schema":1,"schema":2}')
        with self.assertRaises(ValueError):
            digest({"seconds": 1.0})
        for source in (self.manifest["target"]["reference"], *self.manifest["draft_sources"]):
            files = source["files"]
            with patch.dict(source, files=files[:-1]), self.assertRaisesRegex(ValueError, "shards"):
                self.record()
            with patch.dict(source, files=files + files), self.assertRaisesRegex(ValueError, "shards"):
                self.record()
        draft = self.manifest["draft_sources"][0]
        draft["files"][0]["sha256"] = digest("other")
        with self.assertRaisesRegex(ValueError, "draft"):
            self.record()
        self.candidate["draft"]["source"] = digest(draft)
        with self.assertRaisesRegex(ValueError, "draft/.*sha256"):
            self.record()

    def encoding(self):
        from mycelium.qualification import digest
        target = self.manifest["target"]
        ref = target["reference"]
        ref["repo"] = "ggml-org/Target-GGUF"
        self.candidate.update(target=digest(target), weights=digest(ref))
        other = dict(ref, quantization="Q8_0", files=[
            dict(name="Target-Q8_0.gguf", size_bytes=201, sha256=digest("q8"))])
        variant = dict(self.candidate, weights=digest(other), provenance="publisher-gguf")
        self.manifest.update(weight_sources=[other], candidates=[variant, self.candidate])
        return other, variant

    def test_one_model_may_use_only_paired_encodings_of_its_pinned_revision(self):
        from mycelium.qualification import _artifact_pins, digest, parse_manifest, sidecar_command
        source, variant = self.encoding()
        frozen = parse_manifest(json.dumps(self.manifest))
        argv = sidecar_command(frozen, variant)
        self.assertEqual(argv[argv.index("-m") + 1], "target/Target-Q8_0.gguf")
        self.assertEqual(argv[argv.index("--alias") + 1], "Chat")
        pins = _artifact_pins(frozen, variant)
        self.assertEqual({p for p in pins if p.startswith("target/")}, {"target/Target-Q8_0.gguf"})
        self.assertEqual(pins["target/Target-Q8_0.gguf"], digest("q8"))
        self.assertNotIn("target/Target-Q8_0.gguf", _artifact_pins(frozen, self.candidate))
        for changed in (dict(repo="ggml-org/Other"), dict(revision="d"*40),
                        dict(files=[dict(source["files"][0], name="Other-Q8_0.gguf")])):
            with patch.dict(source, changed), patch.dict(variant, weights=digest(source)), self.assertRaises(ValueError):
                parse_manifest(json.dumps(self.manifest))
        for changed in (dict(candidates=[variant]), dict(weight_sources=[]), dict(weight_sources=[source, source])):
            with patch.dict(self.manifest, changed), self.assertRaises(ValueError):
                parse_manifest(json.dumps(self.manifest))
        with patch.dict(variant, provenance="unverified"), self.assertRaises(ValueError):
            sidecar_command(self.manifest, variant)

    def test_verified_receipts_and_measurement_only_import(self):
        data = self.accept()
        with self.assertRaisesRegex(ValueError, "accepted"):
            self.store.record(self.manifest, self.hardware, "eval", data + b" ")
        for invalid in (dict(state="failed"), dict(release_confirmed=False), dict(id="other")):
            with patch.dict(self.client.get.return_value, invalid), self.assertRaisesRegex(ValueError, "accepted"):
                self.store.record(self.manifest, self.hardware, "eval", data)
        with self.assertRaisesRegex(ValueError, "historical"):
            self.store.record(self.manifest, self.hardware, "eval", data, measurement=self.report)
        with self.assertRaisesRegex(ValueError, "job output"):
            self.store.record(self.manifest, self.hardware, "eval", data)
        self.report["cells"]["long"].pop()
        with self.assertRaisesRegex(ValueError, "samples"):
            self.record()
        data = self.accept()
        self.report["disposition"] = "measured"
        recipe = self.store.record(self.manifest, self.hardware, "eval", data, measurement=self.report)
        with self.assertRaisesRegex(ValueError, "passing"):
            self.store.approve("scope", recipe, self.store.generation)
        self.client.get.side_effect = AssertionError("result expired")
        self.assertEqual(self.reopen().read(recipe)["report"], self.report)

    def test_only_complete_passes_can_be_approved(self):
        sample = self.report["cells"]["long"][0]
        for invalid in (dict(sequences=2), dict(prompt_tokens=272000)):
            with patch.dict(sample, invalid), self.assertRaisesRegex(ValueError, "capacity"):
                self.record()
        self.report["failures"] = ["wrong_answer"]
        with self.assertRaisesRegex(ValueError, "failures"):
            self.record()
        self.report["disposition"] = "fail"
        failed = self.record()
        with self.assertRaisesRegex(ValueError, "passing"):
            self.store.approve("scope", failed, self.store.generation)

    def test_required_trials_per_occupancy_and_context(self):
        self.candidate["slots"] = 2
        self.bind_report()
        cells = self.report["cells"]
        with patch.dict(cells), self.assertRaisesRegex(ValueError, "occupancy 2: 0/3"):
            for name in cells:
                cells[name] = cells[name][:3]
            self.record()
        with patch.dict(cells), self.assertRaisesRegex(ValueError, "occupancy 1: 1/3"):
            for name, samples in cells.items():
                cells[name] = [samples[0], *samples[3:5]]
            self.record()
        with patch.dict(cells), self.assertRaisesRegex(ValueError, "middle at occupancy 1: 0/3"):
            del cells["middle"]
            self.record()
        for count in (0, 2):
            missing = f"middle at occupancy 2: {count}/3"
            with patch.dict(cells, middle=cells["middle"][:3 + count]), self.assertRaisesRegex(ValueError, missing):
                self.record()
        with patch.dict(cells["middle"][-1], repeat=1), self.assertRaisesRegex(ValueError, "duplicate trial"):
            self.record()
        with patch.dict(cells["middle"][-1], prompt_tokens=64), self.assertRaisesRegex(ValueError, "context"):
            self.record()
        for name in ("combined_bytes", "cpu_us"):
            with patch.dict(cells["long"][-1]), self.assertRaisesRegex(ValueError, f"{name} for long at occupancy 2"):
                del cells["long"][-1][name]
                self.record()
        limits = self.report["limits"]
        for name in ("combined_bytes", "cores", "cards"):
            with patch.dict(limits), self.assertRaisesRegex(ValueError, name):
                del limits[name]
                self.record()
        recipe = self.record()
        with self.assertRaisesRegex(ValueError, "passing"):
            self.store.approve("scope", recipe, self.store.generation)

    def test_design_cells_are_lengths_not_labels_or_distinct_counts(self):
        grid = self.manifest["workloads"]
        with patch.dict(grid), self.assertRaisesRegex(ValueError, "short prompt × sustained"):
            del grid["short-sustained"]
            self.bind_report()
            self.record()
        for name, bucket in grid.items():
            if name.endswith("-sustained"):
                bucket["output_tokens"] = 64
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "sustained generation"):
            self.record()
        # Fill a slot via a huge output without ever testing long prefill.
        grid["long"] = dict(prompt_tokens=16384, output_tokens=32)
        grid["long-sustained"] = dict(prompt_tokens=16384, output_tokens=272000 - 16384)
        grid["short-sustained"]["output_tokens"] = 512
        grid["middle-sustained"]["output_tokens"] = 512
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "near-full prompt"):
            self.record()
        self.assertEqual(self.store.active("scope", "Chat"), (0, {}))

    def test_selected_draft_and_every_launch_option_must_match(self):
        from copy import deepcopy
        from mycelium.qualification import digest, sidecar_command

        other = deepcopy(self.manifest["draft_sources"][0])
        other["files"] = [dict(name="Other-BF16.gguf", size_bytes=100, sha256=digest("other"))]
        self.files["draft/Other-BF16.gguf"] = digest("other")
        self.manifest["draft_sources"].append(other)
        original = sidecar_command(self.manifest, self.candidate)
        self.candidate["draft"]["source"] = digest(other)
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "draft.path"):
            self.observe(argv=original)
        command = sidecar_command(self.manifest, self.candidate)
        self.assertEqual(command[command.index("--host") + 1], "127.0.0.1")
        wrong = command.copy()
        wrong[wrong.index("--batch-size") + 1] = "128"
        wrong[wrong.index("--ubatch-size") + 1] = "64"
        with self.assertRaisesRegex(ValueError, "batch"):
            self.observe(argv=wrong)
        for flag, field in (("-m", "target.path"), ("-md", "draft.path"), ("--alias", "target.model"),
                            ("--spec-type", "draft.method"), ("--spec-draft-n-max", "draft.depth"),
                            ("--spec-draft-type-k", "draft.kv_k"), ("--spec-draft-type-v", "draft.kv_v"),
                            ("-ctk", "kv_k"), ("-ctv", "kv_v"), ("-ngl", "offload"),
                            ("--batch-size", "batch"), ("--ubatch-size", "microbatch"),
                            ("--threads", "threads"), ("--parallel", "slots"), ("--ctx-size", "window"),
                            ("--port", "port"), ("--fit", "flags.fit")):
            wrong = command.copy()
            wrong[wrong.index(flag) + 1] = "other"
            with self.subTest(flag=flag), self.assertRaisesRegex(ValueError, field):
                self.observe(argv=wrong)
        with self.assertRaisesRegex(ValueError, "extra serving flags"):
            self.observe(argv=command + ["-b", "128"])
        for field, value in (("binary", digest("other")), ("inventory", "other"), ("device_fingerprints", ["other"]),
                             ("session_sha256", "other"), ("machine", "other"), ("devices", ["cuda:1"]),
                             ("cores", 2), ("ref", dict(id="other", attempt=1))):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field.removesuffix("_sha256")):
                self.observe(overrides={field: value})
        self.assertEqual(self.store.generation, 0)
        # The intended draft really was launched, and both are staged.
        self.observe()
        forged = self.accept()
        with self.assertRaisesRegex(ValueError, "job output"):
            self.store.record(self.manifest, self.hardware, self.job_id, forged)
        recipe = self.store.record(self.manifest, self.hardware, self.job_id)
        with self.assertRaisesRegex(ValueError, "passing"):
            self.store.approve("scope", recipe, self.store.generation)

    def test_attempt_and_staged_artifacts_must_match(self):
        self.observe()
        self.accept()
        for change in (dict(attempt=2), dict(machine="other"), dict(session="other"),
                       dict(allocated_devices=["fake:0"]), dict(memory_attempts=[])):
            with patch.dict(self.client.get.return_value, change), self.assertRaises(ValueError):
                self.store.record(self.manifest, self.hardware, self.job_id)
        self.job_id = "unstaged"
        self.accept()
        with self.assertRaisesRegex(ValueError, "independent launch"):
            self.store.record(self.manifest, self.hardware, self.job_id)
        with patch.dict(self.files, clear=True), self.assertRaisesRegex(ValueError, "engine.archive"):
            self.observe()
        for i, name in enumerate(self.files):
            if name == "relay.key":
                continue
            self.job_id = f"swapped-{i}"
            with patch.dict(self.files, {name: "f" * 64}), self.assertRaisesRegex(ValueError, "sha256|archive"):
                self.observe()
        self.assertEqual(self.store.generation, 0)

    def test_grid_refuses_a_spare_shard_outside_the_selected_recipe(self):
        for i, name in enumerate(("target/Extra.gguf", "draft/Other.gguf", "TARGET/Extra.GGUF")):
            self.job_id = f"extra-{i}"
            with self.subTest(name=name), patch.dict(self.files, {name: "e" * 64}), self.assertRaisesRegex(
                    ValueError, "staged artifact"):
                self.grid_recipe(self.job_id)

    def test_staging_only_receipts_cannot_survive_upgrade_as_passes(self):
        from mycelium.qualification import digest

        recipe = self.record()
        record = self.store.read(recipe)
        receipt = record["receipt"]
        launch = receipt["launch"]
        launch["files"] = launch.pop("sidecar")["files"]
        old = digest(record)
        (self.root / (old + ".record")).write_text(json.dumps(record))
        index = json.loads(self.store.index.read_bytes())
        trial, = index["trials"]
        index["trials"][trial] = old
        self.store.index.write_text(json.dumps(index))
        with self.assertRaisesRegex(ValueError, "independent launcher receipt"):
            self.reopen().approve("scope", old, self.store.generation)

    def test_discrete_peaks_cover_both_pools(self):
        from mycelium.qualification import _memory_needs
        from mycelium.qualification_run import _peaks

        self.job_id = "discrete"
        self.hardware.update(layout="discrete", device_bytes=32 << 30)
        self.bind_report()
        for row in self.report["cells"].values():
            for sample in row:
                del sample["combined_bytes"]
                sample.update(host_bytes=2 << 30, device_bytes=23 << 30)
        self.report["limits"] = dict(cores=1, cards=1, host_bytes=3 << 30, device_bytes=24 << 30)
        self.observe()
        self.accept()
        peak = self.client.get.return_value["memory_attempts"][0]["memory_peak"]
        peak["pools_gb"] = {"ram": 3}
        for device in (0, 25):
            peak["pools_gb"]["cuda:0"] = device
            with self.assertRaisesRegex(ValueError, "queue peak for cuda:0"):
                self.store.record(self.manifest, self.hardware, self.job_id)
        peak["pools_gb"]["cuda:0"] = 24
        recipe = self.store.record(self.manifest, self.hardware, self.job_id)
        receipt = self.store.read(recipe)["receipt"]
        self.assertEqual(receipt["peak_bytes"], {"ram": 3 << 30, "cuda:0": 24 << 30})
        limits = self.report["limits"]
        self.assertEqual(_memory_needs(self.hardware, limits),
                         dict(memory_gb=24, min_device_memory_gb=24, host_memory_gb=3, min_host_memory_gb=3))
        group = dict(engines=[receipt], competitor=None,
                     batches=[dict(process_rss_bytes=[4 << 30], simultaneous_rss_bytes=4 << 30)])
        total, _ = _peaks(group, self.hardware, dict(limits=limits, budget=limits))
        self.assertEqual(total, dict(host_bytes=3 << 30, device_bytes=24 << 30))

    def test_observation_requires_matching_inventory_and_current_custody(self):
        self.job_id = "changed"
        with patch.dict(self.hardware, backend="fake"), self.assertRaisesRegex(ValueError, "inventory"):
            self.observe()
        running = self.client.get.return_value
        with patch.dict(running, session="other"), self.assertRaisesRegex(ValueError, "custody"):
            self.capture()
        self.client.get.side_effect = [running, dict(running, attempt=2)]
        with self.assertRaisesRegex(ValueError, "attempt changed"):
            self.capture()
        self.client.get.side_effect = None
        (self.root / self.job_id / ".myce-eval.json").unlink()
        with self.assertRaisesRegex(ValueError, "launcher receipt"):
            self.capture()
        self.accept()
        with self.assertRaisesRegex(ValueError, "independent launch"):
            self.store.record(self.manifest, self.hardware, self.job_id)

    def test_pinned_witness_binds_the_header_and_launcher_to_one_attempt(self):
        import hashlib

        self.root = self.root / "custody"
        self.root.mkdir()
        with patch.object(self, "capture"):
            self.observe()
        path = self.root / f"{self.job_id}-1.json"
        receipt = self.root / self.job_id / ".myce-eval.json"
        record = json.loads(path.read_bytes())
        launch = record.pop("launch")
        launch.pop("inputs")
        launch.pop("source")
        raw = json.dumps(dict(Machine="worker", Session="session", Launch=launch)).encode()
        header = len(raw).to_bytes(4, "big") + raw
        sha = hashlib.sha256(header).hexdigest()
        pins = self.root.parent / "launches"
        pins.mkdir()
        pin = pins / sha
        pin.write_bytes(header)
        record.update(pin=dict(ref=record["ref"], digest=sha, bytes=len(header)), launch=dict(ref=record["ref"]))
        path.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, "launcher pin"):
            self.capture()
        sidecar = json.loads(receipt.read_bytes())
        receipt.write_text(json.dumps(dict(sidecar, launch_sha256=sha)))
        self.capture()
        pin.write_bytes(header.replace(b"worker", b"other!"))
        with self.assertRaisesRegex(ValueError, "pin.digest"):
            self.capture()
        pin.write_bytes(header[:-1])
        with self.assertRaisesRegex(ValueError, "pin.bytes"):
            self.capture()

    def test_gguf_refuses_fake_backend(self):
        from mycelium.qualification_gguf import check_suite

        plan = self.plan()
        with self.assertRaisesRegex(ValueError, "unsupported device"):
            check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], dict(self.hardware, backend="fake"))

    def test_unstaged_fake_eval_cannot_qualify_cuda(self):
        from mycelium import Client

        # The HTTPS tests need both workers immediately available. Give this
        # eval its own queue, including the post-release memory sampling period.
        if os.environ.get("MYCE_TEST_EVAL") != "1":
            cli = os.environ.get("MYCE_TEST_CLI")
            if not cli:
                self.skipTest("set MYCE_TEST_CLI to run the disposable eval")
            subprocess.run([cli, "dev", "--workers", "1", "--", "env", "MYCE_TEST_EVAL=1",
                            sys.executable, "-m", "unittest", self.id()], check=True, timeout=60)
            return
        self.client = Client(timeout=15)
        address = urlsplit(self.client.url)
        self.assertEqual(address.scheme, "http")
        self.assertTrue(ipaddress.ip_address(address.hostname).is_loopback)
        code = "import pathlib,sys; pathlib.Path('report.json').write_text(sys.argv[1])"
        job = self.client.submit({
            "name": "unstaged", "project": "fixture", "class": "eval",
            "needs": {"platform": ["fake"], "memory_gb": 1, "host_memory_gb": 1},
            "run": {"command": [sys.executable, "-c", code, json.dumps(self.report)]},
            "outputs": {"report.json": "results"},
        })
        result = self.client.wait(job["id"], timeout=30)
        self.assertEqual(result["state"], "succeeded")
        self.assertEqual(result["allocated_devices"], ["fake:0"])
        data = self.client.download_result(job["id"], "report.json", self.root / "report.json")
        self.root = self.root / "private"
        store = self.reopen()
        with self.assertRaisesRegex(ValueError, "independent launch"):
            store.record(self.manifest, self.hardware, job["id"], data.read_bytes())
        self.assertEqual(store.active("scope", "Chat"), (0, {}))

    @unittest.skipUnless(os.environ.get("MYCE_TEST_SERVING") == "1", "requires the serving integration harness")
    def test_real_launcher_receipt_and_operator_trials(self):
        from concurrent.futures import ThreadPoolExecutor
        from copy import deepcopy
        import hashlib
        import tarfile
        import urllib.request
        from mycelium import Client
        from mycelium.qualification import QualificationStore, digest, sidecar_command

        if os.environ.get("MYCE_TEST_EVAL") != "1":
            cli = os.environ["MYCE_TEST_CLI"]
            fixture = Path(__file__).parent / "fixtures" / "eval.go"
            subprocess.run(["go", "build", "-p=1", "-o", self.root / "binary", fixture], check=True)
            subprocess.run([cli, "dev", "--workers", "1", "--fake-unified-memory", "--", "env",
                            "MYCE_TEST_EVAL=1", "MYCE_TEST_SERVING=1", sys.executable,
                            "-m", "unittest", self.id()], check=True, timeout=300,
                           env=dict(os.environ, TMPDIR=str(self.root)))
            return

        client = Client(timeout=15)
        self.assertTrue(ipaddress.ip_address(urlsplit(client.url).hostname).is_loopback)
        tmp = Path(os.environ["TMPDIR"])
        queue, = tmp.glob("myce-dev-*")
        store = QualificationStore(self.root / "private", client)
        inventory = client.status(sections="machines")["machines"][0]["inventory"]
        device, = inventory["devices"]
        self.hardware.update(os=inventory["kind"]["os"], arch=inventory["kind"]["arch"],
                             backend=device["platform"], ram_bytes=inventory["ram_bytes"])
        classes = {(inventory["fingerprint"], (device["fingerprint"],)): self.hardware}
        binary = tmp / "binary"
        bundle = self.root / "runtime.tar"
        with tarfile.open(bundle, "w") as archive:
            archive.add(binary, arcname="engine/binary")
        # Independent gateways and the operator can all discover a cold
        # shard before anyone starts sending it. Count actual body reads.
        ready = threading.Barrier(3, timeout=10)
        class Uploader(Client):
            sent = 0
            joined = False

            def _file_request_once(self, method, path, data, *args, **kwargs):
                if method == "PATCH":
                    if not self.joined:
                        self.joined = True
                        ready.wait()
                    before = data.remaining
                    try:
                        return super()._file_request_once(method, path, data, *args, **kwargs)
                    finally:
                        self.sent += before - data.remaining
                return super()._file_request_once(method, path, data, *args, **kwargs)

        sha = hashlib.sha256(bundle.read_bytes()).hexdigest()
        clients = [Uploader(transfer_timeout=30) for _ in range(3)]
        with ThreadPoolExecutor(3) as senders:
            uploads = [senders.submit(c.upload_file, bundle, project="fixture", class_=kind, expected_sha256=sha)
                       for c, kind in zip(clients, ("interactive", "interactive", "eval"))]
            source = uploads[0].result()
            self.assertTrue(all(upload.result() == source for upload in uploads))
        self.assertEqual(sum(c.sent for c in clients), bundle.stat().st_size)
        self.assertEqual(client.upload_file(bundle, project="fixture", class_="eval", expected_sha256=sha), source)
        files = {".myce-source.tar": source}
        for name in (*self.files, "draft/Other-BF16.gguf"):
            path = self.root / "input"
            path.write_text(name)
            files[name] = client.upload_file(path, project="fixture", class_="eval")
        target = self.manifest["target"]
        for part in target["reference"]["files"]:
            part.update(files["target/" + part["name"]])
        draft, = self.manifest["draft_sources"]
        draft["files"][0].update(files["draft/Draft-BF16.gguf"])
        other = deepcopy(draft)
        other["files"] = [dict(name="Other-BF16.gguf", **files["draft/Other-BF16.gguf"])]
        self.manifest["draft_sources"].append(other)
        self.candidate.update(target=digest(target), weights=digest(target["reference"]),
                              slots=2, batch=128, microbatch=64)
        self.candidate["flags"].update({"cont-batching": True, "kv-unified-per-slot": self.candidate["window"]})
        self.candidate["draft"]["source"] = digest(draft)
        self.candidate["engine"].update(binary=hashlib.sha256(binary.read_bytes()).hexdigest(),
                                        environment=source["sha256"], archive=files["engine/archive"]["sha256"])
        self.bind_report()
        self.report["limits"]["combined_bytes"] = 1 << 30

        def measure(port):
            def generate(row):
                url = f"http://127.0.0.1:{port}/generate?output={row['output_tokens']}"
                with urllib.request.urlopen(url, data=b"x" * row["prompt_tokens"], timeout=5) as response:
                    self.assertEqual(response.read(), b"y" * row["output_tokens"])

            # Fake inventory and synthetic per-sample metrics. The queue
            # independently measures the real process tree's combined peak.
            with ThreadPoolExecutor(max_workers=2) as pool:
                for samples in self.report["cells"].values():
                    for row in samples:
                        row["combined_bytes"] = 32 << 20
                        list(pool.map(generate, [row] * row["sequences"]))
            return self.report

        with socket.socket() as listener:
            listener.bind(("localhost", 0))
            listener.settimeout(30)
            listener.listen()
            job = client.submit({
                "name": "witnessed", "project": "fixture", "class": "eval", "isolation": "sandboxed",
                "prepare_source": True, "files": files,
                "needs": {"platform": ["fake"], "memory_gb": 1, "host_memory_gb": 1,
                          "cpu_cores": 1, "network": True},
                "run": {"command": ["engine/binary", "wait", f"localhost:{listener.getsockname()[1]}"],
                        "sidecars": [{"name": "engine", "port": 0,
                                      "command": sidecar_command(self.manifest, self.candidate),
                                      "readiness": {"path": "/health", "timeout": "10s"}}]},
            })
            job_id = job["id"]
            conn, _ = listener.accept()
            with conn:
                live = client.get(job_id)
                custody = queue / "workers" / live["machine"] / "state" / "custody"
                from mycelium.qualification_run import _await_receipt
                record = json.loads((custody / f"{job_id}-{live['attempt']}.json").read_bytes())
                _await_receipt(Path(record["custody"]["dirs"]["Root"]), 10)
                args = (job_id, custody, classes, self.manifest, self.candidate)
                with patch.dict(self.candidate["draft"], source=digest(other)), self.assertRaisesRegex(ValueError, "draft.path"):
                    store.observe(*args, measure)
                with patch.dict(self.candidate, batch=512, microbatch=256), self.assertRaisesRegex(ValueError, "batch"):
                    store.observe(*args, measure)
                store.observe(*args, measure)
                conn.sendall(b"y")
        result = client.wait(job_id, timeout=30)
        self.assertEqual(result["state"], "succeeded")
        self.assertFalse(result.get("output_refs"))
        recipe = store.record(self.manifest, self.hardware, job_id)
        self.assertEqual(store.read(recipe)["report"], self.report)
        with self.assertRaisesRegex(ValueError, "passing"):
            store.approve("scope", recipe, store.generation)

        from mycelium.qualification_run import _round, qualify
        from mycelium.performance import measured
        artifacts = {source["sha256"]: str(bundle)}
        for name, ref in files.items():
            if name == ".myce-source.tar":
                continue
            path = self.root / ref["sha256"]
            path.write_text(name)
            artifacts[ref["sha256"]] = str(path)
        plan = self.plan()
        plan.update(machine=live["machine"], custody=str(custody), inventory=inventory["fingerprint"],
                    devices=[device["fingerprint"]], artifacts=artifacts, key=artifacts[files["relay.key"]["sha256"]])
        # A valid tar with no engine fails before the launcher can reach
        # its gate. The other attempts must not wait for the trial timeout.
        empty = self.root / "empty.tar"
        with tarfile.open(empty, "w"):
            pass
        missing = dict(files)
        missing[".myce-source.tar"] = client.upload_file(empty, project="fixture", class_="eval")
        with self.assertRaisesRegex(ValueError, "before eval launch"):
            _round(store, dict(plan, device_id=device["id"], timeout=12), self.manifest, self.candidate,
                   missing, "unused", 0, 1, True)
        # The launcher verifies the staged bytes, then the engine rejects
        # the wrong draft at startup. No main process can signal readiness.
        broken = dict(files)
        broken["draft/Draft-BF16.gguf"] = files["draft/Other-BF16.gguf"]
        with self.assertRaisesRegex(ValueError, "custody changed before engine readiness"):
            _round(store, dict(plan, device_id=device["id"], timeout=12), self.manifest, self.candidate,
                   broken, "unused", 0, 1, False)
        # A scored miss must settle before the next candidate can start.
        from mycelium.qualification_gguf import AnswerMismatch
        from mycelium.qualification_run import _stage
        staged = _stage(client, plan, self.manifest, self.candidate)
        with (patch("mycelium.qualification_run.Engine.generate", side_effect=AnswerMismatch("wrong answer")),
              patch.object(client, "wait", wraps=client.wait) as settle,
              self.assertRaisesRegex(AnswerMismatch, "trial 1.*wrong answer")):
            _round(store, dict(plan, device_id=device["id"]), self.manifest, self.candidate, *staged, 0, 1, False)
        settled, = settle.call_args.args[0]
        self.assertTrue(client.get(settled)["release_confirmed"])
        manifest_path = self.root / "manifest"
        plan_path = self.root / "plan"
        manifest_path.write_text(json.dumps(self.manifest))
        plan_path.write_text(json.dumps(plan))
        fixture = ("from mycelium import qualification_gguf, qualification_run; "
                   "qualification_gguf.BACKENDS = ('fake',); qualification_run.main()")
        output = subprocess.check_output([sys.executable, "-c", fixture, "run", manifest_path,
                                          "--plan", plan_path, "--store", store.root, "--scope", "scope"])
        recipe, = json.loads(output)
        with patch("mycelium.qualification_gguf.BACKENDS", ("fake",)), patch.object(
                client, "submit", side_effect=AssertionError("resubmitted a sealed trial")):
            self.assertEqual(qualify(store, self.manifest, plan), [recipe])
        reopened = QualificationStore(store.root, client)
        generation, recipes = reopened.eligible("scope", "Chat", classes)
        self.assertEqual((generation, list(recipes)), (3, [recipe]))
        points = recipes[recipe]["report"]["curves"]
        for mode, replicas, competitor, width in (("warm", 1, False, 2), ("warm", 2, False, 1),
                                                 ("cold", 1, True, 1), ("burst", 2, False, 2)):
            point = measured(points, mode=mode, replicas=replicas, competitor=competitor,
                             occupancy=width, workload="mixed" if mode == "burst" else "short")
            self.assertEqual(point["repeats"], 3)
            self.assertGreater(point["input_bytes"]["low"], 0)
        self.assertNotIn("needle", json.dumps(recipes))
        self.assertEqual(len(recipes[recipe]["receipt"]["rounds"]), 9)
        asyncio.run(self.serve_approved(reopened, recipe, plan))
        # Final release can precede filesystem cleanup. A delayed heartbeat
        # must not strand the transferred result as an unconfirmed exit.
        from mycelium.qualification_run import _directory_changes
        attempts = custody.parent / "attempts"
        deadline = time.monotonic() + 15
        with _directory_changes(attempts) as changed:
            while any(attempts.iterdir()):
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not changed(remaining):
                    self.fail(f"unreleased attempt trees: {list(attempts.iterdir())}")
        self.assertEqual(list((custody.parent / "preserved").glob("*.json")), [])

    async def serve_approved(self, store, recipe, plan):
        """Use the sealed grid through discovery, staging, relay and handback."""
        from aiohttp import ClientSession, TCPConnector
        from aiohttp.test_utils import TestServer
        from mycelium.qualified_gateway import QualifiedGateway
        from mycelium.workflow import Workflow

        config = self.root / "gateway.json"
        config.write_text(json.dumps(dict(project="fixture", scope="scope", store=str(store.root),
                                          probes=["plan"], artifacts="artifacts.json")))
        (self.root / "artifacts.json").write_text(json.dumps(plan["artifacts"]))
        cert = certificates(self.root)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, self.root / "localhost.key")
        trust = ssl.create_default_context(cafile=self.root / "root.pem")
        args = SimpleNamespace(qualified_config=config, state_file=self.root / "gateway.state",
                               cert=cert, startup_timeout=90, idle_seconds=7200)
        gateway = QualifiedGateway(store.client, args, "caller")
        server = TestServer(gateway.app(), handler_cancellation=True)
        await server.start_server(ssl=tls)
        try:
            args.origin = f"https://localhost:{server.port}"
            url = args.origin + "/v1"
            async with ClientSession(connector=TCPConnector(ssl=trust)) as http:
                async with Workflow.open(url, "caller", "Chat", ssl=trust) as scope:
                    def messages(word):
                        return [dict(role="system", content="4"), dict(role="user", content=word)]

                    # A raw request that opts out of waiting initiates the load.
                    body = dict(model="Chat", context=262144, max_tokens=8, stream=True, messages=messages("first"))
                    headers = {"Authorization": "Bearer caller", **scope.headers}
                    async with http.post(url + "/chat/completions", headers=headers, json=body) as reply:
                        self.assertEqual(reply.status, 503)
                        self.assertEqual(reply.headers["X-Mycelium-Admission"], "waiting")

                    async def ask(word):
                        async with scope.chat(messages(word), context=262144, max_tokens=8, stream=True) as reply:
                            data = await reply.text()
                            self.assertEqual(reply.headers["X-Mycelium-Recipe"], recipe)
                            self.assertIn(f'"content":"{word}"', data)
                            self.assertTrue(data.endswith("data: [DONE]\n\n"))
                            return reply.status

                    pool, = gateway.pools()
                    child, = pool.published
                    self.assertEqual(await asyncio.wait_for(asyncio.gather(ask("alpha"), ask("bravo")), 90), [200, 200])
                    # Reconnect the original relay and its open workflow using
                    # the queue's public parent projection and the local journal.
                    port = server.port
                    await server.close()
                    gateway = QualifiedGateway(store.client, args, "caller")
                    server = TestServer(gateway.app(), port=port, handler_cancellation=True)
                    await server.start_server(ssl=tls)
                    self.assertEqual(await ask("next"), 200)
                    pool, = gateway.pools()
                    self.assertEqual(pool.published, {child})
                job = await asyncio.to_thread(store.client.wait, child, timeout=30)
                self.assertEqual((job["state"], job["starts"], job["release_confirmed"]), ("cancelled", 1, True))
                for path in gateway.directory.glob("*.json"):
                    self.assertNotIn("bravo", path.read_text())
        finally:
            await server.close()

    @staticmethod
    def photo(text, fmt="png", size=(64, 24)):
        from io import BytesIO
        from PIL import Image, ImageDraw
        image = Image.new("RGB", size, "white")
        ImageDraw.Draw(image).text((1, 1), text, fill="black")
        file = BytesIO()
        image.save(file, format=fmt.upper())
        url = f"data:image/{fmt};base64," + base64.b64encode(file.getvalue()).decode()
        return [dict(role="user", content=[dict(type="image_url", image_url=dict(url=url)),
                                          dict(type="text", text="Copy the digits.")])]

    def reader(self):
        from mycelium.qualification import digest
        target = self.manifest["target"]
        target.update(model="Reader", processors=[digest("projector")])
        self.candidate["target"] = digest(target)
        self.candidate["flags"]["image-min-tokens"] = 1024
        self.files["processor/vision.gguf"] = digest("projector")
        self.manifest["workloads"]["ocr"] = dict(image_format="png", image_pixels=64 * 24,
                                                   prompt_tokens=1100, output_tokens=6)

    def plan(self):
        from mycelium.qualification import digest
        suite = {}
        for name, bucket in self.manifest["workloads"].items():
            suite[name] = []
            for i in range(4):
                answer = f"needle{i}"
                question = " " * (i * 50) + answer + " " * (150 - i * 50)
                case = dict(messages=[dict(role="system", content=str(bucket["prompt_tokens"])),
                                      dict(role="user", content=question)], expected=answer, finish="stop")
                if fmt := bucket.get("image_format"):
                    label = str(18562 + i)
                    case.update(messages=self.photo(label, fmt), expected=label)
                if "min_output_tokens" in bucket:
                    case["reasoning_effort"] = "high"
                if name == "long" and i < 3:
                    case["retrieval"] = ["start", "middle", "end"][i]
                    case["messages"][1]["content"] = " " * (i * 75) + answer + " " * (150 - i * 75)
                suite[name].append(case)
        policy = dict(limits=dict(combined_bytes=1 << 30), budget=dict(combined_bytes=4 << 30),
                      replicas=2, compute=True)
        screening = []
        if self.manifest["target"]["processors"]:
            screening.append(dict(messages=self.photo("45632"), expected="45632"))
            policy["screening"] = digest(screening)
        self.manifest.update(suite=digest(suite), policy=digest(policy))
        return dict(trial="grid", timeout=60, project="fixture", hardware=self.hardware, suite=suite, policy=policy,
                    inventory="host", machine="worker", devices=["card"], **({"screening": screening} if screening else {}))

    def test_permanent_binding_and_trial_identity(self):
        from mycelium.qualification import digest
        recipe = self.record()
        generation = self.store.generation
        self.assertEqual(self.record(), recipe)
        self.assertEqual(self.store.generation, generation)
        self.report["limits"]["combined_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.record()
        self.job_id = "trial-reused"
        with self.assertRaisesRegex(ValueError, "conflicting qualification trial"):
            self.record()
        self.store.revoke(recipe)
        self.store = self.reopen()
        self.manifest["target"]["template"] = digest("new template")
        self.candidate["target"] = digest(self.manifest["target"])
        self.bind_report()
        self.job_id = "changed-model"
        with self.assertRaisesRegex(ValueError, "already bound"):
            self.record()

    def grid_recipe(self, trial="grid", machine="worker", peak_bytes=1 << 30, device="cuda:0", on_round=None):
        from copy import deepcopy
        from mycelium.qualification import _sources, digest, sidecar_command
        from mycelium.qualification_gguf import _features
        from mycelium.qualification_run import _schedule, qualify

        plan = self.plan()
        plan.update(trial=trial, machine=machine, artifacts={})
        self.bind_report()
        # This archival observation supplies only the launcher witness.
        self.report["disposition"] = "measured"
        self.report["cells"].pop("ocr", None)
        self.observe()
        self.accept()
        observed = json.loads(self.store._launch_path(self.client.get.return_value).read_bytes())["launch"]
        worker, = self.client.status.return_value["machines"]
        if device != "cuda:0":
            plan["device_id"] = device
            cards = worker["inventory"]["devices"]
            cards.append(dict(cards[0], id=device))

        def run(store, plan, manifest, candidate, files, token, repeat, n, compute):
            if on_round:
                on_round(candidate)
            engines = []
            for i in range(n):
                launch = deepcopy(observed)
                job = f"eval-{candidate['weights'][:8]}-{repeat}-{n}-{compute}-{i}"
                launch["allocation"]["job"] = launch["sidecar"]["ref"]["id"] = job
                launch["allocation"]["machine"] = machine
                launch["allocation"]["devices"] = launch["sidecar"]["devices"] = [device]
                launch["sidecar"].update(machine=machine, exec_us=100 + i * 20, ready_us=200 + i * 20)
                if candidate != self.candidate:
                    witness = launch["sidecar"]
                    witness["files"] = {p: ref for p, ref in witness["files"].items() if not p.startswith("target/")}
                    for part in _sources(manifest, candidate)["target"]["files"]:
                        witness["files"]["target/" + part["name"]] = dict(size_bytes=part["size_bytes"], sha256=part["sha256"])
                    witness["argv"] = [a.replace("{port}", str(witness["port"])) for a in
                                       sidecar_command(manifest, candidate, backend=self.hardware["backend"])]
                # Split the requested total between the worker charge and
                # the shards in this launch. A one-byte breach must fail.
                charged = peak_bytes - sum(ref["size_bytes"] for name, ref in launch["sidecar"]["files"].items()
                                           if name.endswith(".gguf"))
                engines.append(dict(launch=launch, staging_us=50, launch_rss_bytes=1 << 20,
                                    peak_bytes=dict(ram=charged), finished_at="finished"))
            competitor = None
            if compute:
                competitor = dict(allocation=dict(job=f"compete-{repeat}", machine=machine, devices=[]),
                                  peak_bytes=dict(ram=1 << 28), finished_at="finished", command=digest("compute"),
                                  load_cpu_us=100)
            batches = []
            grid = manifest["workloads"]
            for mode, width, names in _schedule(grid, candidate["slots"], n):
                turns = [dict(grid[name], workload=name, features=_features(plan["suite"][name][0]),
                              engine=i, prefill_us=10, decode_us=20,
                              first_us=10, elapsed_us=30, draft_tokens=10, accepted_tokens=6,
                              start_us=12 if i and mode == "stagger" else 0)
                         for i in range(n) for name in names]
                for turn in turns:
                    if "min_output_tokens" in turn:
                        turn["output_tokens"] = turn.pop("min_output_tokens") + repeat
                    if "image_format" in turn:
                        turn["features"].append("image-" + turn.pop("image_format"))
                        turn["rendered_tokens"] = turn["prompt_tokens"]
                batches.append(dict(mode=mode, occupancy=width, turns=turns, elapsed_us=turns[-1]["start_us"]+30,
                                    cpu_us=10*n, process_cpu_us=[10]*(n+int(compute)),
                                    process_rss_bytes=[100]*(n+int(compute)),
                                    simultaneous_rss_bytes=100*(n+int(compute)), disk_bytes=1000, scratch_bytes=5))
            return dict(repeat=repeat, engines=engines, competitor=competitor, batches=batches,
                        preparation_us=95, released_us=90, observed_ready_us=240, load_us=150)

        with patch.dict(worker, id=machine), patch("mycelium.qualification_run._stage", return_value=({}, "key")), patch(
                "mycelium.qualification_run._round", run):
            recipes = qualify(self.store, self.manifest, plan)
        return recipes[0] if len(recipes) == 1 else recipes

    def test_wrong_alternate_does_not_discard_reference_or_retry_on_reopen(self):
        from mycelium.qualification import digest
        from mycelium.qualification_gguf import AnswerMismatch
        from mycelium.qualification_run import qualify

        _, alternate = self.encoding()
        measured = Counter()

        def score(candidate):
            measured[digest(candidate)] += 1
            if candidate == alternate:
                raise AnswerMismatch("wrong answer")

        with patch("mycelium.qualification_run.verify_encodings", return_value="publisher/base"):
            previous, wrong = self.grid_recipe("old")
            self.store.approve_all("scope", [previous, wrong], self.store.generation)
            with patch("sys.stderr") as notice:
                passed = self.grid_recipe(on_round=score)
                self.assertIn(digest(alternate), str(notice.write.call_args_list))
            self.assertEqual(measured, {digest(self.candidate): 9, digest(alternate): 1})
            self.assertEqual(self.store.read(passed)["report"]["candidate"], digest(self.candidate))
            self.store = self.reopen()
            self.assertEqual(list(self.store.active("scope", "Chat")[1]), [previous])
            with self.assertRaisesRegex(ValueError, "revoked"):
                self.store.approve("scope", wrong, self.store.generation)
            with patch("sys.stderr"), patch("mycelium.qualification_run._stage") as stage:
                self.assertEqual(qualify(self.store, self.manifest, self.plan()), [passed])
                stage.assert_not_called()
                with self.assertRaisesRegex(ValueError, "another device"):
                    qualify(self.store, self.manifest, dict(self.plan(), device_id="cuda:2"))
            self.assertEqual(len(self.grid_recipe("fresh")), 2)

            def interrupted(candidate):
                if candidate == alternate:
                    raise ValueError("unreleased")
            with self.assertRaisesRegex(ValueError, "unreleased"):
                self.grid_recipe("interrupted", on_round=interrupted)
            with self.assertRaisesRegex(AnswerMismatch, "reference"):
                self.grid_recipe("bad-reference", on_round=Mock(side_effect=AnswerMismatch("reference")))
            with self.assertRaisesRegex(AnswerMismatch, "fresh trial"):
                qualify(self.store, self.manifest, dict(self.plan(), trial="bad-reference"))

    def test_alternate_publication_requires_verified_origin_and_matching_reference(self):
        from mycelium.performance import TurnProfile
        from mycelium.qualification import digest
        from mycelium.qualification_run import validate_grid
        source, variant = self.encoding()
        with (patch("mycelium.qualification_run.verify_encodings", side_effect=ValueError("unverified")),
              self.assertRaisesRegex(ValueError, "unverified")):
            self.grid_recipe()
        self.assertEqual(self.store.generation, 0)
        with patch("mycelium.qualification_run.verify_encodings", return_value="publisher/base") as check:
            reference, encoded = self.grid_recipe()
            self.assertEqual(self.grid_recipe(), [reference, encoded])
            check.assert_called_once()
        record = self.reopen().read(encoded)
        self.assertEqual(record["report"]["candidate"], digest(variant))
        self.assertEqual(record["receipt"]["reference_recipe"], reference)
        self.assertEqual(record["receipt"]["published_base"], "publisher/base")
        self.store.approve_all("team", [reference, encoded], self.store.generation)
        self.assertEqual(set(self.store.active("team", "Chat")[1]), {reference, encoded})
        worker, = self.client.status.return_value["machines"]
        worker.update(lending=True, sample=dict(free_cpus=2, pools=[dict(pool="ram", free_bytes=4 << 30)]))

        def preview(choices):
            self.assertEqual(len(choices), 2)
            for route in choices:
                route["forecast"] = dict(wait_us=0, setup_us=0 if route["recipe"] == cached else 5000,
                                         service=route["placement_cost"]["rows"][0])

        for cached in (encoded, reference):
            route, = self.store.serving_routes("team", "Chat", 8192, {("host", ("card",)): self.hardware},
                project="fixture", preview=preview, turn=TurnProfile(frozenset({"chat"}), 52, 12))
            self.assertEqual(route["recipe"], cached)
            self.assertEqual(route["target"], self.candidate["target"])
            selected = source if cached == encoded else self.manifest["target"]["reference"]
            self.assertEqual(route["sources"]["target"], selected)
            self.assertEqual({k for k in route["preview_files"] if k.startswith("target/")},
                             {"target/" + f["name"] for f in selected["files"]})
        with patch.dict(record["receipt"], reference_recipe=encoded), self.assertRaisesRegex(ValueError, "reference"):
            validate_grid(record, reference=self.store.read(reference))
        with patch.dict(record["receipt"], published_base="another"), self.assertRaisesRegex(ValueError, "publisher"):
            validate_grid(record, reference=self.store.read(reference))
        (self.root / (reference + ".record")).write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "digest"):
            self.reopen().read(encoded)

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "install the vision extra")
    def test_projector_and_image_counts_are_part_of_the_measured_grid(self):
        from mycelium.qualification import digest, sidecar_command
        from mycelium.qualification_gguf import check_suite
        from mycelium.qualification_run import validate_grid

        self.reader()
        for option in ({"mmproj": False}, {"mmproj": True}, {"image-min-tokens": -1}, {"image-max-tokens": 2}):
            with patch.dict(self.candidate["flags"], option), self.assertRaises(ValueError):
                sidecar_command(self.manifest, self.candidate)
        plan = self.plan()
        cases = plan["suite"]["ocr"]
        for case in cases:
            case["expected"] = "same"
        self.manifest["suite"] = digest(plan["suite"])
        with self.assertRaisesRegex(ValueError, "distinct"):
            check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware, plan["screening"])
        plan = self.plan()
        case = plan["suite"]["ocr"][0]
        with self.assertRaisesRegex(ValueError, "screening"):
            check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware)
        reworded = self.photo("45632")
        reworded[0]["content"][-1]["text"] = "Read the number."
        for change in (dict(expected="45632"), dict(messages=self.photo("45632")), dict(messages=reworded)):
            with patch.dict(case, change), self.assertRaisesRegex(ValueError, "held out"):
                self.manifest["suite"] = digest(plan["suite"])
                check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware, plan["screening"])
        disclosed = [dict(role="system", content="Reply with " + case["expected"]), *case["messages"]]
        split = self.photo(case["expected"])
        split[0]["content"][1:] = [dict(type="text", text=piece) for piece in ("Join these", "185", "62")]
        disguised = self.photo(case["expected"])
        disguised[0]["content"][1]["text"] = "Report one eight five six two."
        for change in (dict(messages=disclosed), dict(messages=split), dict(messages=disguised)):
            with patch.dict(case, change), self.assertRaisesRegex(ValueError, "OCR"):
                self.manifest["suite"] = digest(plan["suite"])
                check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware, plan["screening"])
        for item in plan["suite"]["ocr"]:
            item["logit_bias"] = {"22": 100}
        self.manifest["suite"] = digest(plan["suite"])
        with self.assertRaisesRegex(ValueError, "OCR"):
            check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware, plan["screening"])
        plan = self.plan()
        with self.assertRaisesRegex(ValueError, "screening"):
            check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware, [])
        record = self.reopen().read(self.grid_recipe())
        group = record["receipt"]["rounds"][0]
        launch = group["engines"][0]["launch"]["sidecar"]
        self.assertEqual(launch["argv"][launch["argv"].index("--mmproj") + 1], "processor/vision.gguf")
        self.assertEqual(record["report"]["limits"]["combined_bytes"], 1 << 30)
        self.assertNotIn("data:image/", json.dumps(record))
        self.assertNotIn('"45632"', json.dumps(record))
        with patch.dict(launch["files"]["processor/vision.gguf"], sha256=digest("other")):
            with self.assertRaisesRegex(ValueError, "processor"):
                validate_grid(record)
        turn = next(t for b in group["batches"] for t in b["turns"] if t["workload"] == "ocr")
        for change in (dict(rendered_tokens=1), dict(features=["chat"]), dict(image_pixels=2000)):
            with patch.dict(turn, change), self.assertRaisesRegex(ValueError, "image count"):
                validate_grid(record)

    def test_reasoning_lengths_are_supplemental_and_measured_on_replay(self):
        from mycelium.qualification import _design_cells, digest
        from mycelium.qualification_gguf import check_suite
        from mycelium.qualification_run import validate_grid

        grid = self.manifest["workloads"]
        grid["reason"] = dict(prompt_tokens=48, min_output_tokens=32, output_tokens=96)
        with patch.dict(grid), self.assertRaisesRegex(ValueError, "short prompt × short"):
            del grid["short"]
            _design_cells(grid, self.candidate["window"])
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "fixed"):
            self.record()
        plan = self.plan()
        for change in (dict(reasoning_effort="none"), dict(finish="length"), dict(retrieval="start")):
            with self.subTest(change=change):
                for case in plan["suite"]["reason"]:
                    case.update(change)
                self.manifest["suite"] = digest(plan["suite"])
                with self.assertRaisesRegex(ValueError, "reasoning"):
                    check_suite(self.manifest, self.candidate, plan["suite"], plan["policy"], self.hardware)
                plan = self.plan()
        recipe = self.grid_recipe()
        record = self.reopen().read(recipe)
        point, = [p for p in record["report"]["curves"]
                  if p["workload"] == "reason" and p["replicas"] == 1 and not p["competitor"]]
        self.assertEqual(point["output_tokens"], dict(low=32, median=33, high=34, count=3))
        batches = record["receipt"]["rounds"][0]["batches"]
        turn, = [t for b in batches for t in b["turns"] if t["workload"] == "reason"]
        for count in (31, 97, 32.0):
            with patch.dict(turn, output_tokens=count), self.assertRaisesRegex(ValueError, "context count"):
                validate_grid(record)

    def test_matching_cards_keep_separate_trials_and_withdrawals(self):
        from mycelium.client import _normalize
        from mycelium.qualification_run import _spec, qualify

        first = self.grid_recipe("first")
        self.job_id = "twin-eval"
        twin = self.grid_recipe("twin", device="cuda:1")
        self.store.approve_all("scope", [first, twin], self.store.generation)
        plan = dict(self.plan(), trial="first", device_id="cuda:1")
        with self.assertRaisesRegex(ValueError, "another device"):
            qualify(self.store, self.manifest, plan)
        self.assertEqual(qualify(self.store, self.manifest, dict(plan, trial="twin")), [twin])
        args = (plan, self.manifest, self.candidate, {}, 4321, "control")
        engine = _normalize(_spec(*args, compute=False))
        self.assertEqual(engine["needs"]["gpu"]["devices"], ["cuda:1"])
        self.assertEqual(engine["needs"]["min_host_memory_gb"], 1)
        self.assertFalse(engine["needs"].get("memory_gb"))
        # The launcher exposes only the awarded card at process ordinal zero.
        # -ngl all alone silently runs on CPU when CUDA initialization fails.
        for backend, device in (("cuda", "CUDA0"), ("metal", "MTL0"), ("xpu", "SYCL0")):
            with self.subTest(backend=backend), patch.dict(plan["hardware"], backend=backend):
                command = _spec(*args, compute=False)["run"]["sidecars"][0]["command"]
                self.assertEqual(command[command.index("--device") + 1], device)
                self.assertEqual(command[command.index("--spec-draft-device") + 1], device)
                self.assertEqual(command[command.index("--spec-draft-ngl") + 1], "all")
        self.assertNotIn("gpu", _normalize(_spec(*args, compute=True))["needs"])
        generation = self.store.generation
        coverage, = self.store._load()["coverage"]
        with patch("mycelium.qualification_run._stage") as stage:
            with self.assertRaisesRegex(ValueError, "device"):
                qualify(self.store, self.manifest, dict(plan, trial="other", device_id="cuda:2"))
            stage.assert_not_called()
            stage.return_value = ({}, "key")
            with patch("mycelium.qualification_run._round", side_effect=ValueError("wrong answer")):
                with self.assertRaisesRegex(ValueError, "wrong answer"):
                    qualify(self.store, self.manifest, dict(plan, trial="recheck"))
        self.assertEqual(list(self.reopen().active("scope", "Chat")[1]), [first])
        # A concurrent measurement on the unaffected card may still seal.
        self.assertEqual(self.store._commit(self.store.read(first), coverage=coverage, started=generation), first)
        with self.assertRaisesRegex(ValueError, "withdrawn during"):
            self.store._commit(self.store.read(twin), coverage=coverage, started=generation)

    def test_slot_plan_fits_one_measured_engine_per_machine(self):
        from mycelium.qualification import sidecar_command

        self.candidate["flags"].update({"cont-batching": True, "kv-unified-per-slot": 272000})
        narrow = self.grid_recipe("one", peak_bytes=1 << 29)
        peer = self.grid_recipe("other", machine="peer", peak_bytes=1 << 29)
        self.job_id = "wide"
        self.candidate["slots"] = 2
        wide = self.grid_recipe("two")
        argv = sidecar_command(self.manifest, self.candidate)
        self.assertEqual(argv[argv.index("--ctx-size") + 1], "544000")
        self.assertEqual(argv[argv.index("--parallel") + 1], "2")
        self.assertIn("--cont-batching", argv)
        self.assertIn("--kv-unified", argv)
        self.assertIn("draft-dflash2", argv)
        self.store.approve_all("team", [wide, narrow, peer], self.store.generation)
        machines = self.client.status.return_value["machines"]
        pool = dict(pool="ram", free_bytes=2 << 30, interactive_reserve_bytes=1 << 30)
        machines[0].update(lending=True, sample=dict(free_cpus=1, pools=[pool]))
        machines.append(dict(machines[0], id="peer"))
        classes = {("host", ("card",)): self.hardware}

        def plan(window=272000, method="draft-dflash2"):
            self.client.status.reset_mock()
            generation, engines = self.store.slot_plan("team", "Chat", classes, window, method)
            self.client.status.assert_called_once_with(sections="machines")
            self.assertEqual(generation, self.store.generation)
            return {name: item["recipe"] for name, item in engines.items()}

        self.assertEqual(plan(), {"worker": wide, "peer": peer})
        from mycelium.qualification_run import main
        probe = self.root / "probe.json"
        probe.write_text(json.dumps(dict(inventory="host", devices=["card"], hardware=self.hardware)))
        argv = ["qualification", "plan", "--store", str(self.root), "--scope", "team", "--plan", str(probe),
                "--model", "Chat", "--window", "272000", "--draft-method", "draft-dflash2"]
        with patch.object(sys, "argv", argv), patch("mycelium.qualification_run.Client", return_value=self.client), \
                patch("builtins.print") as output:
            main()
        engines = json.loads(output.call_args.args[0])["engines"]
        self.assertEqual({k: v["recipe"] for k, v in engines.items()}, {"worker": wide, "peer": peer})
        self.assertTrue(all("slots" not in item for item in engines.values()))
        self.client.submit.assert_not_called()
        self.assertEqual(plan(method=None), {})
        self.assertEqual(plan(window=8192), {})
        pool["free_bytes"] -= 1
        self.assertEqual(plan(), {"worker": narrow, "peer": peer})
        pool["free_bytes"] = 20 << 30
        machines[1]["disabled"] = "off"
        self.assertEqual(plan(), {"worker": wide})
        machines[0]["devices_off"] = {"cuda:0": "maintenance"}
        self.assertEqual(plan(), {})
        del machines[0]["devices_off"]
        pool["pressure"] = True
        self.assertEqual(plan(), {})
        pool["pressure"] = False
        self.store.revoke(wide)
        self.assertEqual(plan(), {"worker": narrow})

    def test_shared_curves_and_combined_budget(self):
        from mycelium.performance import measured, replay, training_samples
        from mycelium.qualification_run import _aggregate
        self.candidate["slots"] = 2
        recipe = self.grid_recipe()
        record = self.store.read(recipe)
        points = record["report"]["curves"]
        training = list(training_samples({recipe: record}))
        self.assertEqual(len({r["route"] for r in training}), 6)
        self.assertTrue(all(group["completed"] == 0 for group in replay(training, [])["groups"].values()))

        def point(n, width):
            return measured(points, mode="warm", replicas=n, competitor=False, occupancy=width, workload="long")
        self.assertEqual(point(1, 2)["replicas"], 1)
        self.assertEqual(point(2, 1)["occupancy"], 1)
        self.assertEqual(point(2, 1)["elapsed_us"], dict(median=30, low=30, high=30, count=6))
        self.assertEqual(point(2, 1)["aggregate_milli_tps"], 64 * 10**9 // 30)
        self.assertEqual(point(1, 2)["decode_milli_tps"], 32 * 10**9 // 20)
        with self.assertRaisesRegex(ValueError, "unmeasured"):
            point(3, 1)
        receipt = record["receipt"]
        policy, rounds = receipt["policy"], receipt["rounds"]
        def check():
            _aggregate(self.manifest, self.candidate, self.hardware, policy, rounds)
        sidecar = rounds[0]["engines"][0]["launch"]["sidecar"]
        args = sidecar["argv"]
        for flag in ("--device", "--spec-draft-device", "--spec-draft-ngl"):
            start = args.index(flag)
            with self.subTest(flag=flag), patch.dict(sidecar, argv=args[:start] + args[start + 2:]):
                with self.assertRaisesRegex(ValueError, "device|draft.offload"):
                    check()
        with patch.dict(policy["budget"], combined_bytes=(2 << 30) - 1), self.assertRaisesRegex(ValueError, "combined peak"):
            check()
        with patch.dict(rounds[3]["engines"][1]["launch"]["allocation"], devices=["cuda:1"]), self.assertRaises(ValueError):
            check()
        cold = measured(points, mode="cold", replicas=2, competitor=False, occupancy=1, workload="short")
        self.assertEqual(cold["load_us"]["median"], 150)
        self.assertEqual(cold["total_us"]["median"], 95 + 150 + 30)
        with patch.dict(rounds[3]["engines"][1]["launch"]["sidecar"], exec_us=201), self.assertRaisesRegex(
                ValueError, "concurrent cold load"):
            check()
        with patch.dict(rounds[-1]["competitor"], load_cpu_us=0), self.assertRaisesRegex(ValueError, "competing"):
            check()
        batch = rounds[3]["batches"][1]
        with patch.dict(batch["turns"][0], prefill_us=31), self.assertRaisesRegex(ValueError, "phase"):
            check()
        with patch.dict(batch["turns"][1], start_us=31), self.assertRaisesRegex(ValueError, "overlap"):
            check()
        with patch.dict(rounds[3], batches=rounds[3]["batches"][:-1]), self.assertRaises(ValueError):
            check()
        rounds.pop()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            check()

    def test_unified_grid_covers_mapped_weights_without_billing_the_competitor_to_the_engine(self):
        from mycelium.qualification import _serving_job
        from mycelium.qualification_run import _aggregate, _peaks, validate_grid
        record = self.store.read(self.grid_recipe(peak_bytes=1 << 27))
        policy, rounds = (record["receipt"][key] for key in ("policy", "rounds"))
        group = rounds[-1]
        batch = group["batches"][-1]
        # On unified hardware clean mapped pages can be resident without
        # appearing in the worker's physical footprint.
        batch.update(process_rss_bytes=[1 << 29, 1 << 30], simultaneous_rss_bytes=1 << 30)
        total, engine = _peaks(group, self.hardware, policy)
        self.assertEqual(total["combined_bytes"], 3 << 29)
        self.assertEqual(engine["combined_bytes"], 1 << 29)
        with self.assertRaisesRegex(ValueError, "curves|envelope"):
            validate_grid(record)
        _, limits = _aggregate(self.manifest, self.candidate, self.hardware, policy, rounds)
        record["report"]["limits"] = limits
        job = _serving_job("fixture", self.manifest, self.candidate, record, group["engines"][0]["launch"])
        self.assertEqual(job["needs"]["min_host_memory_gb"], .5)
        # Three target shards and a draft can be resident alongside
        # accelerator pages which appear only in the worker counter.
        with patch.dict(group["engines"][0]["peak_bytes"], ram=1 << 29):
            _, peak = _peaks(group, self.hardware, policy)
            self.assertEqual(peak["combined_bytes"], (1 << 29) + 400)
        with (patch.dict(group["engines"][0]["peak_bytes"], ram=(1 << 30) - 399),
              self.assertRaisesRegex(ValueError, "per-job")):
            _peaks(group, self.hardware, policy)
        with (patch.dict(group["engines"][0], launch_rss_bytes=3 << 28),
              patch.dict(batch, process_rss_bytes=[100, 100], simultaneous_rss_bytes=200)):
            total, peak = _peaks(group, self.hardware, policy)
            self.assertEqual(peak["combined_bytes"], 3 << 28)
            self.assertEqual(total["combined_bytes"], (3 << 28) + (1 << 30))
        with patch.dict(group["engines"][0], launch_rss_bytes=0), self.assertRaisesRegex(ValueError, "launch_rss"):
            _peaks(group, self.hardware, policy)
        with patch.dict(policy["budget"], combined_bytes=(3 << 29) - 1), self.assertRaisesRegex(ValueError, "combined peak"):
            _peaks(group, self.hardware, policy)
        with patch.dict(policy["limits"], combined_bytes=(1 << 30) - 1), self.assertRaisesRegex(ValueError, "per-job"):
            _peaks(group, self.hardware, policy)
        for rss in (None, [1], [True, 1 << 30], [0, 1 << 30], [1, 2], [1 << 31, 1]):
            with self.subTest(rss=rss), patch.dict(batch, process_rss_bytes=rss), self.assertRaisesRegex(ValueError, "RSS"):
                _peaks(group, self.hardware, policy)

    def test_timed_turns_cover_independent_references_before_extra_requests(self):
        from mycelium.qualification_run import _measure

        cases = self.plan()["suite"]["long"]
        grid = {"long": self.manifest["workloads"]["long"]}
        schedule = [("warm", 1, ["long"]), ("warm", 2, ["long", "long"])]
        for replicas, count in ((1, 3), (2, 4)):
            engines = [Mock() for _ in range(replicas)]
            for engine in engines:
                engine.generate.side_effect = lambda *_: dict(start_us=0, first_us=10, elapsed_us=20)
            custody = [dict(custody=dict(leader=1))] * replicas
            sample = dict(cpu=[5] * replicas, rss=[1] * replicas, disk_bytes=1, scratch_bytes=0)
            plan = dict(suite={"long": cases[:count]})
            with (patch.dict(sys.modules, psutil=Mock()),
                  patch("mycelium.qualification_run._schedule", return_value=schedule),
                  patch("mycelium.qualification_run._probe", side_effect=[
                      dict(sample, rss=[2] * replicas), sample, dict(sample, rss=[3] * replicas)])):
                batches = _measure(engines, custody, plan, dict(slots=2), grid, 1)
                self.assertEqual([b["process_rss_bytes"] for b in batches], [[2] * replicas, [3] * replicas])
            paired = []
            for engine in engines:
                seen = [call.args[0]["expected"] for call in engine.generate.call_args_list]
                self.assertCountEqual(seen, [case["expected"] for case in cases[:count]])
                paired.extend(seen[1:3])
            self.assertEqual(len(set(paired)), 2 * replicas)

    def test_serialized_pair_stops_before_the_next_measurement(self):
        from mycelium.qualification_run import _measure

        engine = Mock()
        engine.generate.side_effect = [dict(start_us=0, first_us=t, elapsed_us=t + 10) for t in (10, 25)]
        custody = [dict(custody=dict(leader=1))]
        sample = dict(cpu=[5], rss=[1], disk_bytes=1, scratch_bytes=0)
        schedule = [("warm", 2, ["long", "long"]), ("warm", 1, ["short"])]
        with (patch.dict(sys.modules, psutil=Mock()),
              patch("mycelium.qualification_run._schedule", return_value=schedule),
              patch("mycelium.qualification_run._probe", return_value=sample)):
            with self.assertRaisesRegex(ValueError, "occupancy 2, long.*lost parallelism"):
                _measure([engine], custody, self.plan(), dict(slots=2), self.manifest["workloads"], 0)
        self.assertEqual(engine.generate.call_count, 2)

    def test_short_lived_neighbor_invalidates_measurement(self):
        from mycelium.qualification_run import _unchanged_custody
        plan = dict(custody=str(self.root / "custody"))
        directory = Path(plan["custody"])
        directory.mkdir()
        jobs = [dict(id="measured", attempt=1)]
        (directory / "measured-1.json").write_text(json.dumps(dict(ref=jobs[0])))
        with _unchanged_custody(plan, jobs):
            pass
        with self.assertRaisesRegex(ValueError, "custody changed"):
            with _unchanged_custody(plan, jobs):
                neighbor = directory / "neighbor-1.json"
                neighbor.write_text(json.dumps(dict(ref=dict(id="neighbor", attempt=1))))
                neighbor.unlink()

    def test_recheck_failure_withdraws_prior_pass(self):
        from mycelium.qualification_run import qualify

        classes = {("host", ("card",)): self.hardware}
        other = self.grid_recipe("other", machine="peer")
        self.store.approve("one", other, self.store.generation)
        for i, failure in enumerate((ValueError("wrong answer"), ValueError("per-job envelope"), OSError("lost custody"))):
            old = self.grid_recipe(f"pass-{i}")
            for scope in ("one", "two"):
                self.store.approve(scope, old, self.store.generation)
            machines = self.client.status.return_value["machines"]
            machines.append(dict(machines[0], id="peer"))
            generation, routes = self.store.eligible("one", "Chat", classes)
            self.assertEqual(set(routes), {old, other})
            index = self.store._load()
            coverage, = [key for key, recipes in index["coverage"].items() if old in recipes]
            plan = dict(self.plan(), trial=f"recheck-{i}")
            attempts = failure
            if i == 1:
                attempts = routes[old]["receipt"]["rounds"]
                attempts[0]["engines"][0]["peak_bytes"]["ram"] += 1
            with patch("mycelium.qualification_run._stage", return_value=({}, "key")), patch(
                    "mycelium.qualification_run._round", side_effect=attempts), self.assertRaisesRegex(
                        type(failure), str(failure)):
                qualify(self.store, self.manifest, plan)
            self.store = self.reopen()
            self.assertEqual(list(self.store.eligible("one", "Chat", classes)[1]), [other])
            self.assertEqual(self.store.eligible("two", "Chat", classes)[1], {})
            with self.assertRaisesRegex(ValueError, "withdrawn during"):
                self.store._commit(self.store.read(old), coverage=coverage, started=generation)
            with self.assertRaisesRegex(ValueError, "revoked"):
                self.store.approve("one", old, self.store.generation)
            with self.assertRaisesRegex(ValueError, "revoked"):
                qualify(self.store, self.manifest, dict(plan, trial=f"pass-{i}"))

    def test_prior_grid_without_residency_stays_readable_but_cannot_serve(self):
        from mycelium.qualification import digest
        from mycelium.qualification_run import qualify
        recipe = self.grid_recipe()
        record = self.store.read(recipe)
        record["report"].update(schema=4, harness="gguf-grid-v4", trial="older")
        for group in record["receipt"]["rounds"]:
            for engine in group["engines"]:
                del engine["launch_rss_bytes"]
            for batch in group["batches"]:
                del batch["process_rss_bytes"]
        record["receipt"]["sha256"] = digest(record["report"])
        old = self.store._commit(record)
        index = self.store._load()
        index["active"] = {"scope": {"Chat": [old]}}
        self.store._save(index)
        reopened = self.reopen()
        self.assertEqual(reopened.read(old), record)
        self.assertEqual(reopened.serving_catalog("scope"), {})
        self.assertEqual(reopened.active("scope", "Chat")[1], {})
        with self.assertRaisesRegex(ValueError, "passing recipe"):
            reopened.approve("scope", old, reopened.generation)
        with self.assertRaisesRegex(ValueError, "conflicting qualification trial"):
            qualify(reopened, self.manifest, dict(self.plan(), trial="older"))

    def test_backend_drift_and_second_model(self):
        from mycelium.qualification import digest
        first = self.grid_recipe()
        self.store.approve("scope", first, self.store.generation)
        self.manifest["target"]["model"] = "Other"
        self.candidate["target"] = digest(self.manifest["target"])
        self.hardware["driver"] = "2"
        self.job_id = "second"
        second = self.grid_recipe()
        self.store.approve("scope", second, self.store.generation)
        classes = {("host", ("card",)): self.hardware}
        self.assertEqual(self.reopen().eligible("scope", "Chat", classes)[1], {})
        self.assertEqual(list(self.reopen().eligible("scope", "Other", classes)[1]), [second])
        with patch.dict(self.hardware, backend="xpu"):
            self.assertEqual(self.store.eligible("scope", "Other", classes)[1], {})
        self.assertEqual(list(self.store.active("scope", "Chat")[1]), [first])
        peer = self.grid_recipe("peer", machine="peer")
        self.store.approve("scope", peer, self.store.generation)
        machine, = self.client.status.return_value["machines"]
        missing = dict(machine, inventory=dict(machine["inventory"], devices=None))
        with patch.dict(self.client.status.return_value, machines=[missing, dict(machine, id="peer")]):
            self.assertEqual(list(self.store.eligible("scope", "Other", classes)[1]), [peer])

    def test_stream_reference_and_slot_failures(self):
        from mycelium.qualification_gguf import Engine
        from threading import Event
        def model(path):
            if path == "/props":
                return dict(total_slots=1)
            return dict(data=[dict(id="Chat", meta=dict(n_ctx=272000, n_ctx_train=272000))])
        with patch.object(Engine, "_probe", side_effect=model):
            with patch.dict(self.candidate, slots=2), self.assertRaisesRegex(ValueError, "parallelism"):
                Engine(1, "key", "Chat", self.candidate, 1)
            engine = Engine(1, "key", "Chat", self.candidate, 1)
            with patch.dict(self.candidate, window=262144), patch.dict(
                    self.candidate["flags"], {"kv-unified-per-slot": 272000}):
                Engine(1, "key", "Chat", self.candidate, 1)
                self.candidate["flags"]["kv-unified-per-slot"] += 1
                with self.assertRaisesRegex(ValueError, "window"):
                    Engine(1, "key", "Chat", self.candidate, 1)
        bucket = self.manifest["workloads"]["long"]
        case = dict(messages=[], expected="needle", finish="stop")
        def check(delta, times=(1, 10001, 12001), prefix=(), **timings):
            event = dict(model="Chat", choices=[dict(delta=delta, finish_reason=case["finish"], index=0)],
                         usage=dict(prompt_tokens=bucket["prompt_tokens"], completion_tokens=32),
                         timings=dict(prompt_n=bucket["prompt_tokens"], predicted_n=32, prompt_ms=10,
                                      predicted_ms=2, draft_n=3, draft_n_accepted=1))
            event["timings"].update(timings)
            with patch("mycelium.qualification_gguf.HTTPConnection") as conn, patch(
                    "mycelium.qualification_gguf.micros", side_effect=times):
                response = conn.return_value.getresponse.return_value
                response.status = 200
                response.__iter__.return_value = [*prefix, b"data: " + json.dumps(event).encode(), b"data: [DONE]"]
                return engine.generate(case, bucket, Event())
        self.assertEqual(check(dict(content="needle"), prefix=[b":\n", b"\n", b": ping\r\n"])["first_us"], 10000)
        with self.assertRaisesRegex(ValueError, "malformed stream"):
            check(dict(content="needle"), prefix=[b"error: failed\n"])
        from mycelium.qualification_gguf import AnswerMismatch
        with self.assertRaisesRegex(AnswerMismatch, "answer"):
            check(dict(content="wrong retrieval"))
        for times in ((1, 5, 10), (1, 9000, 13001), (1, 10001, 11001)):
            with self.assertRaisesRegex(ValueError, "phase"):
                check(dict(content="needle"), times)
        self.assertEqual(check(dict(content="needle"), (1, 11001, 12001))["elapsed_us"], 12000)
        with patch.dict(bucket, image_format="png", image_pixels=1024), patch.object(engine, "_probe") as probe:
            probe.return_value = dict(object="response.input_tokens", input_tokens=bucket["prompt_tokens"] - 1)
            with self.assertRaisesRegex(ValueError, "image count"):
                check(dict(content="needle"))
            probe.return_value["input_tokens"] += 1
            self.assertEqual(check(dict(content="needle"))["rendered_tokens"], bucket["prompt_tokens"])
        case.update(expected=dict(name="find", arguments=dict(id=42)), finish="tool_calls")
        tool = dict(index=0, function=dict(name="find", arguments='{"id":41}'))
        with self.assertRaisesRegex(ValueError, "tool arguments"):
            check(dict(tool_calls=[tool]))
        tool["function"]["arguments"] = '{"id":42}'
        self.assertEqual(check(dict(tool_calls=[tool]))["accepted_tokens"], 1)
        case["reasoning_effort"] = "high"
        delta = dict(tool_calls=[tool], reasoning_content="computed 42")
        bucket = dict(prompt_tokens=224, output_tokens=64)
        with self.assertRaisesRegex(ValueError, "context count"):
            check(delta)
        bucket.update(min_output_tokens=31)
        row = check(delta)
        self.assertEqual(row["output_tokens"], 32)
        self.assertNotIn("min_output_tokens", row)
        with self.assertRaisesRegex(ValueError, "missing reasoning"):
            check(dict(tool_calls=[tool]))
        for bad in (dict(predicted_n=33), dict(predicted_n=32.0), dict(cache_n=1)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "context count"):
                check(delta, **bad)

    def test_slot_headroom_is_measured_but_never_offered_to_the_caller(self):
        from mycelium.gguf import Refusal
        from mycelium.qualification import sidecar_command

        self.candidate.update(slots=2)
        flags = self.candidate["flags"]
        flags.update({"cont-batching": True, "kv-unified-per-slot": 272256})
        recipe = self.grid_recipe("padded")
        self.store.approve_all("team", [recipe], self.store.generation)
        classes = {("host", ("card",)): self.hardware}
        route, = self.store.serving_routes("team", "Chat", 272000, classes, project="fixture")
        self.assertEqual(route["window"], 272000)
        with self.assertRaises(Refusal) as raised:
            self.store.serving_routes("team", "Chat", 272001, classes, project="fixture")
        self.assertEqual(raised.exception.details["max_context"], 272000)
        command = route["job"]["run"]["sidecars"][0]["command"]
        self.assertEqual(command[command.index("--ctx-size") + 1], "544512")
        self.assertEqual(command[command.index("--kv-unified-per-slot") + 1], "272256")
        for limit in (271999, 1048577, "272256", True):
            with patch.dict(flags, {"kv-unified-per-slot": limit}), self.assertRaisesRegex(ValueError, "slot"):
                sidecar_command(self.manifest, self.candidate)
        # A fixed partition still needs the measured headroom for drafts.
        flags["kv-unified"] = False
        self.job_id = "split-eval"
        split = self.grid_recipe("split")
        self.store.approve_all("split", [split], self.store.generation)
        route, = self.store.serving_routes("split", "Chat", 272000, classes, project="fixture")
        command = route["job"]["run"]["sidecars"][0]["command"]
        self.assertIn("--no-kv-unified", command)
        self.assertEqual(command[command.index("--ctx-size") + 1], "544512")
        self.assertEqual(route["window"], 272000)
        del flags["kv-unified"]
        with self.assertRaisesRegex(ValueError, "slot"):
            sidecar_command(self.manifest, self.candidate)

    def test_held_out_forecasts(self):
        from mycelium.performance import replay
        training, turns = [], []
        for size, prompt in (("short", 80), ("long", 8000)):
            for shared in (False, True):
                bucket = size + str(shared)
                for route, decode in (("a", 10), ("b", 20)):
                    training.append(dict(id=bucket + route, bucket=bucket, route=route,
                                         prompt_tokens=prompt, output_tokens=100, prefill_us=prompt, decode_us=100*decode))
                for i in range(20):
                    output = 90 if i % 2 else 110
                    wait, setup = i * 5, 200 if i % 3 else 0
                    base = prompt + wait + setup
                    arrival = dict(id=bucket + str(i), bucket=bucket, size=size, shared=shared, cold=bool(setup),
                                   burst=bool(wait), budget=200, prompt_tokens=prompt,
                                   routes=dict(a=dict(wait_us=wait, setup_us=setup+950),
                                               b=dict(wait_us=wait, setup_us=setup)))
                    result = dict(output_tokens=output, elapsed_us=dict(a=base+950+10*output, b=base+20*output))
                    turns.append((arrival, result))
        score = replay(training, turns)
        self.assertEqual(set(score), {"groups"})
        for group in score["groups"].values():
            self.assertNotIn("passed", group)
            self.assertEqual((group["completed"], group["wins"], group["known_length_wins"]), (20, 10, 20))
            self.assertEqual(group["known_length_errors"]["p90"], 0)
        for invalid in (float("nan"), float("inf")):
            # A valid chosen route cannot turn a missing comparison into a win.
            bad = [(a, dict(r, elapsed_us=dict(r["elapsed_us"], b=invalid))) for a, r in turns]
            with self.subTest(elapsed=invalid), self.assertRaisesRegex(ValueError, "elapsed"):
                replay(training, bad)
            with patch.dict(turns[0][0]["routes"]["b"], wait_us=invalid), self.assertRaisesRegex(ValueError, "arrival"):
                replay(training, turns)
            with patch.dict(training[1], decode_us=invalid), self.assertRaisesRegex(ValueError, "training"):
                replay(training, turns)
            with patch.dict(turns[0][1], output_tokens=invalid), self.assertRaisesRegex(ValueError, "output"):
                replay(training, turns)
        # The predicted completion for A remains accurate while B finishes much earlier.
        for factor in (None, 1 / 3, .99):
            paired = []
            for arrival, result in turns:
                elapsed = result["elapsed_us"]["a"]
                actual = {"a": elapsed}
                if factor:
                    actual["b"] = round(elapsed * factor)
                paired.append((arrival, dict(result, elapsed_us=actual)))
            score = replay(training, paired)
            group = score["groups"]["short_solo"]
            self.assertEqual(group["wins"], 0)
            self.assertEqual(group["paired"], 20 if factor else 0)
            if factor == 1 / 3:
                self.assertAlmostEqual(group["route_regret"]["median"], 2, places=2)
        paired[0][1]["elapsed_us"].pop("b")
        self.assertEqual(replay(training, paired)["groups"]["short_solo"]["paired"], 19)
        sparse = replay(training, turns[-1:])["groups"]["long_shared"]
        self.assertEqual((sparse["completed"], sparse["paired"]), (1, 1))
        self.assertNotIn("passed", sparse)
        with self.assertRaisesRegex(ValueError, "overlaps"):
            replay(training, turns + turns[:1])
        slow = [dict(t, prefill_us=t["prefill_us"]*3, decode_us=t["decode_us"]*3) for t in training]
        self.assertGreater(replay(slow, turns)["groups"]["short_solo"]["errors"]["median"], .20)
        for arrival, result in turns[:3]:
            result["elapsed_us"] = {}
        score = replay(training, turns)
        self.assertEqual(score["groups"]["short_solo"]["errors"]["p90"], float("inf"))
        self.assertLess(score["groups"]["long_shared"]["errors"]["p90"], .40)
        self.assertEqual(replay(training[:-1], turns)["groups"]["long_shared"]["errors"]["p90"], float("inf"))

    def test_replay_interpolates_between_measured_lengths(self):
        from mycelium.performance import replay
        training = [dict(id=prompt, bucket="case", route="worker", prompt_tokens=prompt, output_tokens=10,
                         prefill_us=prefill, decode_us=decode)
                    for prompt, prefill, decode in [(100, 100, 20), (300, 900, 60)]]
        arrivals = []
        for length in (50, 200, 400):
            arrival = dict(id=length, bucket="case", size="short", shared=False, cold=False,
                           burst=False, budget=5, prompt_tokens=length, routes=dict(worker=dict(wait_us=1, setup_us=2)))
            arrivals.append((arrival, dict(output_tokens=5, elapsed_us={"worker": 100})))
        report = replay(training, arrivals)["groups"]["short_solo"]
        self.assertEqual([t["predicted_us"] for t in report["turns"]], [113, 523, 933])

    def test_replay_preserves_an_omitted_output_limit(self):
        from mycelium.performance import replay

        # The two lengths have equal total service time on A. An explicit
        # budget scales the longer measurement to a 55-token estimate.
        training = [dict(id=i, bucket="chat", route=route, prompt_tokens=100, output_tokens=n,
                         prefill_us=10, decode_us=decode)
                    for i, (route, n, decode) in enumerate([("a", 10, 100), ("a", 100, 100), ("b", 55, 80)])]
        arrival = dict(id="plain", bucket="chat", size="short", shared=False, cold=False,
                       burst=False, prompt_tokens=100, routes={r: dict(wait_us=0, setup_us=0) for r in "ab"})
        result = dict(output_tokens=55, elapsed_us=dict(a=65, b=90))
        turns = [(arrival, result), (dict(arrival, id="null", budget=None), result),
                 (dict(arrival, id="capped", budget=200), result)]
        group = replay(training, turns)["groups"]["short_solo"]
        self.assertEqual([(t["choice"], t["predicted_us"]) for t in group["turns"]],
                         [("b", 90), ("b", 90), ("a", 65)])
        with self.assertRaisesRegex(ValueError, "arrival"):
            replay(training, [(dict(arrival, budget=0), result)])

    def test_replay_prices_the_same_turn_as_the_gateway(self):
        from mycelium.performance import replay

        # Arrival bytes differ from the token approximation. The engine
        # that reports the fastest prefill also has the longest relay delay.
        training = []
        for route, first, elapsed in (("near", 20, 120), ("far", 150, 250)):
            for n, jitter in enumerate((0, 0, 20)):
                training.append(dict(id=(route, n), bucket="chat", route=route, prompt_tokens=100,
                                     input_bytes=900, output_tokens=100, prefill_us=10 if route == "far" else 20,
                                     decode_us=100, first_us=first, elapsed_us=elapsed + jitter))
        training.append(dict(id="tiny", bucket="chat", route="near", prompt_tokens=90,
                             input_bytes=400, output_tokens=100, prefill_us=5, first_us=5,
                             decode_us=5, elapsed_us=10))
        arrival = dict(id="query", bucket="chat", size="short", shared=False, cold=False,
                       burst=False, budget=80, prompt_tokens=90, input_bytes=900,
                       routes={route: dict(wait_us=0, setup_us=0) for route in ("far", "near")})
        result = dict(output_tokens=80, elapsed_us=dict(near=100, far=230))
        turn, = replay(training, [(arrival, result)])["groups"]["short_solo"]["turns"]
        self.assertEqual((turn["choice"], turn["predicted_us"]), ("near", 100))
        # An already learned mean applies only in the observed byte band.
        lengths = {("chat", frozenset(), (900).bit_length()): (60, 3)}
        turns = [(arrival, result), (dict(arrival, id="repeat"), result)]
        group = replay(training, turns, output_lengths=lengths)["groups"]["short_solo"]
        self.assertEqual([t["predicted_us"] for t in group["turns"]], [40, 40])
        self.assertEqual(group["known_length_errors"]["median"], 0)

        # Overlapping completion ranges prefer the earlier first token.
        training[1]["elapsed_us"] = training[2]["elapsed_us"] = 500
        turn, = replay(training, [(arrival, result)])["groups"]["short_solo"]["turns"]
        self.assertEqual((turn["choice"], turn["predicted_us"]), ("near", 480))


    def test_scope_and_concurrent_revocation(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        original = self.grid_recipe()
        self.store.approve("one", original, self.store.generation)
        self.hardware["driver"] = "2"
        with self.assertRaisesRegex(ValueError, "report"):
            self.record()
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "conflicting launch"):
            self.grid_recipe()
        self.job_id = "driver-update"
        second = self.grid_recipe()
        self.store.approve("one", second, self.store.generation)
        generation, recipes = self.store.active("one", "Chat")
        self.assertEqual(set(recipes), {original, second})
        self.assertEqual(self.store.active("one", "chat")[1], {})
        self.assertEqual(self.store.active("two", "Chat")[1], {})
        other = self.reopen()
        race = Barrier(2)

        def revoke():
            race.wait()
            other.revoke(original)

        with ThreadPoolExecutor(1) as pool:
            done = pool.submit(revoke)
            race.wait()
            try:
                self.store.approve("two", original, generation)
            except ValueError as exc:
                self.assertIn("stale", str(exc))
            done.result()
        store = self.reopen()
        self.assertEqual(set(store.active("one", "Chat")[1]), {second})
        self.assertEqual(store.active("two", "Chat")[1], {})
        with self.assertRaisesRegex(ValueError, "revoked"):
            store.approve("two", original, store.generation)

    def test_crash_before_index_replace_and_stale_approval(self):
        from mycelium.checkpoint import _atomic_local

        def interrupt(path, data):
            if path == self.store.index:
                raise OSError("interrupted")
            _atomic_local(path, data)

        with patch("mycelium.qualification._atomic_local", interrupt), self.assertRaises(OSError):
            self.grid_recipe()
        store = self.reopen()
        self.assertEqual(store.active("one", "Chat"), (0, {}))
        orphan, = self.root.glob("*.record")
        with self.assertRaisesRegex(ValueError, "uncommitted"):
            store.approve("one", orphan.stem, 0)
        recipe = self.grid_recipe()
        generation = store.generation
        with patch("mycelium.qualification._atomic_local", interrupt), self.assertRaises(OSError):
            store.approve("one", recipe, generation)
        self.reopen().revoke(recipe)
        with self.assertRaisesRegex(ValueError, "stale"):
            store.approve("one", recipe, generation)
        self.assertEqual(self.reopen().active("one", "Chat")[1], {})
        orphan.write_text("{}")
        with self.assertRaisesRegex(ValueError, "digest"):
            store.read(recipe)

    def test_lost_revocation_reply(self):
        from mycelium.checkpoint import _atomic_local

        def lose_reply(path, data):
            _atomic_local(path, data)
            raise OSError("interrupted")

        recipe = self.grid_recipe()
        self.store.approve("scope", recipe, self.store.generation)
        generation = self.store.generation
        with patch("mycelium.qualification._atomic_local", lose_reply), self.assertRaises(OSError):
            self.store.revoke(recipe)
        reopened = self.reopen()
        reopened.revoke(recipe)
        self.assertEqual(reopened.active("scope", "Chat"), (generation + 1, {}))
        with self.assertRaisesRegex(ValueError, "stale"):
            reopened.approve("scope", recipe, generation)


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class StartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_load_time_keeps_fractional_grant_across_year_boundary(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        client = self.one_worker()
        running = client.get.side_effect
        client.get.side_effect = lambda job: dict(
            running(job), assigned_at="2026-12-31T19:00:00.750000001-05:00",
        )
        # 2027-01-01T00:00:01.25Z, half a second after grant.
        with self.gateway(client, keys={"set": ["engine"]}, clock=lambda: 1798761601.25) as pool:
            pool.loading["engine"] = time.monotonic() - 2
            app = web.Application()
            app.router.add_get("/replica/{job}/{attempt}", pool.connect)
            async with TestClient(TestServer(app)) as http:
                async with http.ws_connect("/replica/engine/1", headers={
                    "Authorization": "Bearer " + pool.state.relay_key,
                }):
                    self.assertEqual(pool.state.reload_ms["engine"], 500)
                    self.assertEqual(pool.state.cold_ms, 500)

    async def test_relay_reports_one_outage_and_its_recovery(self):
        errors = io.StringIO()
        await self.relay_outage(errors)
        self.assertEqual(errors.getvalue().splitlines(), [
            "serving relay: gateway unavailable, retrying",
            "serving relay: gateway connection restored",
        ])

    async def test_relay_recovers_when_stderr_is_closed(self):
        errors = io.StringIO()
        errors.close()
        await self.relay_outage(errors)

    async def relay_outage(self, errors):
        from mycelium import relay

        session = MagicMock()
        session.__aenter__.return_value = session
        socket = MagicMock()
        socket.__aenter__.return_value = Mock(close_code=1000)
        session.ws_connect.side_effect = [OSError("private address"), OSError("private address"), socket]

        async def stop_relay(session, ws, engine, headers, stopping, *, qualified):
            stopping.set()

        async def retry(wake, timeout):
            wake.close()
            raise asyncio.TimeoutError

        env = {"MYCE_SIDECAR_ENGINE_URL": "http://engine.invalid", "MYCE_JOB_ID": "job", "MYCE_ATTEMPT": "1"}
        with (patch.dict(os.environ, env, clear=True),
              patch.object(relay, "gateway_identity", return_value=(None, {})),
              patch.object(relay.signal, "signal"),
              patch.object(relay, "ClientSession", return_value=session),
              patch.object(relay.asyncio, "wait_for", retry),
              patch.object(relay, "relay", stop_relay),
              contextlib.redirect_stderr(errors)):
            await relay.main("https://gateway.invalid")

        self.assertEqual(session.ws_connect.call_count, 3)

    def test_startup_timeout_help_describes_what_waits(self):
        from mycelium.serving import main

        output = io.StringIO()
        with patch.object(sys, "argv", ["mycelium.serving", "--help"]), contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as exit:
                main()
        self.assertEqual(exit.exception.code, 0)
        help_text = " ".join(output.getvalue().split())
        self.assertIn("engine replacement", help_text)
        self.assertIn("qualified admission waits", help_text)

    async def test_idle_deadlines_do_not_wait_for_periodic_maintenance(self):
        from mycelium.serving import Gateway, PoolState, maintain

        clock = asyncio.get_running_loop().time
        client = self.one_worker()
        with tempfile.TemporaryDirectory() as root:
            state = PoolState(Path(root, "state"), client, "fixture")
            state.keys = {"set": ["chat", "worker"]}
            state.workflow_only = {"worker"}
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1, idle=8, clock=clock)
            now = clock()
            state.activity["chat"] = now - 7.9
            pool.workflows.update("open", dict(model="demo", used=True, until=now + 0.2, child="worker"))
            released = {}
            done = asyncio.Event()
            retire = pool.retire

            async def observed(child):
                released[child] = clock()
                await retire(child)
                if not pool.published:
                    done.set()

            pool.retire = observed
            async with maintain(pool.admission, lambda: [pool], pool.wake, interval=30):
                await asyncio.wait_for(done.wait(), 2)
            self.assertGreaterEqual(released["chat"], now + 0.1)
            self.assertGreaterEqual(released["worker"], now + 0.2)
            client.get.assert_not_called()
            client.status.assert_not_called()

    async def test_engine_maintenance_reports_retrying_after_a_failure(self):
        from mycelium.serving import maintain

        ran = asyncio.Event()
        wake = asyncio.Event()
        errors = io.StringIO()

        async def fail():
            ran.set()
            raise OSError("private storage path")

        pool = SimpleNamespace(expire_idle=fail)
        with patch("mycelium.serving.idle_delays", return_value=()), contextlib.redirect_stderr(errors):
            async with maintain(asyncio.Lock(), lambda: [pool], wake, interval=30):
                await asyncio.wait_for(ran.wait(), 2)
                ran.clear()
                wake.set()
                await asyncio.wait_for(ran.wait(), 2)
        output = errors.getvalue()
        self.assertEqual(output.splitlines().count("serving: engine maintenance failed, retrying"), 1)
        self.assertNotIn("private storage path", output)

    async def test_engine_maintenance_retries_with_unwritable_stderr(self):
        from mycelium.serving import maintain

        for failure in (OSError("closed descriptor"), ValueError("closed stream")):
            with self.subTest(failure=type(failure).__name__):
                wake = asyncio.Event()
                settled = asyncio.Event()
                expire_idle = AsyncMock(side_effect=[OSError("queue unavailable"), None])

                async def attempt():
                    try:
                        await expire_idle()
                    finally:
                        if expire_idle.await_count == 1:
                            wake.set()
                        else:
                            settled.set()

                pool = SimpleNamespace(expire_idle=attempt)
                stderr = Mock()
                stderr.write.side_effect = failure
                with patch("mycelium.serving.idle_delays", return_value=()), contextlib.redirect_stderr(stderr):
                    async with maintain(asyncio.Lock(), lambda: [pool], wake, interval=30):
                        await asyncio.wait_for(settled.wait(), 0.5)
                self.assertEqual(expire_idle.await_count, 2)

    async def test_shutdown_during_initial_maintenance_wake(self):
        from mycelium.serving import maintain

        async def restart():
            async with maintain(asyncio.Lock(), lambda: [], asyncio.Event(), interval=30):
                # Let maintenance start and its initial wake become ready, then
                # close before the next maintenance pass.
                await asyncio.sleep(0)
                await asyncio.sleep(0)

        task = asyncio.create_task(restart())
        _, pending = await asyncio.wait([task], timeout=2)
        if pending:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self.fail("gateway shutdown lost cancellation during a maintenance wake")
        await task

    def test_agent_upgrade_and_gateway_cutover(self):
        from mycelium.agent_clients import check_clients
        from mycelium.serving import main

        with tempfile.TemporaryDirectory() as root:
            inventory = Path(root, "clients.json")
            clients = [str(Path(root, name)) for name in ("first", "second")]
            inventory.write_text(json.dumps(clients))
            with patch("subprocess.run", return_value=Mock(stdout=b"model-status-v1\n")) as run:
                check_clients(inventory, "a" * 40)
                self.assertEqual([(call.args[0][0], call.args[0][3]) for call in run.call_args_list],
                                 [(path, module) for path in clients for module in ("pip", "mycelium.agent")])
            argv = ["gateway", "--agent-clients", str(inventory), "--model", "demo", "--job", "job",
                    "--origin", "https://example.invalid", "--cert", "cert", "--key", "key", "--token-file", "token"]
            with patch.object(sys, "argv", argv), patch("sys.stderr") as stderr, patch("ssl.SSLContext") as tls:
                with patch("subprocess.run", side_effect=[Mock(stdout=b"model-status-v1"), Mock(stdout=b"old")]):
                    with self.assertRaises(SystemExit):
                        main()
                self.assertIn("agent client 2", str(stderr.write.call_args_list))
                tls.assert_not_called()
            with self.assertRaisesRegex(ValueError, "agent client 1"):
                check_clients(inventory)

    def replica(self):
        from mycelium.serving import Replica

        return Replica(Mock(closed=False, close=AsyncMock()), 1)

    def quotes(self, client, **answers):
        """Stand in for the queue's choice: which recipes have room, and whether a pending load is stuck."""
        def preview(jobs, *, queue_replicas, load_ms, replaces):
            assert queue_replicas
            fits = [(ms, i) for i, (job, ms) in enumerate(zip(jobs, load_ms, strict=True)) if answers.get(job.get("name"), True)]
            stands = replaces and not answers.get("stuck")
            return dict(best=None if stands or not fits else min(fits)[1], blocked="" if fits else "no room")
        client.preview_replicas.side_effect = preview
        return answers

    def one_worker(self):
        kind = dict(os="darwin", arch="arm64", memory_layout="unified")
        device = dict(id="metal:0", platform="metal")
        ram = dict(pool="ram", free_bytes=8 << 30, reserve_bytes=1 << 30)
        machine = dict(inventory=dict(kind=kind, devices=[device]), sample=dict(pools=[ram]),
                       fresh=True, lending=True)
        client = Mock(url="test")
        self.quotes(client)
        client.cancel.return_value = dict(will_not_run=True, release="confirmed")
        client.cancel_submission.return_value = dict(will_not_run=True, release="confirmed")
        client.status.return_value = {"machines": [machine]}
        attempt = dict(attempt=1, memory_envelope={"pools": {"ram": {}}}, memory_peak={"pools_gb": {"ram": 4}})
        client.get.side_effect = lambda job: dict(id=job, state="running", attempt=1, memory_attempts=[attempt])
        return client

    @contextlib.contextmanager
    def gateway(self, client, *, keys=None, slots=1, **options):
        from mycelium.serving import Gateway, PoolState

        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "state"), client, "fixture")
            if keys is not None:
                state.keys = keys
            yield Gateway(client, {"project": "fixture"}, "demo", "caller", state, slots, **options)

    def test_permanent_journal_migrates_to_on_demand(self):
        from mycelium.serving import PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "state")
            state = PoolState(path, client, "fixture")
            state.keys = {"old": ["running", "queued"]}
            state.persistent = True
            state.save()
            legacy = json.loads(path.read_bytes())
            del legacy["on_demand"]
            path.write_text(json.dumps(legacy))
            upgraded = PoolState(path, client, "fixture")
            upgraded.recover(client)
            client.cancel_submission.assert_called_once_with("fixture", "old")
            restored = PoolState(path, client, "fixture")
            self.assertEqual(restored.keys, {})
            client.submit.assert_not_called()

    async def test_shutdown_finishes_stream_before_closing_persistent_relay(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import PoolState

        client = self.one_worker()
        client.submit.return_value = {"fan_out": {"children": ["engine"]}}
        headers = {"Authorization": "Bearer caller"}
        with self.gateway(client) as pool:
            app = pool.app()
            async with TestClient(TestServer(app)) as http:
                async def chat():
                    return await http.post("/v1/chat/completions", headers=headers,
                                           json={"model": "demo", "stream": True, "reasoning_effort": "xhigh",
                                                 "reasoning_budget_tokens": 64, "thinking_budget_tokens": 64})

                self.assertEqual((await chat()).status, 503)
                relay = await http.ws_connect("/replica/engine/1",
                                              headers={"Authorization": "Bearer " + pool.state.relay_key})
                turn = asyncio.create_task(chat())
                frame = await relay.receive_json()
                key = frame["id"]
                # The engine never receives a reasoning budget.
                self.assertEqual(frame["body"], {"model": "demo", "stream": True, "reasoning_effort": "xhigh"})
                await relay.send_json(dict(id=key, status=200, stream=True))
                prefix = key.to_bytes(8, "big")
                await relay.send_bytes(prefix + b"data: first\n\n")
                stream = await turn
                self.assertEqual(await stream.content.readline(), b"data: first\n")
                replica = pool.connected["engine"]
                shutdown = asyncio.create_task(app.shutdown())
                await asyncio.wait_for(replica.drain_started.wait(), 2)
                self.assertFalse(shutdown.done())
                self.assertEqual((await chat()).status, 503)
                await relay.send_bytes(prefix + b"data: [DONE]\n\n")
                await relay.send_json(dict(id=key, done=True))
                self.assertEqual(await stream.read(), b"\ndata: [DONE]\n\n")
                await relay.close()
                await asyncio.wait_for(shutdown, 2)
                self.assertEqual(PoolState(pool.state.path, client, "fixture").keys, pool.sets)
                client.cancel_submission.assert_not_called()

    async def test_shutdown_bounds_stalled_client_write_by_generation_grace(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "state"), client, "fixture")
            state.keys = {"old": ["engine"]}
            state.persistent = True
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            app = pool.app()
            async with TestClient(TestServer(app)) as http:
                relay = await http.ws_connect("/replica/engine/1",
                                              headers={"Authorization": "Bearer " + state.relay_key})
                turn = asyncio.create_task(http.post("/v1/chat/completions", read_bufsize=1024,
                                                      headers={"Authorization": "Bearer caller"},
                                                      json={"model": "demo", "stream": True}))
                key = (await relay.receive_json())["id"]
                await relay.send_json(dict(id=key, status=200, stream=True))
                prefix = key.to_bytes(8, "big")
                await relay.send_bytes(prefix + b"data: first\n\n")
                stream = await turn
                self.assertEqual(await stream.content.readline(), b"data: first\n")
                # Stop reading HTTP. Fill the socket while staying below
                # the relay's 256-frame overflow guard, then finish generation.
                frame = prefix + bytes(65536)
                for _ in range(160):
                    await relay.send_bytes(frame)
                await relay.send_json(dict(id=key, done=True))

                async def receive_close():
                    async for _ in relay:
                        pass

                reader = asyncio.create_task(receive_close())
                replica = pool.connected["engine"]
                grace = 0.25
                loop = asyncio.get_running_loop()
                started = loop.time()
                try:
                    with patch("mycelium.serving.REQUEST_SECONDS", grace):
                        await asyncio.wait_for(app.shutdown(), grace + 1)
                    self.assertGreaterEqual(loop.time() - started, grace)
                    self.assertEqual(replica.active, 0)
                    await asyncio.wait_for(reader, 1)
                finally:
                    stream.close()
                    reader.cancel()

    def test_native_name_translation_preserves_generated_text(self):
        from mycelium.serving import public_events, public_model

        raw = json.dumps({"model": "native", "choices": [{"text": "native π"}]}, ensure_ascii=False).encode()
        expected = {"model": "public", "choices": [{"text": "native π"}]}
        self.assertEqual(json.loads(public_model(raw, "native", "public")), expected)
        buffer = bytearray()
        rows = []
        for byte in b"data: " + raw + b"\n\ndata: [DONE]\n\n":
            buffer.append(byte)
            rows.extend(public_events(buffer, "native", "public"))
        self.assertEqual(json.loads(rows[0][5:]), expected)
        self.assertEqual(rows[1:], [b"\n", b"data: [DONE]\n", b"\n"])

    async def test_busy_engine_serves_without_new_admission(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.deployments import Deployments
        from mycelium.serving import ADMISSION_HEADER, Gateway, PoolState

        client = self.one_worker()
        client.get.side_effect = lambda child: dict(id=child, state="running", attempt=1)
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(state_file=Path(tmp, "state"), model="demo", deploy_context=4096)
            state = PoolState(args.state_file, client, "fixture")
            state.keys = {"old": ["engine"]}
            job = dict(project="fixture", targets=[dict(platform="metal")], needs=dict(memory_gb=2),
                       model_snapshots={"chat": dict(repo="test/model", revision="r")})
            pool = Gateway(client, job, "demo", "caller", state, 1)
            replica = pool.connected["engine"] = self.replica()
            replica.pending[0] = asyncio.Queue()
            replica.answer = AsyncMock(return_value=web.json_response({"ok": True}))
            server = Deployments(client, args, "caller", [pool])
            async with TestClient(TestServer(server.app())) as http:
                reply = await http.post("/v1/chat/completions", json={"model": "demo"},
                                        headers={"Authorization": "Bearer caller"})
                self.assertEqual(reply.status, 200)
                client.get.assert_not_called()
                client.submit.assert_not_called()
                replica.answer.assert_awaited_once()
                replica.answer.side_effect = ConnectionError("relay closed after dispatch")
                reply = await http.post("/v1/chat/completions", json={"model": "demo"},
                                        headers={"Authorization": "Bearer caller"})
                self.assertEqual(reply.status, 503)
                self.assertNotIn(ADMISSION_HEADER, reply.headers)

    async def test_full_release_waits_for_cancellation_acknowledgement(self):
        from aiohttp.test_utils import TestClient, TestServer

        client = self.one_worker()
        loop = asyncio.get_running_loop()
        cancelling = asyncio.Event()
        ack = threading.Event()

        def cancel(project, key):
            loop.call_soon_threadsafe(cancelling.set)
            self.assertTrue(ack.wait(5))
            return client.cancel_submission.return_value

        client.cancel_submission.side_effect = cancel
        headers = {"Authorization": "Bearer caller"}
        with self.gateway(client, keys={"old": ["engine"]}) as pool:
            pool.connected["engine"] = self.replica()
            async with TestClient(TestServer(pool.app())) as http:
                release = asyncio.create_task(pool.release())
                await asyncio.wait_for(cancelling.wait(), 2)
                try:
                    reply = await http.get("/v1/deployments?resident_only=1", headers=headers)
                    row = (await reply.json())["data"][0]
                finally:
                    ack.set()
                await release
                self.assertEqual((row["state"], row["draining"], row["requests_serving"]), ("draining", 1, 0))
                self.assertEqual(row["engines"][0]["id"], "engine")
                self.assertIsNone(row["resident_allocation"])
                reply = await http.get("/status", headers=headers)
                self.assertEqual((await reply.json())["data"][0]["state"], "not_loaded")

    async def test_release_acknowledgement_survives_journal_failure(self):
        from aiohttp import web
        from mycelium.client import APIError
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "state"), client, "fixture")
            state.save(keys={"set": ["one", "two"]}, workflow_only={"one", "two"})
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            write = state.save

            def save_fence(**changes):
                if "keys" in changes:
                    raise OSError("full")
                write(**changes)

            with patch.object(state, "save", side_effect=save_fence):
                with self.assertRaises(OSError):
                    await pool.retire("one")
            self.assertEqual(state.retiring, {"one"})
            self.assertEqual(PoolState(state.path, client, "fixture").retiring, {"one"})
            self.assertEqual(state.keys["set"], ["one", "two"])
            self.assertEqual(pool.published, {"two"})
            await pool.expire(restoring=True)
            self.assertEqual(state.keys, {"set": ["two"]})
            self.assertEqual(state.workflow_only, {"two"})
            state.save(keys={"set": None})
            with patch.object(state, "save", side_effect=OSError("full")):
                with self.assertRaises(web.HTTPServiceUnavailable):
                    await pool.stop("set")
            self.assertEqual(pool.releasing, {"set"})
            self.assertEqual(state.keys, {"set": None})
            await pool.expire(restoring=True)
            self.assertFalse(pool.releasing or pool.sets or state.keys)
            self.assertFalse(PoolState(state.path, client, "fixture").keys)

            # A refusal can also arrive just as the disk fills. The intent
            # must clear without restarting the gateway.
            def record_intent(**changes):
                if not changes["keys"]:
                    raise OSError("full")
                write(**changes)

            client.submit.side_effect = APIError(409, "busy")
            with patch.object(state, "save", side_effect=record_intent):
                with self.assertRaises(OSError):
                    await pool.submit_set(pool.job, 1, queue=True)
            self.assertTrue(pool.releasing)
            self.assertEqual(pool.releasing, set(PoolState(state.path, client, "fixture").keys))
            await pool.expire(restoring=True)
            self.assertFalse(pool.releasing or state.keys)
            self.assertFalse(PoolState(state.path, client, "fixture").keys)

            def fail_publication(**changes):
                if any(changes.get("keys", {}).values()):
                    raise OSError("full")
                write(**changes)

            client.cancel_submission.reset_mock()
            client.submit.side_effect = [{"fan_out": {"children": [name]}} for name in ("lost", "retry")]
            with patch.object(state, "save", side_effect=fail_publication):
                with self.assertRaises(OSError):
                    await pool.reserve(1, pool.job)
            client.cancel_submission.assert_called_once_with("fixture", client.submit.call_args.args[0]["submission_key"])
            self.assertFalse(pool.requested or pool.releasing or state.keys or pool.loading)
            await pool.reserve(1, pool.job)
            self.assertEqual(pool.published, {"retry"})

    async def test_demand_idle_stream_and_reload(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.deployments import Deployments
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        client.submit.side_effect = [{"fan_out": {"children": [name]}} for name in ("one", "two", "three")]
        with tempfile.TemporaryDirectory() as tmp:
            now = 0
            args = SimpleNamespace(state_file=Path(tmp, "state"), model="demo", deploy_context=4096)
            state = PoolState(args.state_file, client, "fixture")
            job = dict(project="fixture", targets=[dict(platform="metal")],
                       model_snapshots={"chat": dict(repo="test/model", revision="r")})
            pool = Gateway(client, job, "demo", "caller", state, 8, clock=lambda: now)
            server = Deployments(client, args, "caller", [pool])
            headers = {"Authorization": "Bearer caller"}
            path = "/v1/chat/completions"
            body = {"model": "demo", "stream": True}
            async with TestClient(TestServer(server.app())) as http:
                async def status():
                    reply = await http.get("/v1/deployments?resident_only=1", headers=headers)
                    return (await reply.json())["data"][0]

                async def connect(child):
                    return await http.ws_connect(f"/replica/{child}/1",
                                                 headers={"Authorization": "Bearer " + state.relay_key})

                self.assertEqual((await status())["state"], "not_loaded")
                too_large = await http.post(path, headers=headers, json=dict(body, context=4097))
                self.assertEqual(too_large.status, 422)
                self.assertEqual((await too_large.json())["error"]["max_context"], 4096)
                stale = {**headers, "X-Mycelium-Resident-Only": "expired"}
                self.assertEqual((await http.post(path, headers=stale, json=body)).status, 409)
                client.submit.assert_not_called()
                calls = await asyncio.gather(*(http.post(path, headers=headers, json=body) for _ in range(3)))
                for reply in calls:
                    self.assertEqual((reply.status, reply.headers["Retry-After"]), (503, "5"))
                    self.assertEqual((await reply.json())["error"]["code"], "not_ready")
                client.submit.assert_called_once()
                self.assertEqual(client.submit.call_args.kwargs, dict(replicas=1, queue_replicas=True))
                self.assertEqual((await status())["state"], "loading")
                relay = await connect("one")
                row = await status()
                self.assertEqual(row["state"], "loaded")
                self.assertFalse({"slots", "replicas", "requested_replicas", "replica_limit"} & row.keys())
                self.assertEqual((row["requests_serving"], row["requests_waiting"]), (0, 0))
                pinned = {**headers, "X-Mycelium-Resident-Only": row["resident_allocation"]}
                now = 7199
                await pool.expire()
                turn = asyncio.create_task(http.post(path, headers=pinned, json=body))
                key = (await relay.receive_json())["id"]
                await relay.send_json(dict(id=key, status=200, stream=True))
                await relay.send_bytes(key.to_bytes(8, "big") + b"data: first\n\n")
                response = await turn
                now += 7200
                await pool.expire()
                client.cancel.assert_not_called()
                await relay.send_json(dict(id=key, done=True))
                self.assertEqual(await response.read(), b"data: first\n\n")
                now += 7199
                await pool.expire()
                client.cancel.assert_not_called()
                self.assertEqual(PoolState(args.state_file, client, "fixture").activity["one"], now - 7199)
                now += 1
                await pool.expire()
                client.cancel.assert_called_once_with("one")
                self.assertEqual((await status())["state"], "not_loaded")
                self.assertIsNone((await status())["resident_allocation"])
                self.assertEqual((await http.post(path, headers=pinned, json=body)).status, 409)
                client.submit.assert_called_once()
                self.assertEqual((await http.post(path, headers=headers, json=body)).status, 503)
                second = await connect("two")
                self.assertNotEqual((await status())["resident_allocation"], row["resident_allocation"])
                turn = asyncio.create_task(http.post(path, headers=headers, json=body))
                key = (await second.receive_json())["id"]
                await second.send_json(dict(id=key, status=200, stream=False))
                await second.send_bytes(key.to_bytes(8, "big") + b"{}")
                await second.send_json(dict(id=key, done=True))
                self.assertEqual(await (await turn).json(), {})
                # Two slots on the same engine. A drain must wait for both
                # the buffered reply and the last byte of the stream.
                buffered = asyncio.create_task(http.post(path, headers=headers, json={"model": "demo"}))
                buffered_key = (await second.receive_json())["id"]
                turn = asyncio.create_task(http.post(path, headers=headers, json=body))
                key = (await second.receive_json())["id"]
                await second.send_json(dict(id=key, status=200, stream=True))
                await second.send_bytes(key.to_bytes(8, "big") + b"data: first\n\n")
                stream = await turn
                engine = dict(id="two", state="loaded", in_flight=2, streams=1)
                row = await status()
                self.assertEqual(row["engines"], [engine])
                self.assertEqual((row["requests_serving"], row["requests_waiting"]), (2, 0))
                refusal = await http.post("/v1/drain", headers=headers,
                                          json=dict(model="demo", engine="two", only_if_idle=True))
                self.assertEqual(refusal.status, 409)
                self.assertEqual((await refusal.json())["error"]["code"], "engine_not_idle")
                self.assertEqual((await status())["engines"], [engine])
                old = await http.post("/v1/drain", headers=headers, json=dict(model="demo", engine="two", hold_until=1))
                self.assertEqual((old.status, "hold_until" in (await old.json())["error"]["message"]), (400, True))
                drain = asyncio.create_task(http.post("/v1/drain", headers=headers,
                                                      json=dict(model="demo", engine="two")))
                await asyncio.wait_for(pool.connected["two"].drain_started.wait(), 2)
                self.assertFalse(drain.done())
                racing = await http.post("/v1/drain", headers=headers,
                                         json=dict(model="demo", engine="two", only_if_idle=True))
                self.assertEqual(racing.status, 409)
                self.assertEqual((await racing.json())["error"]["code"], "capacity_changing")
                # A maintenance pass must not wait for this turn either.
                async with pool.admission:
                    await asyncio.wait_for(pool.expire(), 2)
                report = await http.get("/status", headers=headers)
                self.assertEqual((await report.json())["data"][0]["engines"], [dict(engine, state="draining")])
                refused = await http.post(path, headers=headers, json=body)
                self.assertEqual((refused.status, refused.headers["Retry-After"]), (503, "5"))
                self.assertEqual((await refused.json())["error"]["code"], "not_ready")
                # The draining engine can take minutes. Its successor needn't wait.
                loading = dict(id="three", state="loading", in_flight=0, streams=0)
                self.assertEqual(client.submit.call_count, 3)
                await second.send_json(dict(id=buffered_key, status=200, stream=False))
                await second.send_json(dict(id=buffered_key, done=True))
                self.assertEqual((await buffered).status, 200)
                self.assertEqual((await status())["engines"], [loading, dict(engine, state="draining", in_flight=1)])
                self.assertFalse(drain.done())
                client.cancel.assert_called_once_with("one")
                await second.send_bytes(key.to_bytes(8, "big") + b"data: [DONE]\n\n")
                await second.send_json(dict(id=key, done=True))
                self.assertEqual(await stream.read(), b"data: first\n\ndata: [DONE]\n\n")
                self.assertEqual(await (await drain).json(),
                                 dict(model="demo", engine="two", state="drained", in_flight=0, streams=0))
                client.cancel.assert_called_with("two")
                self.assertEqual((await status())["engines"], [loading])
                await second.close()
                await relay.close()

    async def test_workflow_batches_dispatches_and_drains_after_disconnect(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import WORKFLOW_HEADER

        client = self.one_worker()
        client.submit.return_value = {"fan_out": {"children": ["engine"]}}
        cancelled = asyncio.Event()
        loop = asyncio.get_running_loop()
        def confirm(_):
            loop.call_soon_threadsafe(cancelled.set)
            return client.cancel.return_value

        client.cancel.side_effect = confirm
        auth = {"Authorization": "Bearer caller"}
        body = {"model": "demo"}
        path = "/v1/chat/completions"
        with self.gateway(client, slots=2) as pool:
            async with TestClient(TestServer(pool.app())) as http:
                async def open_scope():
                    response = await http.post("/v1/workflows", headers=auth, json=body)
                    self.assertEqual(response.status, 200)
                    return "/v1/workflows/" + (await response.json())["id"]

                self.assertEqual((await http.post("/v1/workflows", json=body)).status, 401)
                first, second = await asyncio.gather(open_scope(), open_scope())
                client.submit.assert_not_called()
                headers = {**auth, WORKFLOW_HEADER: first.rsplit("/", 1)[1]}
                other = {**auth, WORKFLOW_HEADER: second.rsplit("/", 1)[1]}
                replies = await asyncio.gather(*(http.post(path, headers=headers, json=body) for _ in range(12)))
                self.assertTrue(all((r.status, r.headers["Retry-After"]) == (503, "5") for r in replies))
                client.submit.assert_called_once()
                relay = await http.ws_connect("/replica/engine/1", headers={"Authorization": "Bearer " + pool.state.relay_key})
                pool.state.cold_ms = 60_000

                # Independent contexts all enter the same relay while it is busy.
                prompts = [f"request-{i}" for i in range(12)]
                turns = [asyncio.create_task(http.post(path, headers=headers,
                                                      json=dict(body, messages=[dict(role="user", content=prompt)])))
                         for prompt in prompts]
                frames = [await asyncio.wait_for(relay.receive_json(), 2) for _ in turns]
                self.assertEqual({frame["body"]["messages"][0]["content"] for frame in frames}, set(prompts))
                self.assertEqual(len({frame["id"] for frame in frames}), len(prompts))
                for frame in reversed(frames):
                    key = frame["id"]
                    await relay.send_json(dict(id=key, status=200, stream=False))
                    content = json.dumps(frame["body"]["messages"][0]["content"]).encode()
                    await relay.send_bytes(key.to_bytes(8, "big") + content)
                    await relay.send_json(dict(id=key, done=True))
                self.assertEqual([await response.json() for response in await asyncio.gather(*turns)], prompts)

                # A later dispatch and overlapping workflow keep the same engine.
                turn = asyncio.create_task(http.post(path, headers=other, json=dict(body, stream=True)))
                key = (await asyncio.wait_for(relay.receive_json(), 2))["id"]
                await relay.send_json(dict(id=key, status=200, stream=True))
                await relay.send_bytes(key.to_bytes(8, "big") + b"data: first\n\n")
                stream = await turn
                self.assertEqual(await stream.content.readline(), b"data: first\n")
                buffered = asyncio.create_task(http.post(path, headers=other, json=body))
                pending_id = (await asyncio.wait_for(relay.receive_json(), 2))["id"]
                self.assertEqual((await http.delete(first, headers=auth, json=body)).status, 204)
                client.cancel.assert_not_called()
                self.assertEqual((await http.delete(second, headers=auth, json=body)).status, 204)
                self.assertEqual((await http.delete(second, headers=auth, json=body)).status, 204)
                late = await http.put(second, headers=auth, json=body)
                self.assertEqual((late.status, (await late.json())["error"]["code"]), (409, "workflow_expired"))
                stale = await http.post(path, headers=other, json=body)
                self.assertEqual(stale.status, 409)
                client.cancel.assert_not_called()
                self.assertEqual(pool.connected["engine"].streams, 1)
                stream.close()
                self.assertEqual(await asyncio.wait_for(relay.receive_json(), 2), {"id": key, "cancel": True})
                client.cancel.assert_not_called()
                await relay.send_json(dict(id=pending_id, status=200, stream=False))
                await relay.send_json(dict(id=pending_id, done=True))
                self.assertEqual((await buffered).status, 200)
                await asyncio.wait_for(cancelled.wait(), 2)
                client.cancel.assert_called_once_with("engine")
                client.submit.assert_called_once()
                await relay.close()

    async def test_workflow_cold_load_outlives_the_first_turn_connection(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import WORKFLOW_HEADER

        client = self.one_worker()
        ready = asyncio.Event()
        allow_submit = threading.Event()
        loop = asyncio.get_running_loop()

        def submit(*args, **kwargs):
            loop.call_soon_threadsafe(ready.set)
            self.assertTrue(allow_submit.wait(2))
            return {"fan_out": {"children": ["engine"]}}

        client.submit.side_effect = submit
        auth = {"Authorization": "Bearer caller"}
        body = {"model": "demo"}
        with self.gateway(client) as pool:
            app = pool.app()
            disconnected = asyncio.Event()

            async def observe_disconnect(request, handler):
                try:
                    return await handler(request)
                except asyncio.CancelledError:
                    disconnected.set()
                    raise

            app.middlewares.append(web.middleware(observe_disconnect))
            async with TestClient(TestServer(app)) as http:
                scope = await (await http.post("/v1/workflows", headers=auth, json=body)).json()
                headers = {**auth, WORKFLOW_HEADER: scope["id"]}
                turn = asyncio.create_task(http.post("/v1/chat/completions", headers=headers, json=body))
                try:
                    await asyncio.wait_for(ready.wait(), 2)
                    turn.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await turn
                    await asyncio.wait_for(disconnected.wait(), 2)
                    client.cancel_submission.assert_not_called()
                finally:
                    allow_submit.set()
                await asyncio.wait_for(pool.workflows.loading, 2)
                response = await http.post("/v1/chat/completions", headers=headers, json=body)
                self.assertEqual(response.status, 503)
                self.assertEqual(pool.published, {"engine"})
                client.submit.assert_called_once()
                client.cancel_submission.assert_not_called()

    async def test_workflow_lease_survives_restart_and_releases_pending_load_on_expiry(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import Gateway, PoolState, WORKFLOW_HEADER

        client = self.one_worker()
        client.submit.return_value = {"fan_out": {"children": ["queued"]}}
        client.get.side_effect = lambda child: dict(id=child, state="queued")
        auth = {"Authorization": "Bearer caller"}
        body = {"model": "demo"}
        now = 0
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "state")

            def restore():
                return Gateway(client, {"project": "fixture"}, "demo", "caller", PoolState(path, client, "fixture"),
                               1, clock=lambda: now)

            pool = restore()
            async with TestClient(TestServer(pool.app())) as http:
                scope = await (await http.post("/v1/workflows", headers=auth, json=body)).json()
                headers = {**auth, WORKFLOW_HEADER: scope["id"]}
                lease_path = "/v1/workflows/" + scope["id"]
                self.assertEqual((await http.post("/v1/chat/completions", headers=headers, json=body)).status, 503)
            client.cancel.assert_not_called()
            now = scope["expires_in"] // 2
            pool = restore()
            async with TestClient(TestServer(pool.app())) as http:
                self.assertEqual((await http.put(lease_path, headers=auth, json=body)).status, 200)
                self.assertEqual((await http.post("/v1/chat/completions", headers=headers, json=body)).status, 503)
                client.cancel.assert_not_called()
                client.submit.assert_called_once()
                now += scope["expires_in"]
                # A lost queue cancellation reply fences the exact child on disk.
                client.cancel.side_effect = TimeoutError
                with self.assertRaises(TimeoutError):
                    await pool.expire()
                self.assertEqual(PoolState(path, client, "fixture").retiring, {"queued"})
                self.assertEqual((await http.put(lease_path, headers=auth, json=body)).status, 409)
            client.cancel.side_effect = None
            state = PoolState(path, client, "fixture")
            state.recover(client)
            self.assertEqual(state.keys, {})
            self.assertEqual([call.args for call in client.cancel.call_args_list], [("queued",), ("queued",)])

    async def test_renewed_workflow_defers_replacement_until_expiry(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import Gateway, PoolState, WORKFLOW_LEASE_SECONDS, recipe

        client = self.one_worker()
        client.get.side_effect = lambda child: dict(id=child, state="running")
        auth = {"Authorization": "Bearer caller"}
        job = {"project": "fixture", "name": "new"}
        now = 0
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "state")
            state = PoolState(path, client, "fixture")
            key = "a" * 32
            state.save(keys={"old-set": ["old"]}, persistent=True, slots=1,
                       recipe=recipe({**job, "name": "old"}, "demo", 1),
                       workflow_leases={key: dict(model="demo", child="old", used=True,
                                                  until=WORKFLOW_LEASE_SECONDS)})
            pool = Gateway(client, job, "demo", "caller", PoolState(path, client, "fixture"),
                           1, clock=lambda: now)
            pool.submit_set = AsyncMock(side_effect=RuntimeError("stop after recording the submission"))
            await pool.restore_sets()
            async with TestClient(TestServer(pool.app())) as http:
                for _ in range(3):
                    now += WORKFLOW_LEASE_SECONDS - 1
                    reply = await http.put("/v1/workflows/" + key, headers=auth, json={"model": "demo"})
                    self.assertEqual(reply.status, 200)
                    await pool.expire()
                    pool.submit_set.assert_not_called()
                    self.assertEqual(pool.published, {"old"})
                    self.assertEqual(pool.state.keys, {"old-set": ["old"]})
                now += WORKFLOW_LEASE_SECONDS
                await pool.expire()
                await asyncio.wait_for(pool.replacement_task, 2)
                pool.submit_set.assert_awaited_once_with(job, 1, queue=True)

    async def test_workflow_borrows_chat_replica_and_preserves_its_chat_deadline(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.deployments import Deployments
        from mycelium.serving import Gateway, PoolState
        from mycelium.workflow import Workflow

        client = self.one_worker()
        now = 0
        auth = {"Authorization": "Bearer caller"}
        body = {"model": "demo"}
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(state_file=Path(tmp, "first"), model="demo", deploy_context=4096)
            job = dict(project="fixture", targets=[dict(platform="metal")],
                       model_snapshots={"chat": dict(repo="test/model", revision="r")})
            first = Gateway(client, job, "demo", "caller", PoolState(args.state_file, client, "fixture"), 1)
            second_state = PoolState(Path(tmp, "second"), client, "fixture")
            second_state.keys = {"old": ["warm"]}
            second = Gateway(client, job, "demo", "caller", second_state, 1, idle=90, clock=lambda: now)
            server = Deployments(client, args, "caller", [first, second])
            async with TestClient(TestServer(server.app())) as http:
                relay = await http.ws_connect("/replica/warm/1",
                                              headers={"Authorization": "Bearer " + second_state.relay_key})

                async def chat(headers):
                    turn = asyncio.create_task(http.post("/v1/chat/completions", headers=headers, json=body))
                    key = (await asyncio.wait_for(relay.receive_json(), 2))["id"]
                    await relay.send_json(dict(id=key, status=200, stream=False))
                    await relay.send_json(dict(id=key, done=True))
                    self.assertEqual((await turn).status, 200)

                await chat(auth)
                now = 40
                async with Workflow(http.session, str(http.make_url("/v1")), "caller", "demo") as scope:
                    await chat({**auth, **scope.headers})
                    reply = await http.post("/v1/drain", headers=auth, json=dict(body, engine="warm", only_if_idle=True))
                    self.assertEqual((reply.status, (await reply.json())["error"]["code"]), (409, "engine_not_idle"))
                    now = 80
                    await chat({**auth, **scope.headers})
                now = 89
                await second.expire()
                client.cancel.assert_not_called()
                now = 90
                await second.expire()
                client.cancel.assert_called_once_with("warm")
                client.submit.assert_not_called()
                await relay.close()

    async def test_queue_handoff_rechecks_the_entire_idle_set(self):
        from mycelium.serving import ACTIVE_SECONDS, Gateway, PoolState, handoff

        with tempfile.TemporaryDirectory() as tmp:
            client = self.one_worker()
            state = PoolState(Path(tmp, "state"), client, "fixture")
            state.keys = {"key": ["a", "b"]}
            state.reload_ms = {"a": 10, "b": 20}
            # b answered a turn within the active window: an agent is still on it.
            state.activity = {"a": 100 - ACTIVE_SECONDS, "b": 100 - ACTIVE_SECONDS + 1}
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 8, clock=lambda: 100)
            pool.connected = {name: self.replica() for name in ("a", "b")}
            client._call.return_value = {}
            await handoff([pool])
            self.assertEqual([e["id"] for e in client._call.call_args.args[2]], ["a"])
            state.activity["b"] -= 1
            refs = [dict(id=name, attempt=1) for name in ("a", "b")]
            advice = dict(head="waiting", engines=refs)
            for change in ("busy", "pending", "reconnect", "turn"):
                pool.connected["b"] = replica = self.replica()

                async def race(*args, **kwargs):
                    if change == "busy":
                        replica.clients[1] = True
                    elif change == "pending":
                        replica.pending[1] = True
                    elif change == "turn":
                        state.activity["b"] += 1
                    else:
                        pool.connected["b"] = self.replica()
                    return advice

                with patch("asyncio.to_thread", side_effect=race):
                    await handoff([pool])
                self.assertFalse(state.retiring)
                self.assertEqual(pool.published, {"a", "b"})

            state.activity["b"] = 100 - ACTIVE_SECONDS
            client._call.return_value = advice
            def cancel(job):
                self.assertFalse(pool.published)
                self.assertIn(job, state.retiring)
                return client.cancel.return_value

            client.cancel.side_effect = cancel
            await handoff([pool])
            self.assertEqual(client.cancel.call_count, 2)
            self.assertEqual(len(client._call.call_args.args[2]), 2)

    def busy_group(self, tmp, loads, *, slots=1):
        """A model with one ready engine, and backends with these load times."""
        from mycelium.serving import Capacity, Gateway, PoolState

        client = self.one_worker()
        pools = []
        for name, seconds in loads.items():
            state = PoolState(Path(tmp, name), client, "fixture")
            state.cold_ms = 1000 * seconds
            pools.append(Gateway(client, dict(project="fixture", name=name), "demo", "caller", state, slots))
        now = [0]
        group = Capacity(pools, clock=lambda: now[0])
        pool = pools[0]
        pool.sets, pool.state.keys = {"first": ["engine"]}, {"first": ["engine"]}
        pool.published.add("engine")
        pool.connected["engine"] = self.replica()

        def turns(count, at, *, pool=pool, child="engine"):
            now[0] = at
            pool.connected[child].clients = dict.fromkeys(range(count))
            group.note_load()

        return client, group, turns

    async def test_second_engine_waits_until_turns_have_waited_a_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            client, group, turns = self.busy_group(tmp, {"slow": 300, "fast": 40})
            slow, fast = group.pools
            client.submit.side_effect = [{"fan_out": {"children": ["second"]}}, {"fan_out": {"children": ["third"]}}]
            # A slot in use with nobody waiting is not a shortage.
            turns(1, 0)
            self.assertFalse(group.crowded.is_set())
            # A burst that clears before a load could finish, then another.
            turns(4, 10)
            self.assertTrue(group.crowded.is_set())
            self.assertEqual(group.due(), 40)
            turns(1, 45)
            await group.grow()
            turns(4, 100)
            self.assertEqual(group.due(), 40)
            await group.grow()
            client.submit.assert_not_called()
            # Short waits that keep coming back add up to a real shortage.
            turns(1, 120)
            turns(2, 125)
            self.assertEqual(group.due(), 20)
            turns(2, 145)
            await group.grow()
            self.assertEqual(client.submit.call_args.args[0]["name"], "fast")
            self.assertTrue(client.submit.call_args.args[0]["replica_spare"])
            self.assertEqual(fast.published, {"second"})
            # Nothing more loads while that engine is on its way.
            turns(9, 1000)
            await group.grow()
            client.submit.assert_called_once()
            # Its free slot ends the shortage. A third needs both engines
            # full for another whole load.
            fast.connected["second"] = self.replica()
            turns(9, 1001)
            self.assertIsNone(group.full_since)
            turns(2, 2000, pool=fast, child="second")
            await group.grow()
            client.submit.assert_called_once()
            turns(2, 2041, pool=fast, child="second")
            await group.grow()
            self.assertEqual(client.submit.call_count, 2)

    async def test_failed_growth_does_not_loop(self):
        with tempfile.TemporaryDirectory() as tmp:
            client, group, turns = self.busy_group(tmp, {"only": 40})
            pool, = group.pools
            quotes = self.quotes(client, only=False)
            client.submit.side_effect = [{"fan_out": {"children": [child]}} for child in ("broken", "fixed")]
            turns(3, 0)
            turns(3, 40)
            await group.grow()
            client.submit.assert_not_called()
            # The card opened. This engine then fails to start.
            quotes["only"] = True
            turns(3, 70)
            await group.grow()
            self.assertEqual(pool.published, {"engine", "broken"})
            client.get.side_effect = lambda job: dict(id=job, state="failed" if job == "broken" else "running", attempt=1,
                                                      release_confirmed=True, memory_attempts=[])
            turns(3, 109)
            await group.grow()
            self.assertEqual(pool.published, {"engine"})
            client.submit.assert_called_once()
            turns(3, 110)
            await group.grow()
            self.assertEqual(client.submit.call_count, 2)

    async def test_blocked_shows_only_the_current_wait(self):
        with tempfile.TemporaryDirectory() as tmp:
            client, group, turns = self.busy_group(tmp, {"only": 40})
            quotes = self.quotes(client, only=False)
            turns(3, 0)
            turns(3, 40)
            await group.grow()
            self.assertEqual(group.report()["blocked"], "no room")
            turns(1, 50)
            self.assertNotIn("blocked", group.report())
            turns(3, 60)  # not looked for room yet
            self.assertNotIn("blocked", group.report())
            await group.grow()
            self.assertEqual(group.report()["blocked"], "no room")
            quotes["only"] = True
            client.submit.return_value = {"fan_out": {"children": ["added"]}}
            await group.grow()
            self.assertNotIn("blocked", group.report())

    async def test_added_engine_moves_or_leaves_before_it_starts(self):
        with tempfile.TemporaryDirectory() as tmp:
            client, group, turns = self.busy_group(tmp, {"first": 40, "second": 60})
            first, second = group.pools
            quotes = self.quotes(client)
            client.submit.side_effect = [{"fan_out": {"children": [child]}} for child in ("a", "b")]
            client.withdraw_replica.side_effect = lambda child: dict(
                job_id=child, state="cancelled", will_not_run=True, release="not_applicable")
            turns(3, 0)
            turns(3, 60)
            await group.grow()
            await group.grow()
            self.assertEqual((first.published, second.published), ({"engine", "a"}, set()))
            quotes.update(first=False, stuck=True)
            await group.grow()
            self.assertEqual((first.published, second.published), ({"engine"}, {"b"}))
            client.cancel.assert_called_once_with("a")
            quotes["stuck"] = False
            turns(1, 70)
            await group.grow()
            self.assertEqual(second.published, {"b"})
            turns(1, 110)  # the burst is over
            await group.grow()
            client.withdraw_replica.assert_called_once_with("b")
            self.assertFalse(second.published or group.adding())

    async def test_one_models_growth_cannot_stop_anothers(self):
        from mycelium import serving

        with tempfile.TemporaryDirectory() as tmp:
            groups = []
            for name in ("faulty", "calmed", "crowded"):
                Path(tmp, name).mkdir()
                groups.append(self.busy_group(Path(tmp, name), {name: 1})[1])
            faulty, calmed, crowded = groups
            for group in groups:
                group.full_since, group.waited = 0, 1
            grown = asyncio.Event()
            passes = 0

            async def fault():
                nonlocal passes
                passes += 1
                calmed.full_since = None  # its turns finished while this one loaded
                raise TypeError("fault")

            async def grow():
                if passes > 1:
                    grown.set()

            faulty.grow, crowded.grow = fault, grow
            calmed.grow = AsyncMock()
            wake = asyncio.Event()
            wake.set()
            errors = io.StringIO()
            with patch.object(serving, "GROWTH_SECONDS", 0), contextlib.redirect_stderr(errors):
                async with serving.growing(asyncio.Lock(), lambda: groups, wake):
                    await asyncio.wait_for(grown.wait(), 5)
            calmed.grow.assert_not_called()
            self.assertIn("TypeError: fault", errors.getvalue())

    async def test_failed_offer_refresh_marks_the_last_report_stale(self):
        from mycelium import serving

        refreshed = asyncio.Event()
        attempts = 0
        with tempfile.TemporaryDirectory() as tmp:
            _, group, _ = self.busy_group(tmp, {"only": 40})
            group.unoffered = [{"machine": "worker"}]

            async def check():
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise OSError("queue unreachable")
                group.unoffered = []

            async def wait(_):
                refreshed.set()
                await asyncio.Future()

            group.check_offers = check
            with patch.object(serving.asyncio, "sleep", wait):
                async with serving.checking_offers(lambda: [group]):
                    await asyncio.wait_for(refreshed.wait(), 5)
                    self.assertEqual(group.report()["unoffered_machines"], [{"machine": "worker"}])
                    self.assertTrue(group.report()["unoffered_machines_stale"])
                refreshed.clear()
                async with serving.checking_offers(lambda: [group]):
                    await asyncio.wait_for(refreshed.wait(), 5)
                    self.assertEqual(group.report()["unoffered_machines"], [])
                    self.assertNotIn("unoffered_machines_stale", group.report())

    def test_reports_failed_serving_history_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            _, group, _ = self.busy_group(tmp, {"only": 40})
            pool, = group.pools
            pool.state.path = Path(tmp)
            errors = io.StringIO()
            with contextlib.redirect_stderr(errors):
                group.record_served(pool, "worker")
            self.assertEqual(pool.state.served, {})
            self.assertIn("could not save serving history", errors.getvalue())
            self.assertNotIn(tmp, errors.getvalue())

    def test_serving_keeps_engine_when_history_and_stderr_are_unwritable(self):
        with tempfile.TemporaryDirectory() as tmp:
            _, group, _ = self.busy_group(tmp, {"only": 40})
            pool, = group.pools
            pool.state.path = Path(tmp)
            errors = io.StringIO()
            errors.close()
            with contextlib.redirect_stderr(errors):
                group.record_served(pool, "worker")
            self.assertEqual(pool.state.served, {})

    async def test_reports_a_machine_that_lost_its_recipe(self):
        from mycelium.serving import Capacity, Gateway, PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            def gateway(*names):
                pools = [Gateway(client, dict(project="fixture", name=name, model_snapshots={"chat": "pinned"}),
                                 "demo", "caller", PoolState(Path(tmp, f"state{i}"), client, "fixture"), 1,
                                 clock=lambda: 100) for i, name in enumerate(names)]
                return Capacity(pools)

            group = gateway("large", "small")
            for pool, machine in zip(group.pools, ("a", "b")):
                group.record_served(pool, machine)
            client.status.return_value = dict(machines=[dict(id="a", lending=True, running=["job"]),
                                                        dict(id="b", lending=True), dict(id="c", lending=True)])

            def preview(jobs):
                return dict(sets=[[dict(reason=dict(code="starting" if (job["name"], job["allowed_machines"]) in (
                    ("large", ["a"]), ("small", ["b"])) else "cant_run_anywhere"))] for job in jobs])

            client.preview_replicas.side_effect = preview
            await group.check_offers()
            self.assertEqual(group.report(), dict(unoffered_machines=[]))
            # The recipe is removed "for now". Its machine sits idle.
            group = gateway("large")
            with patch("sys.stderr") as log:
                await group.check_offers()
                await group.check_offers()
            self.assertEqual(sum("b served this model with small" in str(c) for c in log.write.call_args_list), 1)
            self.assertEqual(group.report()["unoffered_machines"],
                             [dict(machine="b", idle=True, last_recipe="small", last_served=100)])
            # Different weights have proved nothing about that machine.
            group.pools[0].job["model_snapshots"] = {"chat": "newer"}
            await group.check_offers()
            self.assertEqual(group.unoffered, [])

    async def test_workflow_overflow_uses_the_second_engine(self):
        from mycelium import serving

        with tempfile.TemporaryDirectory() as tmp:
            client, group, turns = self.busy_group(tmp, {"only": 40})
            pool, = group.pools
            pool.published.add("second")
            pool.state.activity.update(engine=0, second=0)
            pool.connected["second"] = self.replica()
            pool.workflows.update("flow", dict(model="demo", used=True, child="engine", until=pool.clock() + 60))
            request = Mock()
            request.headers.getall = lambda name, default: ["flow"] if name == serving.WORKFLOW_HEADER else default
            used = []

            async def answer(request, body, pool, child, replica, workflow):
                used.append((child, workflow))

            with patch.object(serving, "answer_turn", answer):
                for active in (0, 1):
                    turns(active, 0)
                    await serving.serve(request, {}, [pool], pool.admission, group.reserve)
            self.assertEqual(used, [("engine", "flow"), ("second", None)])
            self.assertEqual(pool.workflows.child("flow"), "engine")

    def cold_group(self, tmp, **loads):
        """A model with no engine, and backends with these measured loads."""
        from mycelium.deployments import Deployment
        from mycelium.gguf import TARGETS
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        quotes = self.quotes(client)
        children = itertools.count(1)
        client.submit.side_effect = lambda job, **_: {"fan_out": {"children": [f"{job['name']}-{next(children)}"]}}
        client.withdraw_replica.side_effect = lambda child: dict(
            job_id=child, state="cancelled", will_not_run=True, release="not_applicable")
        pools = []
        for name, seconds in loads.items():
            state = PoolState(Path(tmp, name), client, "fixture")
            state.cold_ms = seconds and 1000 * seconds
            job = dict(project="fixture", name=name, targets=[TARGETS[1]], needs=dict(memory_gb=2))
            pools.append(Gateway(client, job, "demo", "caller", state, 1))
        group = Deployment(272000, pools)
        now = [0]
        group.clock = lambda: now[0]
        return client, group, quotes, now

    async def test_first_engine_follows_the_queues_choice(self):
        from mycelium.client import APIError
        from mycelium.serving import Refusal, request_capacity

        with tempfile.TemporaryDirectory() as tmp:
            client, group, answers, _ = self.cold_group(tmp, slow=272, fast=31)
            slow, fast = group.pools

            async def request():
                await request_capacity(group.pools, group.reserve)
                return slow.published, fast.published

            answers.update(slow=False, fast=False)
            with self.assertRaisesRegex(Refusal, "no room"):
                await request()
            client.submit.assert_not_called()
            answers["fast"] = True
            self.assertEqual(await request(), (set(), {"fast-1"}))
            self.assertNotIn("replica_spare", client.submit.call_args.args[0])
            self.assertTrue(client.submit.call_args.kwargs["queue_replicas"])
            answers["slow"] = True
            self.assertEqual(await request(), (set(), {"fast-1"}))
            # The old load stays until its replacement is in the queue.
            answers.update(stuck=True, fast=False)
            submit, client.submit.side_effect = client.submit.side_effect, APIError(400, "{}")
            with self.assertRaises(APIError):
                await request()
            self.assertEqual(fast.published, {"fast-1"})
            client.cancel.assert_not_called()
            client.submit.side_effect = submit
            self.assertEqual(await request(), ({"slow-2"}, set()))
            self.assertEqual(client.preview_replicas.call_args.kwargs["replaces"], ["fast-1"])
            client.cancel.assert_called_once_with("fast-1")

            # The old load comes up while the queue is answering, so it stays.
            def connects(*args, **options):
                slow.connected["slow-2"] = self.replica()
                return submit(*args, **options)

            answers.update(slow=False, fast=True)
            client.submit.side_effect = connects
            self.assertEqual(await request(), ({"slow-2"}, {"fast-3"}))
            client.cancel.assert_called_once_with("fast-1")

    async def test_turns_spread_by_engine_width(self):
        with tempfile.TemporaryDirectory() as tmp:
            _, group, *_ = self.cold_group(tmp, wide=10, narrow=10)
            for pool, slots in zip(group.pools, (10, 1)):
                pool.slots = slots
                pool.published.add("engine")
                pool.connected["engine"] = self.replica()
            for i in range(64):
                group.targets()[0].pending[i] = True
            self.assertEqual([len(r.pending) for r in group.targets()], [59, 5])

    async def test_broken_recipe_gives_way_and_backs_off(self):
        from mycelium.serving import request_capacity

        with tempfile.TemporaryDirectory() as tmp:
            client, group, _, now = self.cold_group(tmp, broken=None, works=100)
            broken, works = group.pools
            ended = set()
            client.get.side_effect = lambda job: dict(id=job, state="failed" if job in ended else "running", attempt=1,
                                                      release_confirmed=True)

            async def request(at):
                now[0] = at
                await request_capacity(group.pools, group.reserve)
                child, = broken.published | works.published
                ended.add(child)
                return child

            self.assertEqual(await request(0), "broken-1")  # no load measured, so as slow as the other
            self.assertEqual(await request(10), "works-2")
            works.failures, ended = 0, {"broken-1"}
            for child in list(works.published):
                await works.retire(child)
            self.assertEqual(await request(109), "works-3")
            await works.retire("works-3")
            ended.discard("works-3")
            self.assertEqual(await request(110), "broken-4")
            self.assertEqual(await request(309), "works-5")
            self.assertEqual(broken.failures, 2)

    async def test_one_worker_stops_before_unmeasured_growth(self):
        from mycelium.deployments import measure
        from mycelium.gguf import TARGETS
        from mycelium.serving import PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as root:
            state = PoolState(Path(root, "pool.json"), client, "test")
            state.deployment = {"profile": [[1, 2048, 1024], [2, 4096, 1024], [3, 5120, 1024]],
                                "last_probe": "fit", "peaks": []}
            args = SimpleNamespace()
            deadline = asyncio.get_running_loop().time() + 10
            probe = dict(client.get("first"), state="succeeded")
            probe["memory_attempts"][0]["memory_peak"]["pools_gb"]["ram"] = 5
            client.wait.return_value = probe
            client.submit.return_value = {"fan_out": {"children": ["first"]}}
            with patch("mycelium.deployments.engine_job", return_value={"run": {"command": ["verify", "relay", "url"]}}):
                batch = await measure(client, args, state, TARGETS, 3, deadline)
            self.assertEqual(tuple(batch), (1, 2048, 3072))
            client.submit.assert_called_once()
            saved = PoolState(state.path, client, "test")
            self.assertEqual(saved.deployment["peaks"], [{"ram": 5120}])
            self.assertEqual(saved.deployment["batch"], [1, 2048, 3072])

    async def test_reload_sizes_from_verified_peaks(self):
        from mycelium.deployments import Deployment
        from mycelium.gguf import TARGETS
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "state"), client, "fixture")
            state.deployment = dict(profile=[[1, 2048, 1024], [2, 4096, 1024], [3, 5120, 1024]],
                                    peaks=[{"ram": 3072}, {"ram": 6144}], batch=[1, 2048, 1024])
            job = dict(project="fixture", targets=TARGETS, needs=dict(memory_gb=2))
            pool = Gateway(client, job, "demo", "caller", state, 1)
            group = Deployment(272000, [pool], args=SimpleNamespace())
            with patch("mycelium.deployments.engine_job", return_value=job) as build:
                await group.size_engine()
                self.assertEqual(build.call_args.args[-1], (2, 4096, 2048))
                self.assertEqual(pool.slots, 2)
                # Reserve plus the actual peak fits exactly. One byte less
                # must choose the smaller verified engine after release.
                ram = client.status.return_value["machines"][0]["sample"]["pools"][0]
                ram["free_bytes"] = (7 << 30) - 1
                await group.size_engine()
                self.assertEqual(build.call_args.args[-1], (1, 2048, 1024))
                self.assertEqual(pool.slots, 1)
                saved = PoolState(state.path, client, "fixture")
                self.assertEqual(saved.deployment["batch"], [1, 2048, 1024])
                self.assertEqual(saved.recipe, pool.state.recipe)

    async def test_register_then_chat_and_recover(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.deployments import restore_deployments
        from mycelium.gguf import Model
        from mycelium.serving import restore

        client = self.one_worker()
        client.upload_file.return_value = {"sha256": "0" * 64, "size_bytes": 10}
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        snapshot = {"repo": "ggml-org/Test", "revision": "a" * 40, "files": ["test-Q4_K.gguf"]}
        spec = {"project": "fixture", "model_snapshots": {"chat": snapshot}, "targets": [{"platform": "metal"}],
                "environment": {"lock_file": "requirements.txt", "python": "3.12"},
                "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]}}
        args = SimpleNamespace(job=root / "job.json", state_file=root / "pool.json",
                               model="demo", cert=root / "public.crt", startup_timeout=10,
                               origin="https://localhost", deploy_context=272000, extra_job=None)
        args.job.write_text(json.dumps(spec))
        args.cert.write_text("test")
        (root / "requirements.txt").write_text("aiohttp==3.14.5")
        old = await restore(client, args, "caller")
        old.state.keys = {"existing": ["original"]}
        old.state.save()
        server = await restore_deployments(client, args, "caller")
        primary = server.aliases["demo"].pools[0]
        self.assertEqual(primary.state.relay_key, old.state.relay_key)
        self.assertEqual(primary.sets, {"existing": ["original"]})
        primary.connected["original"] = self.replica()
        request = dict(model="demo", repo="https://huggingface.co/ggml-org/Test",
                       revision="a" * 40, context=272000)
        headers = {"Authorization": "Bearer caller"}

        def download(child, name, path):
            path.write_text("[[1, 2048, 1024]]")
            return path

        client.download_result.side_effect = download
        client.wait.side_effect = lambda job, timeout: dict(client.get(job), state="succeeded")
        client.submit.side_effect = [
            {"fan_out": {"children": ["fit"]}}, {"fan_out": {"children": ["calibrate"]}},
            {"fan_out": {"children": ["one"]}},
        ]
        async with TestClient(TestServer(server.app())) as http:
            with patch.object(Model, "resolve", return_value=snapshot) as resolve:
                path = "/v1/deployments"
                response = await http.put(path, json=request)
                self.assertEqual(response.status, 401)
                for field in ("replicas", "slots", "agents"):
                    response = await http.put(path, json={**request, field: 2}, headers=headers)
                    self.assertEqual(response.status, 400)
                resolve.assert_not_called()
                response = await http.put(path, json=request, headers=headers)
                self.assertEqual((await response.json())["state"], "loaded")
                client.submit.assert_not_called()
                request["model"] = "new"
                for _ in range(2):
                    response = await http.put(path, json=request, headers=headers)
                    self.assertEqual((await response.json())["state"], "not_loaded")
                client.download_result.assert_called_once()
                self.assertEqual(client.wait.call_count, 2)
                self.assertEqual(client.submit.call_count, 2)
                self.assertEqual(server.aliases["new"].pools[0].state.deployment["peaks"], [{"ram": 4096}])
                response = await http.put("/v1/replicas", json={"model": "new", "replicas": 4}, headers=headers)
                self.assertEqual(response.status, 404)
                response = await http.post("/v1/chat/completions", json={"model": "new"}, headers=headers)
                self.assertEqual((response.status, response.headers["Retry-After"]), (503, "5"))
                job = client.submit.call_args.args[0]
                self.assertEqual(job["model_snapshots"]["chat"], snapshot)
                self.assertEqual(job["class"], "interactive")
                self.assertTrue(job["preemptible"])
                self.assertEqual(job["run"]["sidecars"][0]["command"][:3], ["python3", "llama.py", "serve"])
                restored = await restore_deployments(client, args, "caller")
                self.assertEqual(restored.aliases["new"].pools[0].published, {"one"})

    async def test_queued_resize_survives_shutdown_and_interrupted_replacement(self):
        from aiohttp import web, WSServerHandshakeError
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.client import APIError
        from mycelium.serving import PoolState, restore

        client = self.one_worker()
        client.upload_file.return_value = {"sha256": "0" * 64, "size_bytes": 10}
        client.get.side_effect = lambda job: {"id": job, "state": job if job in {"failed", "cancelled"} else "queued"}
        client.submit.side_effect = [
            {"fan_out": {"children": ["first", "second"]}},
            APIError(400, '{"code":"no_qualified_target"}'),
            {"fan_out": {"children": ["failed", "cancelled"]}},
            {"fan_out": {"children": ["larger-1"]}},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(job=root / "job.json", state_file=root / "pool.json",
                                   model="demo", cert=root / "public.crt", startup_timeout=1,
                                   origin="https://localhost")
            spec = {"project": "fixture", "needs": {"memory_gb": 4},
                    "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]}}
            args.job.write_text(json.dumps(spec))
            args.cert.write_text("test")
            pool = await restore(client, args, "caller")
            headers = {"Authorization": "Bearer caller"}
            async with TestClient(TestServer(pool.app())) as http:
                self.assertEqual((await http.put("/v1/replicas", headers=headers)).status, 404)
                client.submit.assert_not_called()
                await pool.reserve(2, pool.job)
            client.submit.assert_called_once()
            client.cancel_submission.assert_not_called()
            old = next(iter(pool.sets))
            spec["run"]["sidecars"][0]["command"] = ["engine", "--parallel", "4"]
            spec["needs"]["memory_gb"] = 12
            args.job.write_text(json.dumps(spec))

            def live():
                replica = self.replica()
                replica.answer = AsyncMock(return_value=web.json_response({"reply": "old"}))
                return replica

            for terminal in (False, True):
                rejected = await restore(client, args, "caller")
                rejected.connected = {"first": live(), "second": live()}
                async with TestClient(TestServer(rejected.app())) as http:
                    if terminal:
                        relay = {"Authorization": "Bearer " + rejected.state.relay_key}
                        for child in ("failed", "cancelled"):
                            with self.assertRaises(WSServerHandshakeError) as refused:
                                await http.ws_connect(f"/replica/{child}/1", headers=relay)
                            self.assertEqual(refused.exception.status, 409)
                    await rejected.replacement_task
                    self.assertEqual(rejected.replacement, "failed")
                    await rejected.remove_finished()
                    self.assertEqual(rejected.published, {"first", "second"})
                    self.assertEqual(rejected.slots, 1)
                    response = await http.post("/v1/chat/completions", headers=headers, json={"model": "demo"})
                    self.assertEqual((await response.json())["reply"], "old")
            self.assertEqual(client.cancel_submission.call_count, 1)
            self.assertNotEqual(client.cancel_submission.call_args.args[1], old)
            self.assertEqual(PoolState(args.state_file, client, "fixture").keys, {old: ["first", "second"]})

            def interrupted(project, key):
                self.assertEqual(key, old)
                saved = PoolState(args.state_file, client, project)
                new = client.submit.call_args.args[0]
                self.assertEqual(new["needs"]["memory_gb"], 12)
                self.assertTrue(client.submit.call_args.kwargs["queue_replicas"])
                self.assertEqual(saved.keys, {old: None, new["submission_key"]: ["larger-1"]})
                raise TimeoutError()

            client.cancel_submission.side_effect = interrupted
            args.startup_timeout = 10
            replacement = await restore(client, args, "caller")
            replacement.connected = {"first": live(), "second": live()}
            submitted = asyncio.Event()
            submit_set = replacement.submit_set

            async def stage(*pos, **kw):
                key = await submit_set(*pos, **kw)
                submitted.set()
                return key

            replacement.submit_set = stage
            async with TestClient(TestServer(replacement.app())) as http:
                await asyncio.wait_for(submitted.wait(), 2)
                self.assertEqual(client.submit.call_args.kwargs["replicas"], 1)
                response = await http.post("/v1/chat/completions", headers=headers, json={"model": "demo"})
                self.assertEqual(response.status, 200)
                self.assertEqual(replacement.published, {"first", "second"})
                self.assertEqual(client.cancel_submission.call_count, 1)
                replacement.connected["larger-1"] = live()
                replacement.changed.set()
                await asyncio.wait_for(replacement.replacement_task, 2)
                self.assertEqual(replacement.published, {"larger-1"})
                self.assertEqual(replacement.slots, 4)
                self.assertIn(old, replacement.releasing)
            client.cancel_submission.side_effect = None
            restored = await restore(client, args, "caller")
            self.assertEqual(restored.published, {"larger-1"})
            self.assertEqual(client.submit.call_count, 4)
            client.cancel_submission.assert_called_with("fixture", old)
            await restored.release()
            self.assertFalse(PoolState(args.state_file, client, "fixture").keys)

    async def test_shrink_fences_uncertain_child_on_cancellation_timeout(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "state.json"), client, "fixture")
            state.keys = {"old": ["first", "second"]}
            state.save()
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            for child in pool.published:
                replica = pool.connected[child] = self.replica()
                replica.answer = AsyncMock(return_value=web.json_response({"id": child}))
            headers = {"Authorization": "Bearer caller"}
            client.cancel.side_effect = [TimeoutError(), client.cancel.return_value]
            async with TestClient(TestServer(pool.app())) as http:
                shrink = {"model": "demo", "engine": "first"}
                response = await http.post("/v1/drain", headers=headers, json=shrink)
                self.assertEqual((response.status, response.headers["Retry-After"]), (503, "5"))
                self.assertEqual((await response.json())["error"]["code"], "release_pending")
                self.assertEqual(set(pool.live()), {"second"})
                self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["first", "second"]})
                response = await http.post("/v1/chat/completions", headers=headers, json={"model": "demo"})
                self.assertEqual(response.status, 200)
                await pool.expire()
                self.assertEqual(pool.published, {"second"})
                self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["second"]})
                client.submit.assert_not_called()
                client.cancel_submission.assert_not_called()

    async def test_legacy_ceiling_keeps_active_engine_without_growth(self):
        from mycelium.serving import Gateway, PoolState

        client = Mock(url="test")
        client.get.side_effect = lambda job: {"id": job, "state": "failed" if job == "gone" else "queued"}
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "pool.json"), client, "fixture")
            state.keys = {"old": ["gone", "reloading"]}
            state.save()
            legacy = json.loads(state.path.read_bytes())
            del legacy["on_demand"]
            legacy["ceiling"] = 2
            state.path.write_text(json.dumps(legacy))
            state = PoolState(state.path, client, "fixture")
            state.recover(client)
            client.cancel_submission.assert_not_called()
            gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            from mycelium.serving import request_capacity
            self.quotes(client)
            await request_capacity([gateway], gateway.capacity.reserve)
            client.submit.assert_not_called()
            self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["reloading"]})
            gateway.connected["reloading"] = self.replica()
            gateway.connected["reloading"].pending[0] = True
            await request_capacity([gateway], gateway.capacity.reserve)
            client.submit.assert_not_called()
            self.assertEqual(gateway.published, {"reloading"})
            self.assertNotIn("ceiling", json.loads(state.path.read_bytes()))
            self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["reloading"]})

    async def test_restart_fences_submit_with_no_reply(self):
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        client.submit.side_effect = SystemExit("lost process")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "pool.json")
            state = PoolState(path, client, "fixture")
            gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            with self.assertRaises(SystemExit):
                await gateway.reserve(1, gateway.job)
            self.assertEqual(path.stat().st_mode & 0o077, 0)
            key = client.submit.call_args.args[0]["submission_key"]
            PoolState(path, client, "fixture").recover(client)
            client.cancel_submission.assert_called_once_with("fixture", key)

    def test_stage_lock_and_public_certificate_only(self):
        from mycelium.serving import prepare

        client = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "job.json")
            path.write_text(json.dumps({
                "project": "fixture", "environment": {"lock_file": "requirements.txt", "python": "3.12"},
                "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]},
            }))
            lock = Path(tmp, "requirements.txt")
            lock.write_text("aiohttp==3.14.5")
            from transfer_tls import transfer_tls
            cert, key = transfer_tls(self)
            with self.assertRaises(ValueError):
                prepare(client, path, "https://localhost", key, "worker")
            client.upload_file.assert_not_called()
            job = prepare(client, path, "https://localhost", cert, "worker")
            self.assertEqual(base64.b64decode(job["environment"]["files"][lock.name]), lock.read_bytes())
            self.assertEqual(set(job["files"]), {"relay.py", "relay.crt", "relay.key", "engine_pool.py"})


@unittest.skipUnless(os.environ.get("MYCE_TEST_SERVING") == "1", "requires myce dev --workers 2")
class ServingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from aiohttp import ClientSession, web
        from mycelium.serving import Client, restore

        client = Client(timeout=15)
        address = urlsplit(client.url)
        self.assertIn("MYCE_QUEUE", os.environ)
        self.assertEqual(address.scheme, "http")
        self.assertTrue(ipaddress.ip_address(address.hostname).is_loopback)
        sock = socket.socket()
        self.addCleanup(sock.close)
        sock.bind(("localhost", 0))
        origin = f"https://localhost:{sock.getsockname()[1]}"
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        directory = Path(tmp.name)
        cert = await asyncio.to_thread(certificates, directory)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, directory / "localhost.key")
        trust = ssl.create_default_context(cafile=directory / "root.pem")
        needs = {"platform": ["fake"], "memory_gb": 6, "host_memory_gb": 1}
        spec = {
            "project": "fixture", "name": "batched", "needs": needs,
            "inputs": {"engine.py": str(Path(__file__).resolve()), "root.pem": "root.pem"},
            "run": {"command": [sys.executable], "sidecars": [{
                "name": "engine", "port": 0, "command": [sys.executable, "engine.py", origin],
                "readiness": {"path": "/health", "timeout": "30s"},
            }]},
        }
        args = SimpleNamespace(job=directory / "job.json", state_file=directory / "pool.json",
                               model="demo", startup_timeout=30, origin=origin, cert=cert)
        args.job.write_text(json.dumps(spec))
        started = asyncio.Event()

        self.finish_turn = asyncio.Event()

        async def mark_started(request):
            started.set()
            await self.finish_turn.wait()
            return web.Response()

        async def launch(crash=False, gateway=None):
            if gateway is None:
                gateway = await restore(client, args, "caller")
            app = gateway.app()
            if crash:
                app.on_shutdown.remove(gateway.shutdown)
            app.router.add_post("/started", mark_started)
            runner = web.AppRunner(app, handler_cancellation=True)
            await runner.setup()
            self.addAsyncCleanup(runner.cleanup)
            await web.SockSite(runner, sock.dup(), ssl_context=tls).start()
            return gateway, runner

        session = ClientSession()
        self.addAsyncCleanup(session.close)

        async def send(method, path, data=None, token="caller"):
            async with session.request(method, origin + path, json=data, ssl=trust,
                                       headers={"Authorization": "Bearer " + token}) as reply:
                if reply.content_type == "application/json":
                    return reply.status, await reply.json()
                return reply.status, await reply.text()

        def chat(text, stream=False):
            return send("POST", "/v1/chat/completions", {
                "model": "demo", "stream": stream, "messages": [{"role": "user", "content": text}],
            })

        self.client, self.args, self.spec = client, args, spec
        self.launch, self.send, self.chat = launch, send, chat
        self.session, self.trust, self.started = session, trust, started

    async def test_worker_witnesses_qualified_sidecar_before_it_can_serve(self):
        from mycelium.qualified_gateway import QualifiedGateway

        # The dev queue simulates cards. Substitute only the approved recipe
        # and engine, keeping real worker reports, HTTPS and both launch gates.
        args = self.args
        args.idle_seconds = 60
        args.qualified_config = args.job.with_name("gateway.json")
        args.qualified_config.write_text(json.dumps(dict(project="fixture", scope="test", store="proofs",
                                                        probes=["fake"], artifacts="fake")))
        gateway = QualifiedGateway(self.client, args, "caller")
        gateway.store.serving_catalog = lambda scope, *, allowed_machines: {
            "demo": dict(coverage=[dict(features=["chat", "stream"], context=4096)])}
        machines = await asyncio.to_thread(self.client.status, sections="machines")
        inventory = next(m["inventory"] for m in machines["machines"] if m["id"] == "fake-1")
        card = next(d for d in inventory["devices"] if d["id"] == "fake:0")
        quote = dict(version=2, rows=[dict(machine="fake-1", inventory=inventory["fingerprint"],
                                          device=card["id"], fingerprint=card["fingerprint"], variant=0,
                                          host_peers=0, device_peers=0, low_us=1000, high_us=2000)])
        cost = dict(warm=[dict(features=["chat", "stream"])],
                    turn_budget=dict(first_us=1_000_000, token_us=50_000, grace_us=15_000_000))
        route = dict(machine="fake-1", device="fake:0", generation=gateway.store.generation,
                     slots=2, window=4096, request=dict(model="demo", context=4096),
                     target="a" * 64, recipe="b" * 64, cost=cost,
                     placement_cost=quote, host_costs=[cost], availability=dict(enabled=True, ready=True))
        gateway.routes = lambda *a, **kw: [route]
        gateway.store.approved = lambda candidate: candidate["recipe"] == route["recipe"]
        reason = "architecture: simulated device fixture"
        self.spec["needs"]["gpu"] = dict(devices=[card["id"]])
        self.spec.update(exclusive_device=True, allowed_machines=["fake-1"],
                         requirement_reasons={"host": reason, "device": reason})
        gateway.artifact_map.write_text("{}")
        gateway.store.stage_serving_artifacts = lambda route, paths: self.spec
        await self.launch(gateway=gateway)
        status, reply = await self.chat("load")
        self.assertEqual((status, reply["error"]["code"]), (503, "not_ready"))
        pool, = gateway.pools()
        self.assertEqual(pool.requested, 1)
        await asyncio.wait_for(pool.ready(), timeout=30)
        turns = await asyncio.gather(self.chat("left"), self.chat("right"))
        self.assertEqual([status for status, _ in turns], [200, 200])
        self.assertEqual([body["choices"][0]["message"]["content"] for _, body in turns], ["left", "right"])
        self.assertEqual({body["id"] for _, body in turns}, pool.published)
        running = await asyncio.to_thread(self.client.get, turns[0][1]["id"])
        self.assertEqual(running["replica_host_limit"], 1)
        self.assertNotIn("placement_cost", running["spec"])
        await pool.release()

    async def test_reclaim(self):
        from aiohttp import ClientPayloadError

        client, needs, origin = self.client, self.spec["needs"], self.args.origin
        launch, send, chat = self.launch, self.send, self.chat
        session, trust, started = self.session, self.trust, self.started
        gateway, runner = await launch(crash=True)
        self.assertEqual((await send("GET", "/v1/models", token=gateway.state.relay_key))[0], 401)
        self.assertEqual((await send("GET", "/replica/test/1"))[0], 401)
        self.assertEqual((await send("GET", "/v1/models"))[1]["data"][0]["id"], "demo")
        self.assertEqual(gateway.requested, 0)
        cold_status, cold = await chat("cold start")
        self.assertEqual((cold_status, cold["error"]["code"]), (503, "not_ready"))
        self.assertNotIn("available", cold["error"])
        await asyncio.wait_for(gateway.ready(), timeout=30)
        self.assertEqual((await chat("cold start"))[0], 200)
        self.assertEqual(gateway.requested, 1)

        # The sole engine failed before the gateway restarted. The next
        # chat must cold-start a replacement without an intervening resize.
        failed = next(iter(gateway.live()))
        self.assertEqual((await chat("crash engine"))[0], 503)
        result = await asyncio.to_thread(client.wait, failed, timeout=30)
        self.assertEqual(result["state"], "failed")
        await runner.cleanup()
        gateway, runner = await launch(crash=True)
        self.assertEqual((await chat("after failure"))[0], 503)
        await asyncio.wait_for(gateway.ready(), timeout=30)
        status, reply = await chat("after failure")
        self.assertEqual(status, 200)
        self.assertNotEqual(reply["id"], failed)
        self.assertEqual(reply["choices"][0]["message"]["content"], "after failure")
        self.assertEqual(gateway.requested, 1)

        await gateway.reserve(2, gateway.job)
        await asyncio.wait_for(gateway.ready(), timeout=30)
        replies = await asyncio.gather(*(chat(str(i)) for i in range(40)))
        for i, (status, reply) in enumerate(replies):
            self.assertEqual(status, 200)
            self.assertEqual(reply["choices"][0]["message"]["content"], str(i))
        counts = Counter(reply["id"] for _, reply in replies)
        self.assertEqual(set(counts), set(gateway.live()))
        self.assertEqual(len(counts), 2)
        self.assertTrue((await chat("stream", stream=True))[1].endswith("data: [DONE]\n\n"))

        # Cut a visible stream. The client sees truncation, never another
        # engine's continuation. The same attempt should reconnect.
        async with session.post(origin + "/v1/chat/completions", ssl=trust,
                                headers={"Authorization": "Bearer caller"},
                                json={"model": "demo", "stream": True,
                                      "messages": [{"role": "user", "content": "interrupt"}]}) as response:
            job = (await response.content.readline()).decode().strip().removeprefix("data: ")
            lost = gateway.live()[job]
            await lost.ws.close()
            self.assertFalse(lost.available)
            with self.assertRaises(ClientPayloadError):
                await asyncio.wait_for(response.read(), timeout=5)
        await asyncio.wait_for(gateway.ready(), timeout=10)
        self.assertIsNot(gateway.live()[job], lost)
        self.assertEqual(gateway.live()[job].attempt, 1)

        # Lose the gateway without its release hook and reopen the same pool.
        original = set(gateway.live())
        for replica in gateway.live().values():
            await replica.ws.close()
        await runner.cleanup()
        gateway, runner = await launch()
        await asyncio.wait_for(gateway.ready(), timeout=15)
        self.assertEqual(set(gateway.live()), original)
        self.assertEqual([r.attempt for r in gateway.live().values()], [1, 1])
        self.assertEqual((await chat("restored"))[0], 200)

        selected = next(iter(gateway.live()))
        machine = (await asyncio.to_thread(client.get, selected))["machine"]
        pending = asyncio.create_task(chat(selected, stream=True))
        self.addCleanup(pending.cancel)
        await asyncio.wait_for(started.wait(), timeout=10)
        production = await asyncio.to_thread(client.submit, {
            "project": "fixture", "name": "reclaim", "class": "production", "needs": needs,
            "advanced": {"pin": {"host": machine, "reason": "architecture: exercise one fake accelerator"}},
            "run": {"command": ["true"]},
        })
        await asyncio.wait_for(gateway.connected[selected].drain_started.wait(), timeout=30)
        self.assertFalse(pending.done())
        self.finish_turn.set()
        status, stream = await asyncio.wait_for(pending, timeout=30)
        self.assertEqual(status, 200)
        self.assertEqual(stream, f"data: {selected}\n\ndata: [DONE]\n\n")
        done = await asyncio.to_thread(client.wait, production["id"], timeout=40)
        self.assertEqual(done["state"], "succeeded")
        status, report = await send("GET", "/status")
        self.assertEqual(status, 200)
        self.assertEqual(report["data"][0]["loading"], 0)
        self.assertEqual(set(gateway.live()), original - {selected})
        self.assertEqual(gateway.requested, 1)
        await gateway.release()
        self.assertEqual(gateway.live(), {})

    async def test_replacement_preserves_a_workflow_until_close(self):
        from mycelium.serving import ADMISSION_HEADER, restore
        from mycelium.workflow import Workflow

        gateway, runner = await self.launch()
        await gateway.reserve(1, gateway.job)
        await asyncio.wait_for(gateway.ready(), timeout=30)
        child, = gateway.live()
        status, lease = await self.send("POST", "/v1/workflows", {"model": "demo"})
        self.assertEqual(status, 200)
        workflow = lease["id"]

        async def turn(pin=None):
            headers = {"Authorization": "Bearer caller", "X-Mycelium-Workflow": workflow}
            if pin:
                headers["X-Mycelium-Resident-Only"] = pin
            body = {"model": "demo", "messages": [{"role": "user", "content": "continue"}]}
            async with self.session.post(self.args.origin + "/v1/chat/completions", json=body,
                                         headers=headers, ssl=self.trust) as reply:
                return reply.status, await reply.json()

        self.assertEqual((await turn())[0], 200)
        await runner.cleanup()
        self.spec["name"] = "revised"
        self.args.job.write_text(json.dumps(self.spec))
        gateway = await restore(self.client, self.args, "caller")
        gateway.submit_set = AsyncMock(wraps=gateway.submit_set)
        connect = gateway.connect
        reconnect = asyncio.Event()
        allow_reconnect = asyncio.Event()
        candidate = asyncio.Event()
        allow_candidate = asyncio.Event()
        refused = asyncio.Future()
        chat = gateway.chat

        async def late_connect(request):
            if request.match_info["job"] == child:
                reconnect.set()
                await allow_reconnect.wait()
            else:
                candidate.set()
                await allow_candidate.wait()
            return await connect(request)

        async def observe_chat(request):
            reply = await chat(request)
            if reply.status == 503 and not refused.done():
                refused.set_result(reply.headers.get(ADMISSION_HEADER))
            return reply

        gateway.connect = late_connect
        gateway.chat = observe_chat
        gateway, runner = await self.launch(gateway=gateway)
        try:
            await asyncio.wait_for(reconnect.wait(), timeout=30)
            async with gateway.admission:
                await gateway.expire()
            self.assertEqual(gateway.live(), {})
            gateway.submit_set.assert_not_called()
            self.assertEqual(gateway.published, {child})
        finally:
            allow_reconnect.set()

        async def old_ready():
            return child in gateway.live()

        await self.until("old engine reconnects", old_ready, seconds=30)
        status, ordinary = await self.chat("ordinary turn while replacement waits")
        self.assertEqual((status, ordinary["id"]), (200, child))
        status, deployments = await self.send("GET", "/v1/deployments?resident_only=1")
        self.assertEqual(status, 200)
        row = deployments["data"][0]
        self.assertEqual(row["replacement"], "waiting")
        pin = row["resident_allocation"]
        path = "/v1/workflows/" + workflow
        self.assertEqual((await self.send("PUT", path, {"model": "demo"}))[0], 200)
        status, answer = await turn(pin)
        self.assertEqual(status, 200)
        self.assertEqual(answer["id"], child)
        gateway.submit_set.assert_not_called()
        self.assertEqual((await self.send("DELETE", path, {"model": "demo"}))[0], 204)

        async def first_turn(scope):
            async with scope.chat([{"role": "user", "content": "first turn during replacement"}]) as reply:
                return (await reply.json())["id"]

        try:
            await asyncio.wait_for(candidate.wait(), timeout=30)
            status, report = await self.send("GET", "/status")
            self.assertEqual(status, 200)
            self.assertEqual(report["data"][0]["replacement"], "starting")
            async with Workflow.open(self.args.origin + "/v1", "caller", "demo", ssl=self.trust) as scope:
                pending = asyncio.create_task(first_turn(scope))
                try:
                    self.assertEqual(await asyncio.wait_for(refused, timeout=10), "waiting")
                    self.assertFalse(gateway.workflows.lease(scope.key)["used"])
                    allow_candidate.set()
                    await asyncio.wait_for(gateway.ready(), timeout=30)
                    self.assertIn(await asyncio.wait_for(pending, timeout=10), gateway.published)
                finally:
                    if not pending.done():
                        pending.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await pending
        finally:
            allow_candidate.set()
        gateway.submit_set.assert_awaited_once()
        self.assertEqual(len(gateway.published), 1)
        self.assertNotIn(child, gateway.published)
        self.assertEqual((await self.chat("replaced"))[0], 200)
        await gateway.release()

    async def test_replace_legacy_engines(self):
        # Preserve both legacy engines until a replacement is ready.
        gateway, runner = await self.launch()
        self.assertEqual(gateway.requested, 0)
        await gateway.reserve(2, gateway.job)
        await asyncio.wait_for(gateway.ready(), timeout=30)
        original = set(gateway.live())
        batch = await asyncio.to_thread(self.client.submit, {
            "project": "fixture", "name": "batch", "class": "experiment", "needs": self.spec["needs"],
            "advanced": {"exclusive": "device"}, "run": {"command": ["true"]},
        })
        await runner.cleanup()
        self.spec["needs"]["memory_gb"] = 5
        self.args.startup_timeout = 1
        self.args.job.write_text(json.dumps(self.spec))
        gateway, runner = await self.launch()
        await asyncio.wait_for(gateway.ready(), timeout=30)
        self.assertEqual(gateway.replacement, "failed")
        self.assertEqual(set(gateway.live()), original)
        self.assertEqual((await self.chat("old engines"))[0], 200)
        await runner.cleanup()

        waiting = await asyncio.to_thread(self.client.get, batch["id"])
        self.assertEqual(waiting["state"], "queued")
        self.assertFalse(waiting.get("attempt"))
        # One replacement fits beside the existing engines. Once ready,
        # it frees the other worker for the waiting experiment.
        self.spec["needs"]["memory_gb"] = 1.5
        self.args.startup_timeout = 30
        self.args.job.write_text(json.dumps(self.spec))
        gateway, runner = await self.launch()
        await asyncio.wait_for(gateway.ready(), timeout=45)
        self.assertEqual(len(gateway.live()), 1)
        self.assertTrue(original.isdisjoint(gateway.live()))
        self.assertEqual((await self.chat("replaced"))[0], 200)
        self.assertEqual((await asyncio.to_thread(self.client.wait, batch["id"], timeout=30))["state"], "succeeded")
        await gateway.release()
        self.assertEqual(gateway.live(), {})

    REASON = "architecture: simulated host fixture"

    async def occupy(self, name, host, needs, **fields):
        """Start other work on one host."""
        spec = dict(project="fixture", name=name, allowed_machines=[host], needs=dict(cpu_cores=1, **needs),
                    requirement_reasons={"host": self.REASON, "device": self.REASON}, run={"command": ["sleep", "600"]},
                    **{"class": "experiment", **fields})
        return (await asyncio.to_thread(self.client.submit, spec))["id"]

    async def until(self, what, check, seconds=30):
        end = time.monotonic() + seconds
        while not (value := await check()):
            self.assertLess(time.monotonic(), end, what)
            await asyncio.sleep(0.1)
        return value

    async def running(self, job):
        view = await asyncio.to_thread(self.client.get, job)
        return view["state"] == "running" and view["machine"]

    async def leave(self, job):
        await asyncio.to_thread(self.client.cancel, job)
        await self.until("the job is gone", lambda: asyncio.to_thread(
            lambda: self.client.get(job).get("release_confirmed") is True))

    @contextlib.asynccontextmanager
    async def group(self, *recipes):
        """Serve one model from these recipes, checking for growth often."""
        from mycelium import serving
        from mycelium.deployments import restore_deployments

        args = self.args
        paths = [args.job.with_name(f"recipe-{i}.json") for i in range(len(recipes))]
        for path, fields in zip(paths, recipes):
            spec = json.loads(json.dumps(self.spec))
            spec["run"]["sidecars"][0]["command"] += fields.pop("flags", [])
            spec.update(model_snapshots={}, targets=[{"platform": "fake"}], requirement_reasons={"host": self.REASON}, **fields)
            path.write_text(json.dumps(spec))
        args.job, *args.extra_job = paths
        args.deploy_context, args.idle_seconds, args.engine_model = 4096, 600, None
        with patch.object(serving, "GROWTH_SECONDS", 0.5):
            gateway = await restore_deployments(self.client, args, "caller")
            await self.launch(gateway=gateway)
            self.addCleanup(self.finish_turn.set)  # runs before the gateway waits for its turns
            yield gateway.aliases["demo"]

    def engines(self, group):
        return {child for pool in group.pools for child in pool.live()}

    async def crowd(self, group, only):
        """Hold more long turns than one engine has slots, for longer than a load takes."""
        turns = [asyncio.create_task(self.chat(only, stream=True)) for _ in range(6)]
        await self.until("turns have waited a whole load",
                         lambda: asyncio.sleep(0, group.full_since is not None and group.due() < -1))
        return turns

    @unittest.skipUnless(os.environ.get("MYCE_TEST_WORKERS") == "3", "requires myce dev --workers 3")
    async def test_waiting_chat_fills_each_card_that_opens(self):
        client, card = self.client, {"platform": ["fake"], "memory_gb": 6}
        # One card is busy. The next host lacks only declared RAM: its job
        # uses almost none. The third serves the model with another recipe.
        busy = await self.occupy("busy", "fake-1", card, advanced={"exclusive": "device"})
        declared = await self.occupy("declared", "fake-2", {"host_memory_gb": 7.5})
        for job in (busy, declared):
            await self.until("both hosts are taken", lambda: self.running(job))
        self.args.job.with_name("requirements.txt").write_text("# No machine has built this environment.\n")
        async with self.group(
                dict(allowed_machines=["fake-1", "fake-2"], environment=dict(lock_file="requirements.txt", python="3.12")),
                dict(allowed_machines=["fake-3"], flags=["--parallel", "2"])) as group:
            def loaded(count):
                return lambda: asyncio.sleep(0, len(self.engines(group)) == count)

            self.assertEqual((await self.chat("hello"))[0], 503)
            await self.until("the idle machine serves", loaded(1))
            status, reply = await self.chat("hello")
            self.assertEqual(status, 200)
            only = reply["id"]
            self.assertEqual(await self.running(only), "fake-3")

            # No card is open to another engine.
            turns = await self.crowd(group, only)
            self.assertEqual(self.engines(group), {only})

            # The card opens, but it is the only one a waiting job can use.
            await self.occupy("beside", "fake-1", {"host_memory_gb": 4})
            last = await self.occupy("last card", "fake-1", dict(card, host_memory_gb=5))
            await self.leave(busy)
            await asyncio.sleep(3)
            self.assertEqual(self.engines(group), {only})
            self.assertEqual((await asyncio.to_thread(client.get, last))["state"], "queued")
            self.assertTrue(group.report()["blocked"])

            await asyncio.to_thread(client.cancel, last)
            # A Mac builds at background priority, which took a minute on a busy one.
            await self.until("a second engine builds its environment and fills the open card", loaded(2), 120)
            other, = self.engines(group) - {only}
            self.assertEqual(await self.running(other), "fake-1")
            self.assertFalse(any(turn.done() for turn in turns))
            status, reply = await self.chat("served while the first engine is full")
            self.assertEqual((status, reply["id"]), (200, other))

            # Production takes the card back and the first engine keeps serving.
            production = await self.occupy("urgent", "fake-1", card, **{
                "class": "production", "advanced": {"exclusive": "device"}})
            await self.until("production runs", lambda: self.running(production))
            self.assertEqual(self.engines(group), {only})
            self.finish_turn.set()
            self.assertEqual({status for status, _ in await asyncio.gather(*turns)}, {200})

            # Both recipes have served. Take away the one that fits fake-3.
            await group.check_offers()
            self.assertEqual(group.unoffered, [])
            pools, group.pools = group.pools, group.pools[:1]
            await group.check_offers()
            self.assertEqual([row["machine"] for row in group.unoffered], ["fake-3"])
            group.pools = pools

            # The machine with the only engine disappears. Chat asks again,
            # as clients do, and the other recipe serves it.
            await self.leave(production)
            await asyncio.to_thread(client._call, "POST", "/api/dev/workers/fake-3/lose", {})

            async def served():
                status, reply = await self.chat("still there?")
                return status == 200 and reply["id"]

            another = await self.until("another machine serves", served, 60)
            self.assertNotEqual(another, only)
            self.assertEqual(await self.running(another), "fake-1")

    @unittest.skipUnless(os.environ.get("MYCE_TEST_CARDS") == "3", "requires myce dev --workers 1 --fake-cards 3")
    async def test_added_engine_leaves_a_waiting_job_all_its_cards(self):
        card = dict(platform=["fake"], memory_gb=6, host_memory_gb=1)
        busy = await self.occupy("busy", "fake-1", card, advanced={"exclusive": "device"})
        await self.until("one card is busy", lambda: self.running(busy))
        async with self.group(dict(allowed_machines=["fake-1"])) as group:
            await self.chat("hello")
            only, = await self.until("an engine serves", lambda: asyncio.sleep(0, self.engines(group)))
            pair = await self.occupy("pair", "fake-1", dict(card, memory_gb=14, gpu={"shardable": True}),
                                     advanced={"exclusive": "device"})
            turns = await self.crowd(group, only)
            await asyncio.sleep(3)
            self.assertEqual(self.engines(group), {only})
            await self.leave(busy)
            await self.until("the waiting job takes both cards", lambda: self.running(pair))
            self.assertEqual(self.engines(group), {only})
            await self.leave(pair)
            await self.until("a second engine fills an open card", lambda: asyncio.sleep(0, len(self.engines(group)) == 2))
            self.finish_turn.set()
            self.assertEqual({status for status, _ in await asyncio.gather(*turns)}, {200})


if __name__ == "__main__":
    engine(sys.argv[1])
