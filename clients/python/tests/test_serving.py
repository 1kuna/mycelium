"""Exercise HTTPS, real attempts and preemption with a disposable two-worker queue."""
import asyncio
import base64
from collections import Counter
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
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

    async def chat(request):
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
            # Start an answer that can't finish before reclaim. The client
            # should only see the other worker's complete JSON response.
            response = web.StreamResponse(headers={"Content-Type": "application/json"})
            await response.prepare(request)
            await response.write(b'{"incomplete":')
            async with ClientSession() as client:
                async with client.post(origin + "/started", ssl=ssl.create_default_context(cafile="root.pem")) as ack:
                    ack.raise_for_status()
            await asyncio.Future()
        if data.get("stream"):
            return web.Response(body=b'data: {"choices":[]}\n\ndata: [DONE]\n\n', content_type="text/event-stream")
        return web.json_response({"id": job, "choices": [{"message": {"role": "assistant", "content": text}}]})

    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_post("/v1/chat/completions", chat)
    web.run_app(app, host=socket.gethostbyname("localhost"), port=int(os.environ["MYCE_SIDECAR_PORT"]),
                access_log=None, shutdown_timeout=0.1)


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
        grid = {name: dict(prompt_tokens=n, output_tokens=m) for name, n, m in
                (("short", 64, 32), ("middle", 8192, 1024), ("long", 271968, 32))}
        self.manifest = dict(schema=1, target=target, draft_sources=[draft], candidates=[self.candidate],
                             suite=digest("suite"), policy=digest("policy"), workloads=grid)
        self.hardware = dict(os="linux", arch="arm64", cpu="example", isa="asimd", backend="cuda",
                             device="accelerator", layout="unified", ram_bytes=64 << 30, device_bytes=None,
                             topology="one", driver="1", runtime="2")
        self.files = {"target/" + part["name"]: part["sha256"] for part in weights["files"]}
        self.files["draft/Draft-BF16.gguf"] = draft["files"][0]["sha256"]
        for key in ("archive", "binary", "environment"):
            self.files["engine/" + key] = engine[key]
        self.job_id = "eval"
        self.bind_report()
        self.observe()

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

    def observe(self):
        device = dict(id="cuda:0", platform="cuda", fingerprint="card",
                      unified=self.hardware["layout"] == "unified", memory_bytes=self.hardware["device_bytes"])
        kind = dict(os="linux", arch="arm64", memory_layout=self.hardware["layout"])
        inventory = dict(kind=kind, ram_bytes=64 << 30, fingerprint="host", devices=[device])
        self.client.status.return_value = dict(machines=[dict(id="worker", fresh=True, inventory=inventory)])
        ref = dict(id=self.job_id, attempt=1)
        inputs = {name: dict(sha256=sha, size_bytes=100) for name, sha in self.files.items()}
        launch = dict(ref=ref, project="fixture", devices=["cuda:0"], cores=1, inputs=inputs)
        launch["class"] = "eval"
        custody = dict(ref=ref, session="session", started_at="2026-12-13T09:00:00Z",
                       custody={"leader": 1, "ref": ref}, launch=launch)
        (self.root / f"{self.job_id}-1.json").write_text(json.dumps(custody))
        self.accept()
        self.client.get.return_value.update(state="running", release_confirmed=False)
        self.store.observe(self.job_id, self.root, {("host", ("card",)): self.hardware})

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
        return self.store.record(self.manifest, self.hardware, self.job_id, self.accept())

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
        with self.assertRaisesRegex(ValueError, "report"):
            self.record()

    def test_verified_receipts_and_measurement_only_import(self):
        data = self.accept()
        with self.assertRaisesRegex(ValueError, "accepted"):
            self.store.record(self.manifest, self.hardware, "eval", data + b" ")
        for invalid in (dict(state="failed"), dict(release_confirmed=False), dict(id="other")):
            with patch.dict(self.client.get.return_value, invalid), self.assertRaisesRegex(ValueError, "accepted"):
                self.store.record(self.manifest, self.hardware, "eval", data)
        with self.assertRaisesRegex(ValueError, "historical"):
            self.store.record(self.manifest, self.hardware, "eval", data, measurement=self.report)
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
        self.store.approve("scope", recipe, self.store.generation)

    def test_attempt_and_staged_artifacts_must_match(self):
        data = self.accept()
        for change in (dict(attempt=2), dict(machine="other"), dict(session="other"),
                       dict(allocated_devices=["fake:0"]), dict(memory_attempts=[])):
            with patch.dict(self.client.get.return_value, change), self.assertRaises(ValueError):
                self.store.record(self.manifest, self.hardware, self.job_id, data)
        self.job_id = "unstaged"
        with self.assertRaisesRegex(ValueError, "independent launch"):
            self.record()
        with patch.dict(self.files, clear=True), self.assertRaisesRegex(ValueError, "staged artifacts"):
            self.observe()
        for i, name in enumerate(self.files):
            self.job_id = f"swapped-{i}"
            with patch.dict(self.files, {name: "f" * 64}):
                self.observe()
            with self.assertRaisesRegex(ValueError, "staged artifact"):
                self.record()
        self.assertEqual(self.store.generation, 0)

    def test_discrete_peaks_cover_both_pools(self):
        self.job_id = "discrete"
        self.hardware.update(layout="discrete", device_bytes=32 << 30)
        self.bind_report()
        self.observe()
        for row in self.report["cells"].values():
            for sample in row:
                del sample["combined_bytes"]
                sample.update(host_bytes=2 << 30, device_bytes=23 << 30)
        self.report["limits"] = dict(cores=1, cards=1, host_bytes=3 << 30, device_bytes=24 << 30)
        data = self.accept()
        peak = self.client.get.return_value["memory_attempts"][0]["memory_peak"]
        peak["pools_gb"] = {"ram": 3}
        for device in (0, 25):
            peak["pools_gb"]["cuda:0"] = device
            with self.assertRaisesRegex(ValueError, "queue peak for cuda:0"):
                self.store.record(self.manifest, self.hardware, self.job_id, data)
        peak["pools_gb"]["cuda:0"] = 24
        recipe = self.store.record(self.manifest, self.hardware, self.job_id, data)
        self.assertEqual(self.store.read(recipe)["receipt"]["peak_bytes"], {"ram": 3 << 30, "cuda:0": 24 << 30})

    def test_observation_requires_matching_inventory_and_current_custody(self):
        self.job_id = "changed"
        with patch.dict(self.hardware, backend="fake"), self.assertRaisesRegex(ValueError, "inventory"):
            self.observe()
        running = self.client.get.return_value
        classes = {("host", ("card",)): self.hardware}
        with patch.dict(running, session="other"), self.assertRaisesRegex(ValueError, "custody"):
            self.store.observe(self.job_id, self.root, classes)
        self.client.get.side_effect = [running, dict(running, attempt=2)]
        with self.assertRaisesRegex(ValueError, "attempt changed"):
            self.store.observe(self.job_id, self.root, classes)
        self.client.get.side_effect = None
        with self.assertRaisesRegex(ValueError, "independent launch"):
            self.record()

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

    def test_permanent_binding_and_trial_identity(self):
        from mycelium.qualification import digest
        recipe = self.record()
        generation = self.store.generation
        self.assertEqual(self.record(), recipe)
        self.assertEqual(self.store.generation, generation)
        self.report["limits"]["combined_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.record()
        self.store.revoke(recipe)
        self.store = self.reopen()
        self.manifest["target"]["template"] = digest("new template")
        self.candidate["target"] = digest(self.manifest["target"])
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "already bound"):
            self.record()

    def test_scope_and_concurrent_revocation(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        original = self.record()
        self.store.approve("one", original, self.store.generation)
        self.hardware["driver"] = "2"
        with self.assertRaisesRegex(ValueError, "report"):
            self.record()
        self.bind_report()
        with self.assertRaisesRegex(ValueError, "execution differs"):
            self.record()
        self.job_id = "driver-update"
        self.observe()
        second = self.record()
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
            self.record()
        store = self.reopen()
        self.assertEqual(store.active("one", "Chat"), (0, {}))
        orphan, = self.root.glob("*.record")
        with self.assertRaisesRegex(ValueError, "uncommitted"):
            store.approve("one", orphan.stem, 0)
        recipe = self.record()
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

        recipe = self.record()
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
    def one_worker(self):
        kind = dict(os="darwin", arch="arm64", memory_layout="unified")
        device = dict(id="metal:0", platform="metal")
        ram = dict(pool="ram", free_bytes=8 << 30, reserve_bytes=1 << 30)
        machine = dict(inventory=dict(kind=kind, devices=[device]), sample=dict(pools=[ram]),
                       fresh=True, lending=True)
        client = Mock(url="test")
        client.status.return_value = {"machines": [machine]}
        attempt = dict(attempt=1, memory_envelope={"pools": {"ram": {}}}, memory_peak={"pools_gb": {"ram": 4}})
        client.get.side_effect = lambda job: dict(id=job, state="running", attempt=1, memory_attempts=[attempt])
        return client

    async def test_mixed_capacity_rolls_back_only_growth(self):
        from mycelium.client import APIError, ReplicaCapacityError
        from mycelium.deployments import Deployment, Refusal
        from mycelium.serving import Gateway, PoolState

        client = self.one_worker()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        job = {"project": "fixture", "model_snapshots": {"chat": {"repo": "a/b", "revision": "c"}},
               "targets": [dict(platform="metal", os="darwin", arch="arm64")],
               "needs": dict(memory_gb=2, host_memory_gb=1)}

        def pool(slots):
            state = PoolState(Path(tmp.name, str(slots)), client, "fixture")
            return Gateway(client, job, "demo", "caller", state, slots)

        wide, narrow = pool(10), pool(1)
        group = Deployment(272000, [wide, narrow])
        wide.sets["existing"] = wide.state.keys["existing"] = ["old"]
        wide.published.add("old")
        wide.connected["old"] = Mock(available=True, pending={}, attempt=1)

        def refused(available):
            return ReplicaCapacityError(APIError(409, '{"code":"replica_capacity"}'), available, "no room")

        async def ready():
            wide.connected["new"] = Mock(available=True, pending={}, ws=AsyncMock(), attempt=1)
            self.assertEqual(group.status()["slots"], 10)

        wide.ready = ready
        client.submit.side_effect = [{"fan_out": {"children": ["new"]}}, refused(0), refused(0)]
        with self.assertRaises(Refusal) as raised:
            await group.resize("slots", 21)
        self.assertEqual(raised.exception.details["available"], 20)
        self.assertEqual(wide.published, {"old"})
        self.assertEqual(wide.state.keys, {"existing": ["old"]})
        self.assertEqual(wide.state.high_water, {"ram": 4096})
        self.assertEqual(client.submit.call_args_list[0].args[0]["needs"]["host_memory_gb"], 2)
        client.cancel_submission.assert_called_once()
        self.assertNotEqual(client.cancel_submission.call_args.args[1], "existing")

        narrow.connected["other"] = Mock(available=True, pending={})
        narrow.published.add("other")
        for i in range(64):
            group.targets()[0].pending[i] = True
        self.assertEqual([len(r.pending) for r in group.targets()], [59, 5])

    async def test_one_worker_stops_before_unmeasured_growth(self):
        from mycelium.deployments import measure
        from mycelium.gguf import Refusal, TARGETS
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
                with self.assertRaises(Refusal) as caught:
                    await measure(client, args, state, TARGETS, 3, deadline)
            self.assertEqual(caught.exception.details["code"], "replica_capacity")
            client.submit.assert_called_once()
            saved = PoolState(state.path, client, "test")
            self.assertEqual(saved.deployment["peaks"], [{"ram": 5120}])
            self.assertEqual(saved.deployment["batch"], [1, 2048, 3072])

    async def test_deploy_resize_remove_and_recover(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.client import APIError, ReplicaCapacityError
        from mycelium.deployments import restore_deployments
        from mycelium.gguf import Model
        from mycelium.serving import Gateway, restore

        client = self.one_worker()
        client.upload_file.return_value = {"sha256": "0" * 64, "size_bytes": 10}
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        snapshot = {"repo": "ggml-org/Test", "revision": "a" * 40, "files": ["test-Q4_K.gguf"]}
        spec = {"project": "fixture", "model_snapshots": {"chat": snapshot}, "targets": [{"platform": "metal"}],
                "environment": {"lock_file": "requirements.txt", "python": "3.12"},
                "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]}}
        args = SimpleNamespace(job=root / "job.json", state_file=root / "pool.json", slots=10,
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
        primary.connected["original"] = Mock(available=True, ws=AsyncMock())
        request = dict(model="demo", repo="https://huggingface.co/ggml-org/Test",
                       revision="a" * 40, context=272000, replicas=1)
        headers = {"Authorization": "Bearer caller"}

        async def ready(pool):
            for children in pool.sets.values():
                for child in children:
                    pool.connected[child] = Mock(available=True, ws=AsyncMock(), attempt=1)

        def download(child, name, path):
            path.write_text("[[1, 2048, 1024]]")
            return path

        def refused(reason):
            return ReplicaCapacityError(APIError(409, '{"code":"replica_capacity"}'), 0, reason)

        client.download_result.side_effect = download
        client.wait.side_effect = lambda job, timeout: dict(client.get(job), state="succeeded")
        client.submit.side_effect = [
            {"fan_out": {"children": ["fit"]}}, {"fan_out": {"children": ["calibrate"]}},
            refused("worker occupied"), refused("awaiting a memory reading after release"),
            {"fan_out": {"children": ["one"]}}, {"fan_out": {"children": ["two"]}},
        ]
        async with TestClient(TestServer(server.app())) as http:
            with (patch.object(Model, "resolve", return_value=snapshot) as resolve,
                  patch.object(Gateway, "ready", ready)):
                path = "/v1/deployments"
                response = await http.put(path, json=request)
                self.assertEqual(response.status, 401)
                resolve.assert_not_called()
                response = await http.put(path, json=request, headers=headers)
                self.assertEqual((await response.json())["slots"], 10)
                client.submit.assert_not_called()
                request["model"] = "new"
                response = await http.put(path, json=request, headers=headers)
                self.assertEqual(response.status, 409)
                response = await http.put(path, json=request, headers=headers)
                self.assertEqual((await response.json())["replicas"], 1)
                client.download_result.assert_called_once()
                self.assertEqual(client.wait.call_count, 2)
                self.assertEqual(client.submit.call_args_list[3], client.submit.call_args_list[4])
                self.assertEqual(server.aliases["new"].pools[0].state.deployment["peaks"], [{"ram": 4096}])
                job = client.submit.call_args.args[0]
                self.assertEqual(job["model_snapshots"]["chat"], snapshot)
                self.assertEqual(job["class"], "interactive")
                self.assertTrue(job["preemptible"])
                self.assertEqual(job["run"]["sidecars"][0]["command"][:3], ["python3", "llama.py", "serve"])
                self.assertEqual((await http.post("/v1/chat/completions", json=request)).status, 401)
                resize = "/v1/replicas"
                response = await http.put(resize, json={"model": "new", "replicas": 64}, headers=headers)
                self.assertEqual(response.status, 409)
                self.assertEqual((await response.json())["error"]["available"], 2)
                self.assertEqual(client.submit.call_count, 5)
                response = await http.put(resize, json={"model": "new", "replicas": 2}, headers=headers)
                self.assertEqual((await response.json())["slots"], 2)
                restored = await restore_deployments(client, args, "caller")
                self.assertEqual(restored.aliases["new"].pools[0].published, {"one", "two"})
                # Even a completely occupied fleet can accept waiting copies.
                client.status.return_value["machines"][0]["sample"]["pools"][0]["free_bytes"] = 0
                client.submit.side_effect = [{"fan_out": {"children": ["three", "four"]}}]
                for _ in range(2):
                    response = await http.put(resize, json={"model": "new", "replicas": 4, "queue": True},
                                              headers=headers)
                    self.assertEqual(response.status, 202)
                    status = await response.json()
                    self.assertEqual((status["replicas"], status["requested_replicas"]), (2, 4))
                self.assertEqual(client.submit.call_args.kwargs, {"replicas": 2, "queue_replicas": True})
                response = await http.put(resize, json={"model": "new", "replicas": 0}, headers=headers)
                self.assertEqual((await response.json())["slots"], 0)
                self.assertNotIn("new", server.aliases)
                self.assertEqual(client.cancel_submission.call_count, 5)
                response = await http.post("/v1/chat/completions", json=request, headers=headers)
                self.assertEqual(response.status, 404)

                # A rolled-back first copy measured more than the calibration.
                # Both a smaller retry and the original request need that peak.
                ram = client.status.return_value["machines"][0]["sample"]["pools"][0]
                ram["free_bytes"] = 9 << 30
                client.submit.side_effect = [{"fan_out": {"children": [name]}}
                                             for name in ("fit", "calibrate", "staged", "undersized")]
                client.submit.reset_mock()
                original_get = client.get.side_effect

                def reading(child):
                    result = original_get(child)
                    if child == "staged":
                        result["memory_attempts"][0]["memory_peak"]["pools_gb"]["ram"] = 5
                        ram["free_bytes"] = 5 << 30
                    return result

                client.get.side_effect = reading
                for replicas in (2, 1, 2):
                    response = await http.put(path, json=dict(request, replicas=replicas), headers=headers)
                    self.assertEqual(response.status, 409)
                    self.assertEqual(client.submit.call_count, 3)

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
            {"fan_out": {"children": ["larger-1", "larger-2"]}},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            args = SimpleNamespace(job=root / "job.json", state_file=root / "pool.json", slots=1,
                                   model="demo", cert=root / "public.crt", startup_timeout=1,
                                   origin="https://localhost")
            spec = {"project": "fixture", "needs": {"memory_gb": 4},
                    "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]}}
            args.job.write_text(json.dumps(spec))
            args.cert.write_text("test")
            pool = await restore(client, args, "caller")
            headers = {"Authorization": "Bearer caller"}
            async with TestClient(TestServer(pool.app())) as http:
                for _ in range(2):
                    response = await http.put("/v1/replicas", headers=headers,
                                              json={"model": "demo", "replicas": 2, "queue": True})
                    self.assertEqual(response.status, 202)
                    self.assertEqual((await response.json())["replicas"], 0)
            client.submit.assert_called_once()
            client.cancel_submission.assert_not_called()
            old = next(iter(pool.sets))
            args.slots = 4
            spec["needs"]["memory_gb"] = 12
            args.job.write_text(json.dumps(spec))

            def live():
                return Mock(available=True, ws=AsyncMock(), pending={},
                            answer=AsyncMock(return_value=web.json_response({"reply": "old"})))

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
                self.assertEqual(saved.keys, {old: None, new["submission_key"]: ["larger-1", "larger-2"]})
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
                replacement.connected["larger-1"] = live()
                replacement.changed.set()
                response = await http.post("/v1/chat/completions", headers=headers, json={"model": "demo"})
                self.assertEqual(response.status, 200)
                self.assertEqual(replacement.published, {"first", "second"})
                self.assertEqual(client.cancel_submission.call_count, 1)
                replacement.connected["larger-2"] = live()
                replacement.changed.set()
                await asyncio.wait_for(replacement.replacement_task, 2)
                self.assertEqual(replacement.published, {"larger-1", "larger-2"})
                self.assertEqual(replacement.slots, 4)
                self.assertIn(old, replacement.releasing)
            client.cancel_submission.side_effect = None
            restored = await restore(client, args, "caller")
            self.assertEqual(restored.published, {"larger-1", "larger-2"})
            self.assertEqual(client.submit.call_count, 4)
            client.cancel_submission.assert_called_with("fixture", old)
            await restored.release()
            self.assertFalse(PoolState(args.state_file, client, "fixture").keys)

    async def test_shrink_keeps_serving_on_child_cancellation_timeout(self):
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
                pool.connected[child] = Mock(available=True, ws=AsyncMock(), pending={},
                                             answer=AsyncMock(return_value=web.json_response({"id": child})))
            headers = {"Authorization": "Bearer caller"}
            client.cancel.side_effect = [TimeoutError(), {"will_not_run": True}]
            async with TestClient(TestServer(pool.app())) as http:
                shrink = {"model": "demo", "queue": True, "replicas": 1}
                response = await http.put("/v1/replicas", headers=headers, json=shrink)
                self.assertEqual(response.status, 503)
                self.assertEqual(len(pool.live()), 2)
                self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["first", "second"]})
                response = await http.post("/v1/chat/completions", headers=headers, json={"model": "demo"})
                self.assertEqual(response.status, 200)
                response = await http.put("/v1/replicas", headers=headers, json=shrink)
                self.assertEqual(response.status, 200)
                self.assertEqual(pool.published, {"second"})
                self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["second"]})
                client.submit.assert_not_called()
                client.cancel_submission.assert_not_called()

    async def test_resize_replaces_only_terminal_children(self):
        from mycelium.serving import Gateway, PoolState

        client = Mock(url="test")
        client.get.side_effect = lambda job: {"id": job, "state": "failed" if job == "gone" else "queued"}
        with tempfile.TemporaryDirectory() as tmp:
            state = PoolState(Path(tmp, "pool.json"), client, "fixture")
            state.keys = {"old": ["gone", "reloading"]}
            gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            self.assertEqual((await gateway.grow(2)).status, 409)
            client.submit.assert_not_called()
            self.assertEqual(PoolState(state.path, client, "fixture").keys, {"old": ["reloading"]})
            gateway.connected["reloading"] = Mock(available=True)

            def submit(spec, *, replicas):
                self.assertEqual(replicas, 1)
                return {"fan_out": {"children": ["new"]}}

            client.submit.side_effect = submit
            async def ready():
                gateway.connected["new"] = Mock(available=True)

            gateway.ready = ready
            self.assertIsNone(await gateway.grow(2))
            self.assertEqual(gateway.published, {"reloading", "new"})
            self.assertEqual(gateway.requested, 2)

    async def test_unready_set_is_released_even_if_the_queue_restarts(self):
        from aiohttp import web
        from mycelium.serving import Gateway, PoolState

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name, "pool.json")
        client = Mock(url="test")
        client.submit.return_value = {"fan_out": {"children": ["one", "two"]}}
        client.cancel_submission.side_effect = [TimeoutError(), TimeoutError(), {}]
        state = PoolState(path, client, "fixture")
        gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1, startup=0)
        with self.assertRaises(web.HTTPServiceUnavailable):
            await gateway.grow(2)
        self.assertFalse(gateway.published)
        self.assertEqual((await gateway.grow(2)).status, 503)
        client.submit.assert_called_once()
        restarted = PoolState(path, client, "fixture")
        with self.assertRaises(TimeoutError):
            restarted.recover(client)
        restarted = PoolState(path, client, "fixture")
        restarted.recover(client)
        self.assertFalse(PoolState(path, client, "fixture").keys)
        key = client.submit.call_args.args[0]["submission_key"]
        self.assertEqual([call.args for call in client.cancel_submission.call_args_list],
                         [("fixture", key)] * 3)

    async def test_restart_fences_submit_with_no_reply(self):
        from mycelium.serving import Gateway, PoolState

        client = Mock(url="test")
        client.submit.side_effect = SystemExit("lost process")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "pool.json")
            state = PoolState(path, client, "fixture")
            gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            with self.assertRaises(SystemExit):
                await gateway.grow(1)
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
            fixtures = Path(__file__).parent / "fixtures"
            with self.assertRaises(ValueError):
                prepare(client, path, "https://localhost", fixtures / "transfer-key.pem", "worker")
            client.upload_file.assert_not_called()
            job = prepare(client, path, "https://localhost", fixtures / "transfer-cert.pem", "worker")
            self.assertEqual(base64.b64decode(job["environment"]["files"][lock.name]), lock.read_bytes())
            self.assertEqual(set(job["files"]), {"relay.py", "relay.crt", "relay.key"})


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
                               model="demo", slots=20, startup_timeout=30, origin=origin, cert=cert)
        args.job.write_text(json.dumps(spec))
        started = asyncio.Event()

        async def mark_started(request):
            started.set()
            return web.Response()

        async def launch(crash=False):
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

        def scale(**count):
            return send("PUT", "/v1/replicas", {"model": "demo", **count})

        def chat(text, stream=False):
            return send("POST", "/v1/chat/completions", {
                "model": "demo", "stream": stream, "messages": [{"role": "user", "content": text}],
            })

        self.client, self.args, self.spec = client, args, spec
        self.launch, self.send, self.scale, self.chat = launch, send, scale, chat
        self.session, self.trust, self.started = session, trust, started

    async def test_reclaim(self):
        from aiohttp import ClientPayloadError

        client, needs, origin = self.client, self.spec["needs"], self.args.origin
        launch, send, scale, chat = self.launch, self.send, self.scale, self.chat
        session, trust, started = self.session, self.trust, self.started
        gateway, runner = await launch(crash=True)
        self.assertEqual((await send("GET", "/v1/models", token=gateway.state.relay_key))[0], 401)
        self.assertEqual((await send("GET", "/replica/test/1"))[0], 401)
        self.assertEqual((await send("GET", "/v1/models"))[1]["data"][0]["id"], "demo")
        self.assertEqual((await scale(replicas=True))[0], 400)
        status, refused = await scale(replicas=3)
        self.assertEqual(status, 409)
        self.assertEqual(refused["error"]["available"], 2)
        self.assertEqual(gateway.requested, 0)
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
        status, reply = await chat("after failure")
        self.assertEqual(status, 200)
        self.assertNotEqual(reply["id"], failed)
        self.assertEqual(reply["choices"][0]["message"]["content"], "after failure")
        self.assertEqual(gateway.requested, 1)

        self.assertEqual(await scale(agents=40), (200, {"model": "demo", "replicas": 2, "slots": 40}))
        self.assertEqual((await scale(replicas=2))[0], 200)
        self.assertEqual((await scale(replicas=3))[1]["error"]["available"], 2)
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
        self.assertEqual((await scale(replicas=2))[0], 200)
        self.assertEqual((await chat("restored"))[0], 200)

        selected = next(iter(gateway.live()))
        machine = (await asyncio.to_thread(client.get, selected))["machine"]
        pending = asyncio.create_task(chat(selected))
        self.addCleanup(pending.cancel)
        await asyncio.wait_for(started.wait(), timeout=10)
        production = await asyncio.to_thread(client.submit, {
            "project": "fixture", "name": "reclaim", "class": "production", "needs": needs,
            "advanced": {"pin": {"host": machine, "reason": "architecture: exercise one fake accelerator"}},
            "run": {"command": ["true"]},
        })
        status, retried = await asyncio.wait_for(pending, timeout=30)
        self.assertEqual(status, 200)
        self.assertNotEqual(retried["id"], selected)
        self.assertEqual(retried["choices"][0]["message"]["content"], selected)
        done = await asyncio.to_thread(client.wait, production["id"], timeout=40)
        self.assertEqual(done["state"], "succeeded")
        await asyncio.wait_for(gateway.ready(), timeout=30)
        self.assertEqual(gateway.live()[selected].attempt, 2)
        self.assertEqual(sorted(r.attempt for r in gateway.live().values()), [1, 2])
        self.assertEqual((await scale(replicas=0))[0], 200)
        self.assertEqual(gateway.live(), {})

    async def test_resize(self):
        # Keep both engines across a clean gateway restart. An older queued
        # exclusive job must never be granted either opening during resize.
        gateway, runner = await self.launch()
        self.assertEqual((await self.scale(replicas=2, queue=True))[0], 202)
        await asyncio.wait_for(gateway.ready(), timeout=30)
        original = set(gateway.live())
        self.assertEqual((await self.scale(replicas=2, queue=True))[0], 200)
        batch = await asyncio.to_thread(self.client.submit, {
            "project": "fixture", "name": "batch", "class": "experiment", "needs": self.spec["needs"],
            "advanced": {"exclusive": "device"}, "run": {"command": ["true"]},
        })
        await runner.cleanup()
        self.spec["needs"]["memory_gb"] = 5
        self.args.slots = 16
        self.args.startup_timeout = 1
        self.args.job.write_text(json.dumps(self.spec))
        gateway, runner = await self.launch()
        await asyncio.wait_for(gateway.ready(), timeout=30)
        self.assertEqual(gateway.replacement, "failed")
        self.assertEqual(set(gateway.live()), original)
        self.assertEqual((await self.chat("old engines"))[0], 200)
        await runner.cleanup()

        # This size fits beside each existing engine. Both new relays
        # must be ready before either original can be released.
        self.spec["needs"]["memory_gb"] = 1.5
        self.args.startup_timeout = 30
        self.args.job.write_text(json.dumps(self.spec))
        gateway, runner = await self.launch()
        await asyncio.wait_for(gateway.ready(), timeout=45)
        self.assertEqual(len(gateway.live()), 2)
        self.assertTrue(original.isdisjoint(gateway.live()))
        self.assertEqual((await self.chat("resized"))[0], 200)
        waiting = await asyncio.to_thread(self.client.get, batch["id"])
        self.assertEqual(waiting["state"], "queued")
        self.assertFalse(waiting.get("attempt"))
        self.assertEqual((await self.scale(replicas=1, queue=True))[0], 200)
        self.assertEqual(len(gateway.live()), 1)
        self.assertEqual((await self.chat("shrunk"))[0], 200)
        self.assertEqual((await self.scale(replicas=0))[0], 200)
        self.assertEqual(gateway.live(), {})
        self.assertEqual((await asyncio.to_thread(self.client.wait, batch["id"], timeout=30))["state"], "succeeded")


if __name__ == "__main__":
    engine(sys.argv[1])
