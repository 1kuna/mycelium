"""Exercise approved serving over HTTP and the actual reverse relay."""
import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

if not importlib.util.find_spec("aiohttp"):
    raise unittest.SkipTest("install the serving extra")

from aiohttp import ClientPayloadError, WSServerHandshakeError, web
from aiohttp.test_utils import TestClient, TestServer

import test_qualification_serving
from mycelium.client import APIError, ModelNotLoadedError, _normalize
from mycelium.gguf import pool_room
from mycelium.performance import prompt_bytes
from mycelium.qualification import _serving_cost, digest, sidecar_command
from mycelium.qualified_gateway import QualifiedGateway
from mycelium.relay import MODEL_MISMATCH_CLOSE, QUALIFIED_TURN_PROTOCOL, relay, timeout
from mycelium.serving import WORKFLOW_HEADER


AUTH = {"Authorization": "Bearer caller"}
BODY = {"model": "Chat", "context": 262144, "messages": [{"role": "user", "content": "first"}]}


class QualifiedGatewayTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        fixture = self.fixture = test_qualification_serving.ApprovedServingTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        root = fixture.fixture.root
        config, probe, artifacts = [root / name for name in ("gateway.json", "probe.json", "artifacts.json")]
        self.args = SimpleNamespace(qualified_config=config, state_file=root / "gateway.state",
                                    cert=Path(__file__).parent / "fixtures/transfer-cert.pem",
                                    origin="https://gateway.example", startup_timeout=10, idle_seconds=7200)
        self.config = dict(project="consumer", scope="team", store=".", probes=[probe.name], artifacts=artifacts.name)
        config.write_text(json.dumps(self.config))
        probe.write_text(json.dumps(dict(inventory="host", devices=["card"], hardware=fixture.fixture.hardware)))
        self.artifacts = artifacts
        self.write_artifacts()

        self.client = fixture.client
        self.machines = fixture.machines
        self.jobs = {}
        self.parents = {}
        self.submissions = []
        self.client.upload_file.side_effect = self.upload
        self.client.preview_replicas.side_effect = self.preview
        self.client.submit.side_effect = self.submit
        self.client.get.side_effect = self.public_job
        self.client.cancel.side_effect = self.cancel
        self.client.withdraw_replica.side_effect = self.withdraw
        self.client.cancel_submission.side_effect = self.cancel_submission

    def public_job(self, job):
        if job in self.parents:
            return deepcopy(self.parents[job])
        current = deepcopy(self.jobs[job])
        current["spec"].pop("submission_key", None)
        table = current["spec"].pop("placement_cost", {})
        if table.get("version") == 2:
            current["replica_host_limit"] = len(table["rows"])
        return current

    def write_artifacts(self):
        blobs = {}
        manifest = self.fixture.fixture.manifest
        sources = [manifest["target"]["reference"], *manifest["draft_sources"]]
        for value in ("archive", "lock", *(part["name"] for src in sources for part in src["files"])):
            path = self.artifacts.parent / (digest(value) + ".blob")
            path.write_text(json.dumps(value))
            blobs[digest(value)] = path.name
        self.artifacts.write_text(json.dumps(blobs))

    def upload(self, path, *, project, class_, expected_sha256=None):
        self.assertEqual((project, class_), ("consumer", "interactive"))
        data = path.read_bytes()
        if expected_sha256 is not None:
            self.assertEqual(sha256(data).hexdigest(), expected_sha256)
        return dict(sha256=sha256(data).hexdigest(), size_bytes=len(data))

    def preview(self, jobs):
        sets = []
        for job in jobs:
            machine, = job["allowed_machines"]
            worker = next(m for m in self.machines if m["id"] == machine)
            sample = worker["sample"]
            needs = job["needs"]
            ready = (not worker.get("running") and sample["free_cpus"] >= needs["cpu_cores"]
                     and pool_room(sample)["ram"] >= needs["min_host_memory_gb"] * 2**30)
            sets.append([dict(machine=machine, devices=needs["gpu"]["devices"], ready=ready,
                              reason=dict(code="starting" if ready else "waiting_for_room"),
                              wait_us=0 if ready else None, setup_us=0, service=job["placement_cost"]["rows"][0])])
        return dict(sequence=123, sets=sets)

    def submit(self, job, *, replicas, queue_replicas=False):
        self.assertEqual(replicas, 1)
        job = _normalize(job)
        self.submissions.append(job)
        child = "child-" + str(len(self.submissions))
        machine, = job["allowed_machines"]
        device, = job["needs"]["gpu"]["devices"]
        self.jobs[child] = dict(id=child, state="queued", attempt=0, machine=machine, allocated_devices=[device],
                                spec=job, device_exclusive=True, session="worker-session")
        if not queue_replicas:
            self.run_job(child)
        parent = "parent-" + str(len(self.submissions))
        self.parents[parent] = dict(id=parent, fan_out=dict(children=[child], replicas=True),
                                    spec={k: job[k] for k in ("submission_key", "project", "class", "name")})
        return self.public_job(parent)

    def run_job(self, child):
        job = self.jobs[child]
        job.update(state="running", attempt=job["attempt"] + 1)
        self.assertEqual(job["spec"]["run"]["env"]["MYCE_ATTEMPT_PROOF"], "required")
        worker = next(m for m in self.machines if m["id"] == job["machine"])
        proof = self.proof(child)
        worker.setdefault("running", []).append(dict(Ref=dict(id=child, attempt=job["attempt"]),
                                                      launch_proof_sha256=sha256(proof.encode()).hexdigest(),
                                                      Devices=job["allocated_devices"], Whole=True))

    def cancel(self, child):
        self.jobs[child]["state"] = "cancelled"
        for worker in self.machines:
            worker["running"] = [row for row in worker.get("running", []) if row["Ref"]["id"] != child]
        return dict(job_id=child, will_not_run=True, release="confirmed")

    def withdraw(self, child):
        job = self.jobs[child]
        if job["state"] != "queued" or job["attempt"]:
            raise APIError(409, '{"code":"replica_not_queued"}')
        self.cancel(child)
        return dict(job_id=child, state="cancelled", will_not_run=True, release="not_applicable")

    def cancel_submission(self, project, key):
        self.assertEqual(project, "consumer")
        for job in self.parents.values():
            if job["spec"]["submission_key"] == key:
                child, = job["fan_out"]["children"]
                self.cancel(child)
                return dict(job_id=job["id"], will_not_run=True, release="confirmed")
        return dict(job_id=None, will_not_run=True, release="not_applicable")

    @asynccontextmanager
    async def server(self):
        gateway = QualifiedGateway(self.client, self.args, "caller")
        async with TestClient(TestServer(gateway.app(), handler_cancellation=True)) as http:
            yield gateway, http

    def test_both_launchers_lock_the_same_origin_and_recover_the_old_path(self):
        from mycelium import serving

        root = self.args.state_file.parent.resolve()
        job = root / "legacy.json"
        url = serving.urlsplit("https://gateway.example")
        alternate = serving.urlsplit("https://GATEWAY.example:443")
        private = root / ".local/state/mycelium/serving"
        original = private / (sha256(bytes(job.resolve())).hexdigest() + ".json")
        with patch.object(Path, "home", return_value=root):
            with self.assertRaisesRegex(ValueError, "--state-file"):
                with serving.gateway_state(url, None, None):
                    self.fail("no record of previous launcher")
            with serving.gateway_state(url, job, None) as state:
                self.assertEqual(state, original)
                serving.PoolState(state, self.client, "consumer").save(keys={"pending": None})
                with self.assertRaisesRegex(ValueError, "another gateway"):
                    with serving.gateway_state(alternate, None, root / "different"):
                        self.fail("second writer")
            with serving.gateway_state(alternate, None, None) as state:
                self.assertEqual(state, original)
                with self.assertRaisesRegex(ValueError, "drain.*legacy"):
                    serving.check_cutover(state, self.client, "consumer", qualified=True)
            with self.assertRaisesRegex(ValueError, "same --state-file"):
                with serving.gateway_state(url, job, root / "different"):
                    self.fail("orphaned the previous gateway")
            other = serving.urlsplit("https://gateway.example:444")
            with serving.gateway_state(other, None, root / "custom"):
                with self.assertRaisesRegex(ValueError, "another gateway"):
                    with serving.gateway_state(serving.urlsplit("https://gateway.example:445"), None, root / "custom"):
                        self.fail("same file")
            with serving.gateway_state(other, job, None) as state:
                self.assertEqual(state, root / "custom")

    def test_switch_requires_quiescent_journals_in_both_directions(self):
        from mycelium import serving

        base = self.args.state_file
        models = Path(str(base) + ".models")
        models.mkdir()
        idle = serving.PoolState(base, self.client, "consumer")
        idle.save(holds={"expired": 1}, workflow_leases={"old": dict(model="Chat", used=False, until=1)})
        Path(str(base) + ".extra-notes").write_text("unrelated")
        gateway = QualifiedGateway(self.client, self.args, "caller")
        for path, live in (
            (base, dict(keys={"known": ["child"]})),
            (Path(str(base) + ".extra"), dict(keys={"unknown": None})),
            (Path(str(base) + ".extra11"), dict(retiring={"pending"})),
            (models / "alias.json", dict(holds={"operator": 10**10})),
            (models / "leased.json", dict(workflow_leases={"w": dict(model="Chat", used=True, until=10**10)})),
        ):
            with self.subTest(path=path.name):
                serving.PoolState(path, self.client, "consumer").save(**live)
                before = path.read_bytes()
                with self.assertRaisesRegex(ValueError, "drain.*legacy"):
                    QualifiedGateway(self.client, self.args, "caller")
                self.assertEqual(path.read_bytes(), before)
                path.unlink()
        card = serving.PoolState(gateway.directory / "card-1.json", self.client, "consumer")
        card.save(deployment=dict(handoff=dict(until=10**10)))
        with self.assertRaisesRegex(ValueError, "drain.*qualified"):
            serving.check_cutover(base, self.client, "consumer", qualified=False)
        card.save(deployment=None, keys={"uncertain": None})
        with self.assertRaisesRegex(ValueError, "drain.*qualified"):
            serving.check_cutover(base, self.client, "consumer", qualified=False)
        card.save(keys={})
        serving.check_cutover(base, self.client, "consumer", qualified=False)
        self.client.cancel.assert_not_called()
        self.client.cancel_submission.assert_not_called()

    async def test_restart_checks_identity_before_recovering_releases(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            path = gateway.pools()[0].state.path
        original = json.loads(path.read_bytes())
        original["retiring"] = ["child-1"]
        parent = self.parents["parent-1"]
        for failure in ("scope", "key", "child", "path", "artifact", "retiring", "queue", "project", "relay", "missing"):
            with self.subTest(failure=failure):
                record = deepcopy(original)
                key, = record["keys"]
                dest = path
                self.parents["parent-1"] = deepcopy(parent)
                if failure == "scope":
                    record["deployment"]["route"]["request"]["scope"] = "other"
                elif failure == "key":
                    record["keys"] = {"foreign": None}
                    record["retiring"] = []
                elif failure == "child":
                    self.parents["parent-1"]["fan_out"]["children"] = ["other"]
                elif failure == "path":
                    dest = path.with_name("card-wrong.json")
                    path.unlink()
                elif failure == "artifact":
                    record["deployment"]["job"]["files"]["relay.py"]["sha256"] = digest("other")
                elif failure == "retiring":
                    record["retiring"] = ["other"]
                elif failure == "queue":
                    self.parents["parent-1"]["spec"]["submission_key"] = key + "x"
                elif failure == "project":
                    self.parents["parent-1"]["spec"]["project"] = "unrelated"
                elif failure == "relay":
                    record["relay_key"] += "x"
                else:
                    record["deployment"].pop("submission", None)
                dest.write_text(json.dumps(record))
                before = dest.read_bytes()
                gateway = QualifiedGateway(self.client, self.args, "caller")
                with self.assertRaisesRegex(ValueError, "qualified.*journal"):
                    await anext(gateway.maintenance(None))
                self.assertFalse(gateway.cards)
                self.assertEqual(dest.read_bytes(), before)
                self.client.cancel.assert_not_called()
                self.client.cancel_submission.assert_not_called()
                if path != dest:
                    dest.unlink()
        path.write_text(json.dumps(original))
        self.parents["parent-1"] = parent
        async with self.server() as (gateway, _):
            self.assertFalse(gateway.cards)
            self.client.cancel.assert_called_once_with("child-1")

    async def test_restart_fences_submit_without_reply_by_verified_key(self):
        pending = {}

        def lost_reply(job, **kwargs):
            path, = gateway.directory.glob("card-*.json")
            pending.update(path=path, intent=path.read_bytes())
            return self.submit(job, **kwargs)

        self.client.submit.side_effect = lost_reply
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
        pending["path"].write_bytes(pending["intent"])
        async with self.server() as (gateway, _):
            self.assertFalse(gateway.cards)
            self.client.cancel_submission.assert_called_once_with("consumer", self.submissions[0]["submission_key"])
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")

    async def test_rollback_waits_for_actual_child_release_through_restart(self):
        from mycelium.serving import check_cutover

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            pool, = gateway.pools()
            receipt = dict(job_id="child-1", will_not_run=True, release="pending")
            self.jobs["child-1"].update(state="stopping", cancellation=receipt)
            self.client.cancel.side_effect = lambda _: receipt
            await pool.retire("child-1")
        async with self.server() as (gateway, _):
            with self.assertRaisesRegex(ValueError, "drain.*qualified"):
                check_cutover(self.args.state_file, self.client, "consumer", qualified=False)
            receipt.update(release="confirmed")
            self.jobs["child-1"].update(state="cancelled")
            check_cutover(self.args.state_file, self.client, "consumer", qualified=False)
            self.client.cancel.assert_called_once_with("child-1")

    async def test_disconnected_terminal_job_needs_release_evidence(self):
        from mycelium.serving import check_cutover

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            pool, = gateway.pools()
            job = self.jobs["child-1"]
            ack = dict(job_id=job["id"], will_not_run=True, release="pending")
            job.update(state="cancelled", cancellation=ack)
            await pool.remove_finished()
            self.assertFalse(pool.published)
        async with self.server():
            with self.assertRaisesRegex(ValueError, "drain.*qualified"):
                check_cutover(self.args.state_file, self.client, "consumer", qualified=False)
            ack["release"] = "confirmed"
            check_cutover(self.args.state_file, self.client, "consumer", qualified=False)
            self.client.cancel.assert_not_called()

    def test_legacy_key_release_must_settle_before_switch(self):
        from mycelium.serving import PoolState

        state = PoolState(self.args.state_file, self.client, "consumer")
        state.save(keys={"interrupted": None})
        receipt = dict(job_id="parent-1", will_not_run=True, release="pending")
        self.client.cancel_submission.side_effect = lambda *_: receipt
        self.parents["parent-1"] = dict(id="parent-1", cancellation=receipt)
        state.recover(self.client)
        with self.assertRaisesRegex(ValueError, "drain.*legacy"):
            QualifiedGateway(self.client, self.args, "caller")
        # A terminal parent that was already finished at cancellation
        # reports its children, even when it has no cancellation field.
        self.parents["parent-1"] = dict(id="parent-1", state="failed", fan_out=dict(children=["finished"]))
        copy = dict(release_confirmed=False)
        self.jobs["finished"] = dict(id="finished", spec={}, state="failed", release_confirmed=True, copies=[copy])
        with self.assertRaisesRegex(ValueError, "drain.*legacy"):
            QualifiedGateway(self.client, self.args, "caller")
        copy.update(release_confirmed=True)
        QualifiedGateway(self.client, self.args, "caller")
        self.client.cancel_submission.assert_called_once_with("consumer", "interrupted")

    async def test_missing_parent_does_not_mean_child_released(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            path = gateway.pools()[0].state.path
        self.client.get.side_effect = [APIError(404, "{}"), self.public_job("child-1")]
        with self.assertRaisesRegex(ValueError, "no current queue parent"):
            await anext(QualifiedGateway(self.client, self.args, "caller").maintenance(None))
        self.assertTrue(path.exists())
        self.client.get.side_effect = [APIError(404, "{}"), APIError(404, "{}")]
        async with self.server() as (gateway, _):
            self.assertFalse(gateway.cards)
        self.assertFalse(path.exists())
        self.client.cancel.assert_not_called()
        self.client.cancel_submission.assert_not_called()

    async def test_open_workflow_cannot_be_orphaned_by_scope_change(self):
        async with self.server() as (_, http):
            reply = await http.post("/v1/workflows", headers=AUTH, json={"model": "Chat"})
            self.assertEqual(reply.status, 200)
        self.args.qualified_config.write_text(json.dumps(dict(self.config, scope="other")))
        with self.assertRaisesRegex(ValueError, "qualified workflow journal"):
            await anext(QualifiedGateway(self.client, self.args, "caller").maintenance(None))

    async def chat(self, http, *, headers=AUTH, **kwargs):
        return await http.post("/v1/chat/completions", headers=headers, json=dict(BODY, **kwargs))

    async def status(self, http):
        response = await http.get("/v1/deployments?resident_only=1", headers=AUTH)
        self.assertEqual(response.status, 200)
        return (await response.json())["data"]

    def proof(self, child):
        return f"worker-only-{child}-{self.jobs[child]['attempt']}"

    def worker_headers(self, gateway, child):
        pool = next(p for p in gateway.pools() if child in p.published)
        return {"Authorization": "Bearer " + pool.state.relay_key, "X-Mycelium-Attempt-Proof": self.proof(child)}

    async def launch(self, gateway, http, child):
        attempt = self.jobs[child]["attempt"]
        return await http.post(f"/replica/{child}/{attempt}/launch", headers=self.worker_headers(gateway, child))

    @asynccontextmanager
    async def worker(self, gateway, http, child, *, engine=None, render=None, tokenize=None, count=None):
        async def echo(request):
            turn = await request.json()
            return web.json_response({"model": turn["model"], "messages": turn["messages"]})

        async def template(request):
            return web.json_response({"prompt": json.dumps(await request.json())})

        async def tokens(request):
            return web.json_response({"tokens": [10, 20, 30]})

        app = web.Application()
        app.router.add_post("/v1/chat/completions", engine or echo)
        app.router.add_post("/apply-template", render or template)
        app.router.add_post("/tokenize", tokenize or tokens)
        if count:
            app.router.add_post("/v1/chat/completions/input_tokens", count)
        attempt = self.jobs[child]["attempt"]
        headers = self.worker_headers(gateway, child)
        protocols = (QUALIFIED_TURN_PROTOCOL,)
        async with (TestServer(app) as local,
                    http.ws_connect(f"/replica/{child}/{attempt}", headers=headers, protocols=protocols) as ws):
            task = asyncio.create_task(relay(http.session, ws, str(local.make_url("")).rstrip("/"),
                                             {"Authorization": headers["Authorization"]}, asyncio.Event(), qualified=True))
            try:
                yield ws, task
            finally:
                await ws.close()
                await asyncio.wait_for(task, 2)

    @unittest.skipUnless(importlib.util.find_spec("PIL"), "install the vision extra")
    async def test_ocr_requires_a_measured_route_and_native_rendered_count(self):
        fixture = self.fixture.fixture
        fixture.reader()
        fixture.job_id = "reader-eval"
        with patch.object(self.client, "get"), patch.object(self.client, "status"):
            recipe = fixture.grid_recipe("reader")
        fixture.store.approve("team", recipe, fixture.store.generation)
        projector = self.artifacts.parent / "projector"
        projector.write_text(json.dumps("projector"))
        blobs = json.loads(self.artifacts.read_text())
        blobs[digest("projector")] = projector.name
        self.artifacts.write_text(json.dumps(blobs))
        messages = fixture.photo("82360")
        requests, completions = [], []

        async def count(request):
            requests.append(await request.json())
            return web.json_response(dict(object="response.input_tokens", input_tokens=reported))

        async def engine(request):
            completions.append(await request.json())
            return web.json_response(dict(model="Reader"))

        async with self.server() as (gateway, http):
            catalog = await (await http.get("/v1/models", headers=AUTH)).json()
            reader = next(m for m in catalog["data"] if m["id"] == "Reader")
            coverage, = [p for p in reader["coverage"] if "image-png" in p["features"]]
            self.assertEqual(coverage["max_image_pixels"], 64 * 24)
            image = dict(model="Reader", context=1106, messages=messages)
            # A separate qualification runner can have Pillow when the gateway doesn't.
            with patch.dict("sys.modules", PIL=None):
                refused = await self.chat(http, **image)
                self.assertEqual(refused.status, 422)
                self.assertEqual((await refused.json())["error"]["code"], "vision_unavailable")
                catalog = await (await http.get("/v1/models", headers=AUTH)).json()
                text = next(m for m in catalog["data"] if m["id"] == "Reader")
                self.assertEqual(text["coverage"], [p for p in reader["coverage"] if "max_image_pixels" not in p])
                self.assertTrue(text["coverage"])
                status = next(row for row in await self.status(http) if row["model"] == "Reader")
                self.assertEqual(status["coverage"], text["coverage"])
            self.assertEqual((await self.chat(http, messages=messages)).status, 422)
            for refused in (fixture.photo("12345", "jpeg"), fixture.photo("12345", size=(65, 24)),
                            messages * 2, [dict(messages[0], role="assistant")]):
                self.assertEqual((await self.chat(http, **dict(image, messages=refused))).status, 422)
            for url in ("file:///private/image.png", "https://invalid.test/private",
                        "data:image/png;base64,private", "data:image/png;base64,YWJj"):
                with patch.dict(messages[0]["content"][0]["image_url"], url=url):
                    rejected = await self.chat(http, **image)
                    self.assertEqual(rejected.status, 422)
                    self.assertNotIn("private", await rejected.text())
            self.assertFalse(self.submissions)
            self.assertEqual((await self.chat(http, **image)).status, 503)
            self.assertIn("processor/vision.gguf", self.submissions[0]["files"])
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine, count=count):
                for reported in (None, True, 0, "1100", 1106):
                    self.assertEqual((await self.chat(http, **image)).status, 422)
                reported = 1100
                self.assertEqual((await self.chat(http, **image, max_tokens=7)).status, 422)
                self.assertFalse(completions)
                reply = await self.chat(http, **image)
                self.assertEqual(reply.status, 200)
                self.assertEqual(completions, [dict(requests[-1], max_tokens=6)])
                self.assertEqual(requests[-1]["messages"], messages)
            for path in gateway.directory.glob("*.json"):
                self.assertNotIn("data:image/", path.read_text())

    async def test_agent_features_require_one_measured_combination_before_staging_and_reuse(self):
        tool = dict(type="function", function=dict(name="lookup", parameters={"type": "object"}))
        self.machines[0]["sample"]["pools"][0]["free_bytes"] = 2 << 30
        self.machines[1]["lending"] = False
        async with self.server() as (gateway, http):
            catalog = await (await http.get("/v1/models", headers=AUTH)).json()
            model, = catalog["data"]
            self.assertEqual(model["context"], 272000)
            coverage = [set(row["features"]) for row in model["coverage"]]
            status = next(row for row in await self.status(http) if row["model"] == model["id"])
            self.assertEqual(status["coverage"], model["coverage"])
            self.assertIn({"chat", "stream", "tools"}, coverage)
            self.assertIn({"chat", "reasoning-high", "stream"}, coverage)
            self.assertIn({"chat", "sampling", "stream"}, coverage)
            for fields in (dict(n=2), dict(tools=[tool], reasoning_effort="high"),
                           dict(reasoning_effort="unapproved"), dict(temperature=1, top_p=0.9),
                           dict(frequency_penalty=1), dict(logit_bias={"12": -1}),
                           dict(response_format={"type": "json_schema"})):
                response = await self.chat(http, **fields)
                self.assertEqual(response.status, 422, fields)
                self.assertEqual((await response.json())["error"]["code"], "unsupported_feature")
            self.client.upload_file.assert_not_called()
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                plain = await self.chat(http)
                self.assertEqual(plain.headers["X-Mycelium-Recipe"], self.fixture.narrow)
                self.machines[1]["lending"] = True
                self.assertEqual((await self.chat(http, tools=[tool])).status, 503)
                self.assertEqual(self.jobs["child-2"]["machine"], "peer")
                self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                async with self.worker(gateway, http, "child-2"):
                    reply = await self.chat(http, tools=[tool])
                    self.assertEqual(reply.headers["X-Mycelium-Recipe"], self.fixture.peer)
                    self.assertEqual(len(self.submissions), 2)

    async def test_feature_upgrade_cannot_wait_on_another_workflow_sharing_the_only_card(self):
        model = {"model": "Chat"}
        self.machines[1]["lending"] = False
        ram = self.machines[0]["sample"]["pools"][0]
        ram["free_bytes"] = 2 << 30
        async with self.server() as (gateway, http):
            a = await (await http.post("/v1/workflows", json=model, headers=AUTH)).json()
            b = await (await http.post("/v1/workflows", json=model, headers=AUTH)).json()
            owner = dict(AUTH, **{WORKFLOW_HEADER: a["id"]})
            borrower = dict(AUTH, **{WORKFLOW_HEADER: b["id"]})
            self.assertEqual((await self.chat(http, headers=owner)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await self.chat(http, headers=owner)).status, 200)
                self.assertEqual((await self.chat(http, headers=borrower)).status, 200)
                ram["free_bytes"] = 4 << 30
                conflict = await self.chat(http, headers=borrower, reasoning_effort="high")
                self.assertEqual((conflict.status, (await conflict.json())["error"]["code"]), (409, "workflow_conflict"))
                self.assertNotIn("X-Mycelium-Admission", conflict.headers)
                self.assertEqual((await self.chat(http, headers=owner)).status, 200)
                await http.delete("/v1/workflows/" + a["id"], headers=AUTH, json=model)
                response = await self.chat(http, headers=borrower, reasoning_effort="high")
                self.assertEqual(response.headers["X-Mycelium-Admission"], "waiting")
                self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
            self.run_job("child-2")
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                reply = await self.chat(http, headers=borrower, reasoning_effort="high")
                self.assertEqual(reply.headers["X-Mycelium-Recipe"], self.fixture.wide)

    async def test_turn_caps_output_at_remaining_requested_context(self):
        turns = []
        rendered = []
        tool = {"type": "function", "function": {"name": "lookup", "parameters": {"type": "object"}}}

        async def render(request):
            body = await request.json()
            self.assertNotIn("context", body)
            rendered.append(body)
            return web.json_response({"prompt": "rendered messages, tools and special tokens"})

        async def tokenize(request):
            self.assertEqual(await request.json(), {"content": "rendered messages, tools and special tokens",
                                                    "add_special": True, "parse_special": True})
            return web.json_response({"tokens": [1, 2, 3]})

        async def engine(request):
            turns.append(await request.json())
            return web.json_response({"model": "Chat"})

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            with self.assertRaises(WSServerHandshakeError) as old:
                await http.ws_connect("/replica/child-1/1", headers=self.worker_headers(gateway, "child-1"))
            self.assertEqual(old.exception.status, 410)
            async with self.worker(gateway, http, "child-1", engine=engine, render=render, tokenize=tokenize):
                response = await self.chat(http, context=10, tools=[tool])
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-Mycelium-Context"], "10")
                route = gateway.pools()[0].route
                self.assertEqual(response.headers["X-Mycelium-Target"], route["target"])
                self.assertEqual(response.headers["X-Mycelium-Recipe"], route["recipe"])
                self.assertEqual((await self.chat(http, context=10, max_completion_tokens=5)).status, 200)
                self.assertEqual(turns[0], dict(rendered[0], max_tokens=7))
                self.assertIs(turns[0]["cache_prompt"], False)
                self.assertEqual(turns[0]["tools"], [tool])
                self.assertEqual(turns[1], rendered[1])
                self.assertEqual(turns[1]["max_tokens"], 5)
                for context, limits in ((3, {}), (10, {"max_tokens": 8})):
                    response = await self.chat(http, context=context, **limits)
                    self.assertEqual(response.status, 422)
                    failure = await response.json()
                    self.assertEqual(failure["error"]["code"], "context_overflow")
                    self.assertEqual(failure["error"]["max_context"], context)
                for override in ({"max_tokens": True}, {"max_tokens": None},
                                 {"max_tokens": 1, "max_completion_tokens": 1}, {"n_predict": -1},
                                 {"chat_template_kwargs": {}}, {"n": 2}, {"reasoning_budget_tokens": 1}):
                    response = await self.chat(http, context=10, **override)
                    self.assertEqual(response.status, 422)
                    self.assertEqual((await response.json())["error"]["code"], "unsupported_feature")
                self.assertEqual(len(rendered), 4)
                self.assertEqual(len(turns), 2)
                self.assertEqual(len(self.submissions), 1)

    async def test_count_and_engine_refusals_are_redacted(self):
        token_reply = None
        reached = 0

        async def tokenize(request):
            if token_reply is None:
                return web.json_response({"error": "engine echo: first"}, status=400)
            return web.json_response({"tokens": token_reply})

        async def engine(request):
            nonlocal reached
            reached += 1
            return web.json_response({"model": "Other", "error": "engine echo: first"}, status=400)

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine, tokenize=tokenize):
                for token_reply in (None, "engine echo: first", [True], [1]):
                    response = await self.chat(http)
                    self.assertEqual(response.status, 422)
                    failure = await response.text()
                    self.assertIn("unsupported_feature", failure)
                    self.assertNotIn("first", failure)
                    self.assertNotIn("Other", failure)
                self.assertEqual(reached, 1)

    async def test_wrong_or_missing_model_quarantines_buffered_response(self):
        async def wrong(request):
            return web.json_response({"model": "chat", "content": "engine echo: first"})

        async def missing(request):
            return web.json_response({"content": "engine echo: first"})

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            for engine in (wrong, missing):
                async with self.worker(gateway, http, "child-1", engine=engine) as (ws, task):
                    response = await self.chat(http)
                    self.assertEqual(response.status, 503)
                    self.assertNotIn("first", await response.text())
                    await asyncio.wait_for(task, 2)
                    self.assertEqual(ws.close_code, MODEL_MISMATCH_CLOSE)
                    self.assertIsNone((await self.status(http))[0]["resident_allocation"])

    async def test_fragmented_stream_checks_model_before_releasing_each_event(self):
        first_event = b'data: {"model":\r\ndata: "Chat", "text": "valid"}\r\n\r\n'
        bad_event = b'data: {"model": "Other", "content": "engine echo: first"}\n\n'
        usage = (b'data: {"choices":[{"finish_reason":"stop"}]}\n\n'
                 b'data: {"choices":[],"usage":{"completion_tokens":12}}\n\n')
        done = b"data: [DONE]\n\n"

        async def engine(request):
            body = await request.json()
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            events = {"first": bad_event, "late": first_event + usage + bad_event, "valid": first_event + usage}
            for byte in events[body["messages"][0]["content"]] + done:
                await response.write(bytes([byte]))
            return response

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine) as (ws, task):
                response = await self.chat(http, stream=True, messages=[{"role": "user", "content": "valid"}])
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers["X-Mycelium-Context"], str(BODY["context"]))
                self.assertEqual(await response.read(),
                                 first_event.replace(b"\r", b"") + usage + done)
                self.assertEqual(list(gateway.output_lengths.values()), [(12, 1)])

                response = await self.chat(http, stream=True)
                self.assertEqual(response.status, 503)
                self.assertNotIn("X-Mycelium-Admission", response.headers)
                failure = await response.text()
                self.assertNotIn("Other", failure)
                self.assertNotIn("first", failure)
                await asyncio.wait_for(task, 2)
                self.assertEqual(ws.close_code, MODEL_MISMATCH_CLOSE)

            async with self.worker(gateway, http, "child-1", engine=engine) as (ws, task):
                response = await self.chat(http, stream=True, messages=[{"role": "user", "content": "late"}])
                self.assertEqual(response.status, 200)
                self.assertEqual(await response.content.readexactly(len(first_event.replace(b"\r", b""))),
                                 first_event.replace(b"\r", b""))
                with self.assertRaises(ClientPayloadError):
                    await response.content.read()
                await asyncio.wait_for(task, 2)
                self.assertEqual(ws.close_code, MODEL_MISMATCH_CLOSE)
                self.assertIsNone((await self.status(http))[0]["resident_allocation"])
                self.assertEqual(list(gateway.output_lengths.values()), [(12, 1)])

    async def test_chat_journal_failure_before_and_after_dispatch(self):
        calls = []

        async def engine(request):
            calls.append((await request.json())["messages"])
            return web.json_response({"model": "Chat", "messages": calls[-1]})

        async with self.server() as (gateway, http):
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            pool, = gateway.pools()
            async with self.worker(gateway, http, "child-1", engine=engine):
                with patch("mycelium.checkpoint.os.fsync", side_effect=OSError):
                    self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual(calls, [])
                self.assertEqual(pool.state.workflow_only, {"child-1"})
                self.assertFalse(list(gateway.directory.glob("*.tmp")))

                self.assertEqual((await self.chat(http)).status, 200)
                self.assertFalse(pool.state.workflow_only)
                now = pool.clock() + 10
                pool.clock = lambda: now
                save = pool.state.save

                def fail_completion(**changes):
                    if len(calls) == 2:
                        raise OSError
                    save(**changes)

                with patch.object(pool.state, "save", side_effect=fail_completion):
                    reply = await self.chat(http)
                self.assertEqual(reply.status, 200)
                self.assertEqual((await reply.json())["messages"], BODY["messages"])
                self.assertEqual(calls, [BODY["messages"]] * 2)
                self.assertEqual(pool.state.activity["child-1"], now)
                await pool.expire()
                self.assertEqual(json.loads(pool.state.path.read_bytes())["activity"]["child-1"], now)

    async def test_recover_one_idle_window_when_last_chat_timestamp_was_lost(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            pool, = gateway.pools()
            completed = pool.clock()
            started, finish = asyncio.Event(), asyncio.Event()

            async def engine(request):
                if not started.is_set():
                    started.set()
                    await finish.wait()
                    pool.clock = lambda: completed
                return web.json_response({"model": "Chat"})

            async with self.worker(gateway, http, "child-1", engine=engine):
                pool.clock = lambda: completed - 2 * pool.idle
                pool.state.save(activity={"child-1": pool.clock()})
                save = pool.state.save

                def fail_completion(**changes):
                    if pool.clock() == completed:
                        raise OSError
                    save(**changes)

                with patch.object(pool.state, "save", side_effect=fail_completion):
                    first = asyncio.create_task(self.chat(http))
                    try:
                        await asyncio.wait_for(started.wait(), 2)
                        self.assertEqual((await self.chat(http)).status, 200)
                        self.assertEqual(len(self.submissions), 1)
                    finally:
                        finish.set()
                    self.assertEqual((await first).status, 200)
        async with self.server() as (gateway, http):
            pool, = gateway.pools()
            await pool.expire_idle()
            self.assertEqual(self.jobs["child-1"]["state"], "running")
            recovered = pool.state.activity["child-1"]
            self.assertGreaterEqual(recovered, completed)
        async with self.server() as (gateway, http):
            pool, = gateway.pools()
            self.assertEqual(pool.state.activity["child-1"], recovered)
            pool.clock = lambda: recovered + pool.idle
            await pool.expire_idle()
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")

    async def test_unused_workflows_expire_without_a_card(self):
        async with self.server() as (gateway, http):
            demand = gateway.demand("Chat")
            now = demand.clock()
            demand.clock = lambda: now
            body = {"model": "Chat"}
            lost = await (await http.post("/v1/workflows", json=body, headers=AUTH)).json()
            now += 1
            live = await (await http.post("/v1/workflows", json=body, headers=AUTH)).json()
            now += lost["expires_in"] - 1
            path = demand.state.path
        async with self.server() as (gateway, http):
            demand = gateway.workflows["Chat"]
            demand.clock = lambda: now
            with patch.object(demand.state, "save", side_effect=OSError):
                gateway.refresh()
            self.assertEqual(len(demand.state.workflow_leases), 2)
            self.assertEqual((await http.put("/v1/workflows/" + lost["id"], json=body, headers=AUTH)).status, 409)
            gateway.refresh()
            self.assertEqual(list(demand.state.workflow_leases), [live["id"]])
            self.assertEqual(list(json.loads(path.read_bytes())["workflow_leases"]), [live["id"]])
            self.assertEqual((await http.put("/v1/workflows/" + live["id"], json=body, headers=AUTH)).status, 200)
            self.assertEqual(self.submissions, [])

    async def test_concurrent_workflow_warm_chat_scale_out_and_restart(self):
        two_started = asyncio.Event()
        finish = asyncio.Event()
        prompts = []

        async def engine(request):
            turn = await request.json()
            self.assertNotIn("context", turn)
            prompts.append(turn["messages"][0]["content"])
            if len(prompts) == 2:
                two_started.set()
            await finish.wait()
            return web.json_response({"model": turn["model"], "messages": turn["messages"]})

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http, headers={})).status, 401)
            self.assertEqual((await self.chat(http, model="chat")).status, 404)
            for window, code in ((272001, "no_qualified_recipe"), (1048576, "no_qualified_recipe"),
                                 (1048577, "context_capacity")):
                response = await self.chat(http, context=window)
                reason = (await response.json())["error"]
                self.assertEqual((response.status, reason["code"], reason["max_context"]), (409, code, 272000))
                if code == "context_capacity":
                    self.assertEqual(reason["native_context"], 1048576)
            self.assertEqual((await self.chat(http, headers=dict(AUTH, **{"X-Mycelium-Resident-Only": "old"}))).status,
                             409)
            self.assertEqual(self.submissions, [])
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            replies = await asyncio.gather(*(self.chat(http, headers=scoped) for _ in range(3)))
            self.assertEqual([reply.status for reply in replies], [503] * 3)
            self.assertTrue(all(reply.headers["X-Mycelium-Admission"] == "waiting" for reply in replies))
            self.assertEqual(len(self.submissions), 1)
            job, = self.submissions
            route, _ = self.fixture.select(project="consumer")
            record = self.fixture.store.read(self.fixture.wide)
            candidate, = record["manifest"]["candidates"]
            self.assertEqual(job["allowed_machines"], ["worker"])
            self.assertTrue(job["exclusive_device"])
            self.assertEqual(job["needs"]["host_memory_gb"], 2)
            self.assertEqual(job["run"]["sidecars"][0]["command"][4:],
                             sidecar_command(record["manifest"], candidate, backend="cuda"))
            self.assertEqual({name: job["files"][name]["sha256"] for name in route["artifacts"]}, route["artifacts"])
            self.assertNotIn("engine_pool.py", job["files"])

            with self.assertRaises(WSServerHandshakeError) as rejected:
                await http.ws_connect("/replica/child-1/1", headers=self.worker_headers(gateway, "child-1"))
            self.assertEqual(rejected.exception.status, 409)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine) as (_, first_relay):
                first = asyncio.create_task(self.chat(http, headers=scoped))
                second = asyncio.create_task(self.chat(http, headers=scoped,
                                                       messages=[{"role": "user", "content": "second"}]))
                try:
                    await asyncio.wait_for(two_started.wait(), 2)
                    self.assertEqual(set(prompts), {"first", "second"})
                    self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
                    self.assertEqual([spec["allowed_machines"] for spec in self.submissions], [["worker"], ["peer"]])
                    self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                    async with self.worker(gateway, http, "child-2"):
                        row, = await self.status(http)
                        pinned = dict(AUTH, **{"X-Mycelium-Resident-Only": row["resident_allocation"]})
                        # Only the peer has a free slot. This ordinary turn
                        # keeps it warm after the workflow drains.
                        self.client.status.reset_mock()
                        self.assertEqual((await self.chat(http, headers=pinned)).status, 200)
                        self.client.status.assert_called_once_with(sections="machines")
                        peer = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
                        other = dict(AUTH, **{WORKFLOW_HEADER: peer["id"]})
                        self.assertEqual((await self.chat(http, headers=other)).status, 200)
                    path = "/v1/workflows/" + scope["id"]
                    self.assertEqual((await http.put(path, headers=AUTH, json={"model": "Chat"})).status, 200)
                    self.assertEqual((await http.delete(path, headers=AUTH, json={"model": "Chat"})).status, 204)
                    self.assertEqual((await self.chat(http, headers=scoped)).status, 409)
                    self.assertEqual(self.jobs["child-1"]["state"], "running")
                finally:
                    finish.set()
                    self.assertEqual([(await task).status for task in (first, second)], [200, 200])
                # The other workflow keeps the peer, but this engine should
                # drain as soon as the last accepted turn finishes.
                await asyncio.wait_for(asyncio.shield(first_relay), 2)
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
            self.assertEqual((await http.delete("/v1/workflows/" + peer["id"], headers=AUTH,
                                                json={"model": "Chat"})).status, 204)
            self.assertEqual(self.jobs["child-2"]["state"], "running")

        async with self.server() as (gateway, http):
            async with self.worker(gateway, http, "child-2"):
                legacy = {name: value for name, value in BODY.items() if name != "context"}
                reply = await http.post("/v1/chat/completions", headers=AUTH, json=legacy)
                self.assertEqual(reply.status, 200)
                self.assertEqual((await reply.json())["model"], "Chat")
                self.assertEqual(len(self.submissions), 2)
                self.jobs["child-2"]["session"] = "different-session"
                self.assertEqual((await self.chat(http, headers=pinned)).status, 409)
                self.assertEqual((await self.status(http))[0]["resident_allocation"], None)
                with self.assertRaises(WSServerHandshakeError) as ended:
                    await http.ws_connect("/replica/child-2/1", headers=self.worker_headers(gateway, "child-2"))
                self.assertEqual(ended.exception.status, 410)

    async def test_waiting_turns_resume_on_slot_release_and_observe_workflow_close(self):
        self.config["allowed_machines"] = ["peer"]  # one measured slot
        self.args.qualified_config.write_text(json.dumps(self.config))
        started, finish = asyncio.Event(), asyncio.Event()
        seen = []

        async def engine(request):
            body = await request.json()
            seen.append(body["messages"][0]["content"])
            started.set()
            await finish.wait()
            return web.json_response(dict(model=body["model"], messages=body["messages"]))

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                first = asyncio.create_task(self.chat(http))
                await asyncio.wait_for(started.wait(), 2)
                try:
                    scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
                    headers = dict(AUTH, Prefer="wait=5")
                    queued = asyncio.Event()
                    original = gateway.capacity

                    async def capacity(*args):
                        task = await original(*args)
                        queued.set()
                        return task

                    gateway.capacity = capacity
                    closed = asyncio.create_task(self.chat(http, headers=dict(headers, **{WORKFLOW_HEADER: scope["id"]})))
                    await asyncio.wait_for(queued.wait(), 2)

                    async def enqueue(text):
                        queued.clear()
                        turn = asyncio.create_task(self.chat(http, headers=headers,
                                                             messages=[dict(role="user", content=text)]))
                        await asyncio.wait_for(queued.wait(), 2)
                        return turn

                    gone = await enqueue("disconnected")
                    handler = next(reversed(gateway.waiting))
                    gone.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await gone
                    await asyncio.wait_for(asyncio.gather(handler, return_exceptions=True), 2)
                    self.assertNotIn(handler, gateway.waiting)
                    second = await enqueue("second")
                    third = await enqueue("third")
                    row, = await self.status(http)
                    self.assertEqual(row["requests_waiting"], 3)
                    await http.delete("/v1/workflows/" + scope["id"], headers=AUTH, json={"model": "Chat"})
                    self.assertEqual((await asyncio.wait_for(closed, 2)).status, 409)
                    self.assertEqual(seen, ["first"])
                finally:
                    finish.set()
                    self.assertEqual((await first).status, 200)
                for queued_turn in (second, third):
                    self.assertEqual((await asyncio.wait_for(queued_turn, 2)).status, 200)
                self.assertEqual(seen, ["first", "second", "third"])
                self.assertEqual(len(self.submissions), 1)
                self.client.preview_replicas.assert_called_once()
                self.assertEqual((await self.status(http))[0]["requests_waiting"], 0)

    async def test_disconnect_holds_slot_until_engine_completion(self):
        started = asyncio.Event()
        released = asyncio.Event()

        async def engine(request):
            body = await request.json()
            if body["messages"] == BODY["messages"]:
                started.set()
                await released.wait()
            return web.json_response(dict(model=body["model"]))

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                first = asyncio.create_task(self.chat(http))
                await asyncio.wait_for(started.wait(), 2)
                replica, = gateway.pools()[0].live().values()
                sent = asyncio.Event()
                send = replica.ws.send_json

                async def observe(frame):
                    await send(frame)
                    if frame.get("cancel"):
                        sent.set()

                try:
                    with patch.object(replica.ws, "send_json", observe):
                        first.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await first
                        await asyncio.wait_for(sent.wait(), 2)
                    # The relay receives this request after the cancellation.
                    other = self.chat(http, messages=[dict(role="user", content="sibling")])
                    self.assertEqual((await asyncio.wait_for(other, 2)).status, 200)
                    self.assertEqual(replica.active, 1)
                    self.assertFalse(replica.idle.is_set())
                finally:
                    released.set()
                await asyncio.wait_for(replica.idle.wait(), 2)
                self.assertEqual((await self.chat(http)).status, 200)
                self.assertEqual(len(self.submissions), 1)

    async def test_unconfirmed_cancel_requires_a_fresh_relay(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            headers = self.worker_headers(gateway, "child-1")
            path = "/replica/child-1/1"
            with self.assertRaises(WSServerHandshakeError) as stale:
                await http.ws_connect(path, headers=headers, protocols=("mycelium.qualified-turns.v3",))
            self.assertEqual(stale.exception.status, 410)
            async with http.ws_connect(path, headers=headers, protocols=(QUALIFIED_TURN_PROTOCOL,)) as ws:
                first = asyncio.create_task(self.chat(http))
                frame = await asyncio.wait_for(ws.receive_json(), 2)
                replica, = gateway.pools()[0].live().values()
                with patch("mycelium.serving.REQUEST_SECONDS", 0.05):
                    first.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await first
                    cancel = await asyncio.wait_for(ws.receive_json(), 2)
                    self.assertEqual(cancel, dict(id=frame["id"], cancel=True))
                    await ws.send_json(dict(id=frame["id"] + 1, cancelled=True))
                    await asyncio.wait_for(replica.drain_started.wait(), 2)
                    self.assertFalse(replica.available)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await self.chat(http)).status, 200)
                self.assertEqual(len(self.submissions), 1)

    async def test_reconnect_waits_for_previous_engine_work_to_end(self):
        started, finish = asyncio.Event(), asyncio.Event()

        async def engine(request):
            started.set()
            await finish.wait()
            return web.json_response(dict(model="Chat"))

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine) as (ws, task):
                reply = asyncio.create_task(self.chat(http))
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    await ws.close()
                    failure = await asyncio.wait_for(reply, 2)
                    self.assertEqual(failure.status, 503)
                    self.assertNotIn("X-Mycelium-Admission", failure.headers)
                    self.assertFalse(task.done())
                finally:
                    finish.set()
                await asyncio.wait_for(task, 2)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await self.chat(http)).status, 200)
                self.assertEqual(len(self.submissions), 1)

    async def test_turn_deadline_covers_contended_prefill_and_actual_generation_limit(self):
        from mycelium.qualification import _turn_budget
        from mycelium.relay import TurnDeadline

        idle = dict(mode="warm", replicas=1, competitor=False, first_us=dict(low=100, high=200),
                    decode_us=dict(low=500_000, high=600_000), output_tokens=dict(low=64))
        busy = dict(idle, competitor=True, first_us=dict(low=310_000_000, high=355_000_000),
                    decode_us=dict(low=1_000_000, high=1_200_000))
        budget = _turn_budget([idle, busy])
        self.assertEqual(budget["first_us"], 400_000_000)
        self.assertEqual(budget["token_us"], 21875)
        buffered = TurnDeadline(budget)
        buffered.allow_output(100000)
        self.assertGreater(buffered.remaining(), 1800)
        streaming = TurnDeadline(budget)
        streaming.allow_output(64, streaming=True)
        self.assertAlmostEqual(streaming.remaining(), 16.4, delta=.1)

    async def test_stalled_relay_writes_are_bounded_through_expiry(self):
        sent = []

        async def stalled(frame):
            sent.append(frame)
            await asyncio.Event().wait()

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                replica, = gateway.pools()[0].live().values()
                with (patch.object(replica.ws, "send_json", stalled),
                      patch("mycelium.qualification.TRANSPORT_SECONDS", .08)):
                    reply = await asyncio.wait_for(self.chat(http), 2)
                self.assertEqual(reply.status, 503)
                self.assertNotIn("X-Mycelium-Admission", reply.headers)
                self.assertEqual(sent[-1], dict(id=sent[0]["id"], cancel=True, expired=True))
                self.assertFalse(replica.available)
                self.assertFalse(replica.active)

    async def test_long_buffered_response_uses_qualified_budget_after_counting(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def engine(request):
            self.assertEqual((await request.json())["max_tokens"], 7)
            started.set()
            await release.wait()
            return web.json_response(dict(model="Chat"))

        async with self.server() as (gateway, http):
            row, = await self.status(http)
            self.assertGreater(row["max_turn_seconds"], 30)
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                with patch("mycelium.serving.REQUEST_SECONDS", .03):
                    call = asyncio.create_task(self.chat(http, context=10))
                    try:
                        await asyncio.wait_for(started.wait(), 2)
                        await asyncio.wait({call}, timeout=.12)
                    finally:
                        release.set()
                    self.assertEqual((await call).status, 200)

    async def test_keepalives_cannot_extend_first_event_or_decode_budget(self):
        release = asyncio.Event()
        sibling_ready = asyncio.Event()
        event = b'data: {"model":"Chat","choices":[{"delta":{"content":"visible"}}]}\n\n'

        async def engine(request):
            if not (await request.json()).get("stream"):
                sibling_ready.set()
                await release.wait()
                return web.json_response(dict(model="Chat"))
            response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
            await response.prepare(request)
            if visible:
                await response.write(event)
            while not release.is_set():
                await response.write(b": prefill\n\n")
                await asyncio.sleep(.025)
            return response

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            for visible in (False, True):
                release.clear()
                sibling_ready.clear()
                async with self.worker(gateway, http, "child-1", engine=engine):
                    sibling = asyncio.create_task(self.chat(http))
                    try:
                        await asyncio.wait_for(sibling_ready.wait(), 2)
                        with patch("mycelium.qualification.TRANSPORT_SECONDS", .15):
                            reply = await asyncio.wait_for(self.chat(http, context=10, stream=True), 2)
                            if visible:
                                self.assertEqual(await reply.content.readexactly(len(event)), event)
                                with self.assertRaises(ClientPayloadError):
                                    await asyncio.wait_for(reply.read(), 2)
                            else:
                                self.assertEqual(reply.status, 503)
                                self.assertNotIn("X-Mycelium-Admission", reply.headers)
                            self.assertFalse(gateway.pools()[0].live())
                    finally:
                        release.set()
                        self.assertEqual((await asyncio.wait_for(sibling, 2)).status, 200)
            self.assertEqual(len(self.submissions), 1)

    async def test_wait_budget_includes_custody_recheck_but_ends_before_generation(self):
        started, checked, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()
        seen = []

        async def engine(request):
            body = await request.json()
            seen.append(body["messages"][0]["content"])
            started.set()
            await resume.wait()
            return web.json_response(dict(model=body["model"], messages=body["messages"]))

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                ready = gateway.ready
                headers = dict(AUTH, Prefer="wait=1")
                self.args.startup_timeout = 0.25

                async def slow_check(pools):
                    checked.set()
                    await resume.wait()
                    return await ready(pools)

                try:
                    live = asyncio.create_task(self.chat(http, headers=headers))
                    await asyncio.wait_for(started.wait(), 2)
                    gateway.ready = slow_check
                    late = asyncio.create_task(self.chat(http, headers=headers,
                                                         messages=[dict(role="user", content="late")]))
                    await asyncio.wait_for(checked.wait(), 2)
                    response = await asyncio.wait_for(late, 1)
                    self.assertEqual(response.status, 503)
                    self.assertEqual(response.headers["X-Mycelium-Admission"], "waiting")
                finally:
                    resume.set()
                    gateway.ready = ready
                self.assertEqual((await live).status, 200)
                self.assertEqual(seen, ["first"])
                self.assertFalse(gateway.waiting)

    async def test_measured_host_sharing_at_launch_and_dispatch(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            child = "child-1"
            table = self.jobs[child]["spec"]["placement_cost"]
            self.assertEqual(table["version"], 2)
            self.assertEqual([r["host_peers"] for r in table["rows"]], [0, 1])
            worker = self.machines[0]
            peer = dict(Ref=dict(id="compute", attempt=1))
            worker["running"].extend([peer, dict(Ref=dict(id="extra", attempt=1))])
            self.assertEqual((await self.launch(gateway, http, child)).status, 409)
            worker["running"].pop()
            self.assertEqual((await self.launch(gateway, http, child)).status, 204)
            async with self.worker(gateway, http, child):
                pool, = gateway.pools()
                self.assertTrue(await gateway.ready([pool]))
                self.assertEqual(pool.route["cost"]["elapsed_us"]["median"], 120)
                peer["Exited"] = True
                worker["sample"]["attempts"] = [dict(ref=peer["Ref"])]
                self.assertTrue(await gateway.ready([pool]))
                self.assertEqual(pool.route["cost"]["elapsed_us"]["median"], 120)
                worker["sample"]["attempts"].clear()
                self.assertTrue(await gateway.ready([pool]))
                self.assertLess(pool.route["cost"]["elapsed_us"]["median"], 120)
                worker["running"].append(dict(Ref=dict(id="new", attempt=1)))
                peer["Inactive"] = True
                self.assertFalse(await gateway.ready([pool]))

    async def test_election_between_commit_and_reply_keeps_one_verified_load(self):
        # The new leader has the committed grant but no reports of its own.
        worker = self.machines[0]
        seen = []

        def machines(**kwargs):
            snapshot = deepcopy(self.machines)
            if self.parents and not seen:
                seen.append(self.jobs["child-1"]["attempt"])
                snapshot[0].update(fresh=False, silent=False, running=[])
            return dict(machines=snapshot)

        self.client.status.side_effect = machines
        async with self.server() as (gateway, http):
            cold = await self.chat(http)
            self.assertEqual(seen, [1])
            self.assertEqual(cold.status, 503)
            self.assertEqual(cold.headers["X-Mycelium-Admission"], "waiting")
            await asyncio.gather(*(task for _, task in gateway.pending.values()))
            child = "child-1"
            worker.update(fresh=False, silent=False)
            held = await self.launch(gateway, http, child)
            self.assertEqual(held.status, 503)
            self.assertEqual((await held.json())["error"]["code"], "attempt_proof_pending")
            worker["fresh"] = True
            self.assertEqual((await self.launch(gateway, http, child)).status, 204)
            async with self.worker(gateway, http, child):
                allocation = (await self.status(http))[0]["resident_allocation"]
                self.assertIsNotNone(allocation)
                worker.update(fresh=False, silent=False)
                self.machines[1].update(fresh=False, silent=False)
                await gateway.pools()[0].expire()
                self.assertIsNone((await self.status(http))[0]["resident_allocation"])
                pinned = await self.chat(http, headers={**AUTH, "X-Mycelium-Resident-Only": allocation})
                self.assertEqual(pinned.status, 409)
                held = await self.chat(http, headers={**AUTH, "Prefer": "wait=5"})
                self.assertEqual(held.status, 503)
                self.assertEqual(held.headers["X-Mycelium-Admission"], "waiting")
                worker["fresh"] = True
                self.assertEqual((await self.status(http))[0]["resident_allocation"], allocation)
                self.assertEqual((await self.chat(http)).status, 200)
                self.assertEqual(len(self.submissions), 1)
                self.client.cancel.assert_not_called()

    async def test_unconfirmed_launch_does_not_block_a_fresh_peer(self):
        async with self.server() as (_, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.machines[0].update(fresh=False, silent=False)
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual([j["machine"] for j in self.jobs.values()], ["worker", "peer"])
            self.client.cancel.assert_not_called()

    async def test_concurrent_turn_can_use_peer_while_publication_waits_for_report(self):
        worker = self.machines[0]
        peer = asyncio.Event()
        loop = asyncio.get_running_loop()

        def election(*args, **kwargs):
            parent = self.submit(*args, **kwargs)
            if len(self.parents) == 1:
                worker.update(fresh=False, silent=False)
            else:
                loop.call_soon_threadsafe(peer.set)
            return parent

        self.client.submit.side_effect = election
        async with self.server() as (gateway, http):
            body = {"model": "Chat"}
            scope = (await (await http.post("/v1/workflows", json=body, headers=AUTH)).json())["id"]
            scoped = {**AUTH, WORKFLOW_HEADER: scope}
            first = asyncio.create_task(self.chat(http, headers=dict(scoped, Prefer="wait=8")))
            try:
                await asyncio.wait_for(peer.wait(), 2)
                await asyncio.gather(*(task for (host, _), (_, task) in gateway.pending.items() if host == "peer"))
                self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
                self.assertEqual([j["machine"] for j in self.jobs.values()], ["worker", "peer"])
                self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                async with self.worker(gateway, http, "child-2"):
                    self.assertEqual((await asyncio.wait_for(first, 2)).status, 200)
                    self.assertEqual((await self.chat(http, headers=scoped)).status, 200)
            finally:
                worker["fresh"] = True
                await asyncio.gather(*(task for _, task in gateway.pending.values()))
            self.assertEqual(gateway.demand("Chat").child(scope), "child-2")
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
            self.assertEqual(self.jobs["child-2"]["state"], "running")
            self.assertEqual((await http.delete("/v1/workflows/" + scope, json=body, headers=AUTH)).status, 204)

    async def test_election_can_use_verified_peer_before_resident_checks_in(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                self.machines[0].update(fresh=False, silent=False)
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual([j["machine"] for j in self.jobs.values()], ["worker", "peer"])
                self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                async with self.worker(gateway, http, "child-2"):
                    self.assertEqual((await self.chat(http)).status, 200)
                    self.machines[0]["fresh"] = True
                    self.assertEqual(len((await self.status(http))[0]["engines"]), 2)
                    self.client.cancel.assert_not_called()

    async def test_retry_requires_the_present_launch_on_both_connections(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            child = "child-1"
            old = self.worker_headers(gateway, child)
            worker = self.machines[0]
            run, = worker["running"]
            digest = run.pop("launch_proof_sha256")
            waiting = await self.launch(gateway, http, child)
            self.assertEqual(waiting.status, 503)
            self.assertEqual((await waiting.json())["error"]["code"], "attempt_proof_pending")
            run["launch_proof_sha256"] = digest
            self.assertEqual((await self.launch(gateway, http, child)).status, 204)
            async with self.worker(gateway, http, child):
                self.assertIsNotNone((await self.status(http))[0]["resident_allocation"])
                # The inventory can see exit before the queue commits a
                # completion. No child retirement may survive this gap.
                run["Exited"] = True
                self.assertIsNone((await self.status(http))[0]["resident_allocation"])
                self.assertFalse(gateway.pools()[0].state.retiring)
                worker["running"].clear()
                self.run_job(child)
                self.assertIsNone((await self.status(http))[0]["resident_allocation"])
                stale = await http.post("/replica/child-1/2/launch", headers=old)
                self.assertEqual(stale.status, 409)
                await gateway.pools()[0].expire()
                self.client.cancel.assert_not_called()
                self.assertEqual((await self.launch(gateway, http, child)).status, 204)
            with self.assertRaises(WSServerHandshakeError) as rejected:
                await http.ws_connect("/replica/child-1/2", headers=old)
            self.assertEqual(rejected.exception.status, 409)
            async with self.worker(gateway, http, child):
                self.assertEqual((await self.chat(http)).status, 200)
                self.assertNotIn(self.proof(child), json.dumps(await self.status(http)))
                self.assertNotIn(self.proof(child), gateway.pools()[0].state.path.read_text())

    async def test_artifacts_and_revocation_fence_submission_and_launch(self):
        original = self.artifacts.read_text()
        self.artifacts.write_text("{}")
        async with self.server() as (gateway, http):
            reply = await self.chat(http)
            self.assertEqual(reply.status, 503)
            self.assertEqual((await reply.json())["error"]["code"], "artifact_unavailable")
            self.assertEqual(self.submissions, [])
            self.artifacts.write_text(original)
            self.assertEqual((await self.chat(http)).status, 503)
            self.fixture.store.revoke(self.fixture.wide)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 409)
            pool = gateway.pools()[0]
            await pool.expire()
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")

            def submit_then_drift(*args, **kwargs):
                result = self.submit(*args, **kwargs)
                machine, = self.submissions[-1]["allowed_machines"]
                worker = next(m for m in self.machines if m["id"] == machine)
                worker["inventory"]["devices"][0]["fingerprint"] = "changed"
                return result

            self.client.submit.side_effect = submit_then_drift
            reply = await self.chat(http)
            self.assertEqual(reply.status, 409)
            self.assertEqual(self.jobs["child-2"]["state"], "cancelled")
            self.assertFalse(any(pool.published for pool in gateway.pools()))

    def additional_recipe(self, model, machine="peer", *, window=272000, device="cuda:0"):
        fixture = self.fixture.fixture
        fixture.manifest["target"]["model"] = model
        fixture.candidate["target"] = digest(fixture.manifest["target"])
        fixture.candidate["window"] = fixture.candidate["flags"]["kv-unified-per-slot"] = window
        for name, bucket in fixture.manifest["workloads"].items():
            if name.startswith("long"):
                bucket["prompt_tokens"] = window - bucket["output_tokens"]
        fixture.job_id = "other-eval"
        get_job = self.client.get.side_effect
        self.client.get.side_effect = None
        try:
            return fixture.grid_recipe("another-model", machine=machine, device=device)
        finally:
            self.client.get.side_effect = get_job
            self.client.status.return_value = {"machines": self.machines}

    async def test_another_model_joins_through_scope_approval_and_revokes_while_ready(self):
        other = self.additional_recipe("Other")
        store = self.fixture.store
        store.approve("private-scope", other, store.generation)

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http, model="Other")).status, 404)
            self.assertEqual(self.submissions, [])
            store.approve("team", other, store.generation)
            models = await (await http.get("/v1/models", headers=AUTH)).json()
            self.assertEqual([row["id"] for row in models["data"]], ["Chat", "Other"])
            reply = await self.chat(http, model="Other")
            self.assertEqual(reply.status, 503, await reply.text())
            self.assertEqual(self.submissions[0]["allowed_machines"], ["peer"])
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                reply = await self.chat(http, model="Other")
                self.assertEqual((reply.status, (await reply.json())["model"]), (200, "Other"))
                store.revoke(other)
                self.assertEqual((await self.chat(http, model="Other")).status, 404)
                self.assertEqual([row["model"] for row in await self.status(http)], ["Chat"])

    async def test_warm_engine_survives_unrelated_records_until_its_own_withdrawal(self):
        store = self.fixture.store

        async def serves(http):
            reply = await self.chat(http)
            self.assertEqual(reply.status, 200, await reply.text())
            self.assertEqual(reply.headers["X-Mycelium-Recipe"], self.fixture.wide)
            self.assertEqual(len(self.submissions), 1)
            self.client.cancel.assert_not_called()

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            # An unapproved trial lands between submission and launch.
            other = self.additional_recipe("Other")
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                await serves(http)
                for change in (lambda: store.approve("private-scope", other, store.generation),
                               lambda: store.approve("team", other, store.generation),
                               lambda: store.revoke(other), lambda: store.revoke(self.fixture.narrow)):
                    change()
                    await gateway.pools()[0].expire()
                    await serves(http)
        # A restart adopts the engine under its journaled approval.
        async with self.server() as (gateway, http):
            async with self.worker(gateway, http, "child-1"):
                await serves(http)
                old = self.worker_headers(gateway, "child-1")
                store.revoke(self.fixture.wide)
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual([job["allowed_machines"] for job in self.submissions], [["worker"], ["peer"]])
                self.assertEqual((await http.post("/replica/child-1/1/launch", headers=old)).status, 409)
                await next(p for p in gateway.pools() if p.route["recipe"] == self.fixture.wide).expire()
                self.assertEqual(self.jobs["child-1"]["state"], "cancelled")

    async def test_discovery_and_implicit_window_follow_allowed_placements(self):
        store = self.fixture.store
        small = self.additional_recipe("Chat", "worker", window=64000)
        store.approve("team", small, store.generation)
        store.revoke(self.fixture.narrow)
        store.revoke(self.fixture.wide)
        self.args.qualified_config.write_text(json.dumps(dict(self.config, allowed_machines=["worker"])))
        async with self.server() as (gateway, http):
            model, = (await (await http.get("/v1/models", headers=AUTH)).json())["data"]
            self.assertEqual(model["context"], 64000)
            self.assertEqual({point["context"] for point in model["coverage"]}, {64000})
            self.assertEqual((await self.status(http))[0]["context"], 64000)
            refused = await self.chat(http)
            self.assertEqual((await refused.json())["error"]["max_context"], 64000)
            self.client.upload_file.assert_not_called()
            implicit = {k: v for k, v in BODY.items() if k != "context"}
            self.assertEqual((await http.post("/v1/chat/completions", headers=AUTH, json=implicit)).status, 503)
            self.assertEqual([job["allowed_machines"] for job in self.submissions], [["worker"]])
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await http.post("/v1/chat/completions", headers=AUTH, json=implicit)).status, 200)
            store.revoke(small)
            self.assertEqual((await (await http.get("/v1/models", headers=AUTH)).json())["data"], [])
            self.assertEqual(await self.status(http), [])
            self.assertEqual((await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).status, 404)

    async def test_implicit_context_uses_the_window_proven_for_the_turn(self):
        from mycelium.workflow import Workflow

        store = self.fixture.store
        with patch.object(self.fixture.fixture, "plan", self.fixture.agent_plan):
            tools = self.additional_recipe("Chat", window=64000)
        store.approve("team", tools, store.generation)
        store.revoke(self.fixture.wide)
        store.revoke(self.fixture.peer)
        implicit = dict(model="Chat", messages=BODY["messages"],
                        tools=[dict(type="function", function=dict(name="lookup"))])
        busy, finish, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def engine(request):
            busy.set()
            await finish.wait()
            return web.json_response({"model": "Chat"})

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http, tools=implicit["tools"])).status, 422)
            self.client.upload_file.assert_not_called()
            reply = await http.post("/v1/chat/completions", headers=AUTH, json=implicit)
            self.assertEqual(reply.status, 503, await reply.text())
            self.assertEqual([job["allowed_machines"] for job in self.submissions], [["peer"]])
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await http.post("/v1/chat/completions", headers=AUTH, json=implicit)).status, 200)
                # A larger text-only resident must not displace the compatible tool slot.
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                async with self.worker(gateway, http, "child-2", engine=engine):
                    reply = await http.post("/v1/chat/completions", headers=AUTH, json=implicit)
                    self.assertEqual(reply.status, 200, await reply.text())
                    async with Workflow.open(str(http.make_url("/v1")), "caller", "Chat") as scope:
                        async with scope.chat(implicit["messages"], tools=implicit["tools"], max_tokens=20) as reply:
                            self.assertEqual(reply.headers["X-Mycelium-Context"], "64000")
                    # A turn waiting for the largest compatible window
                    # must leave the smaller engine available to callers.
                    first = asyncio.create_task(self.chat(http))
                    await asyncio.wait_for(busy.wait(), 2)
                    capacity = gateway.capacity

                    async def observe(*args):
                        result = await capacity(*args)
                        waiting.set()
                        return result

                    gateway.capacity = observe
                    text = dict(model="Chat", messages=BODY["messages"], max_tokens=20)
                    queued = asyncio.ensure_future(http.post("/v1/chat/completions", json=text,
                                                             headers=dict(AUTH, Prefer="wait=5")))
                    try:
                        await asyncio.wait_for(waiting.wait(), 2)
                        small = await self.chat(http, context=64000)
                        self.assertFalse(queued.done())
                        self.assertEqual((small.status, small.headers.get("X-Mycelium-Context")), (200, "64000"))
                        # A draining engine is no longer a candidate. The
                        # waiting caller can now take the smaller window.
                        large = next(p for p in gateway.pools() if "child-2" in p.connected)
                        large.connected["child-2"].drain_started.set()
                        large.notify_change()
                        moved = await asyncio.wait_for(queued, 2)
                        self.assertEqual((moved.status, moved.headers.get("X-Mycelium-Context")), (200, "64000"))
                        self.assertFalse(first.done())
                    finally:
                        finish.set()
                        self.assertEqual((await first).status, 200)
                    self.assertEqual(len(self.submissions), 2)

    async def test_upgrade_idle_workflow_for_a_larger_turn_preserves_resident_pins(self):
        store = self.fixture.store
        small = self.additional_recipe("Chat", "worker", window=64000)
        store.approve("team", small, store.generation)
        store.revoke(self.fixture.narrow)
        self.machines[1]["lending"] = False
        ram = self.machines[0]["sample"]["pools"][0]
        ram["free_bytes"] = 2 << 30
        async with self.server() as (gateway, http):
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            self.assertEqual((await self.chat(http, headers=scoped, context=32000)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                self.assertEqual((await self.chat(http, headers=scoped, context=32000)).status, 200)
                row, = await self.status(http)
                self.assertEqual((row["context"], row["resident_context"], row["on_demand"]), (272000, 64000, True))
                pinned = dict(AUTH, **{"X-Mycelium-Resident-Only": row["resident_allocation"]})
                ram["free_bytes"] = 4 << 30
                self.assertEqual((await self.chat(http, headers=pinned)).status, 409)
                self.assertEqual((await self.chat(http)).status, 503)
                # With no explicit window, the output budget alone can rule
                # out the small resident. The pin must never start a new one.
                long_reply = dict(model="Chat", messages=BODY["messages"], max_tokens=64000)
                pinned_reply = await http.post("/v1/chat/completions", headers=pinned, json=long_reply)
                self.assertEqual(pinned_reply.status, 422)
                ordinary = await http.post("/v1/chat/completions", headers=AUTH, json=long_reply)
                self.assertEqual(ordinary.status, 503)
                self.assertEqual(len(self.submissions), 1)
                self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
                self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
            self.run_job("child-2")
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                self.assertEqual((await self.chat(http, headers=scoped)).status, 200)
                reply = await http.post("/v1/chat/completions", headers=scoped, json=long_reply)
                self.assertEqual((reply.status, reply.headers.get("X-Mycelium-Context")), (200, "272000"))
                self.assertEqual(len(self.submissions), 2)

    async def test_idle_handback_protects_the_lender_without_blocking_a_peer(self):
        from mycelium.serving import ACTIVE_SECONDS, handoff

        other = self.additional_recipe("Other", "worker")
        self.fixture.store.approve("team", other, self.fixture.store.generation)
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual(self.jobs["child-1"]["machine"], "worker")
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                pool, = gateway.pools()
                pool.state.activity["child-1"] = pool.clock() - ACTIVE_SECONDS - 1
                self.client._call.return_value = dict(head="waiting", device_only=True,
                                                      engines=[dict(id="child-1", attempt=1)])
                self.client._wait_batch.return_value = [dict(id="waiting", state="queued")]
                async with gateway.lock:
                    await handoff([pool])
                self.assertEqual(self.jobs["child-1"]["state"], "cancelled")

        async with self.server() as (gateway, http):
            # Before the next grant the old card may still look fastest.
            held, = gateway.pools()
            self.client._wait_batch.side_effect = TimeoutError()
            self.assertEqual((await self.chat(http, model="Other")).status, 503)
            self.client._wait_batch.side_effect = None
            self.assertEqual(len(self.submissions), 1)
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual([job["allowed_machines"] for job in self.submissions], [["worker"], ["peer"]])
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                reply = await self.chat(http)
                self.assertEqual((await reply.json())["model"], "Chat")
                self.assertEqual(reply.headers["X-Mycelium-Recipe"], self.fixture.peer)
                # An operator hold with a similar name still pauses all growth
                # for Chat, independently of the queue's machine handback.
                hold = dict(model="Chat", hold_id="queue-waiting")
                drain = dict(hold, engine="child-2", only_if_idle=True, hold_until=int(held.clock()) + 600)
                self.assertEqual((await http.post("/v1/drain", headers=AUTH, json=drain)).status, 200)
                self.client._wait_batch.return_value = [dict(id="waiting", state="succeeded")]
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual(len(self.submissions), 2)
                self.assertEqual((await self.chat(http, model="Other")).status, 503)
                self.assertEqual(self.jobs["child-3"]["machine"], "worker")
                response = await http.post("/v1/resume", headers=AUTH, json=hold)
                self.assertFalse((await response.json())["reload_held"])

    async def test_host_and_device_handbacks_on_a_two_card_worker(self):
        self.config["allowed_machines"] = ["worker"]
        self.args.qualified_config.write_text(json.dumps(self.config))
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            pool, = gateway.pools()
            until = pool.clock() + 120
            pool.hold_for_queue(dict(head="waiting"), until)
            await pool.retire("child-1")
            self.client._wait_batch.return_value = [dict(id="waiting", state="queued")]
            sibling = self.additional_recipe("Chat", "worker", device="cuda:1")
            self.machines[0]["inventory"]["devices"][1]["fingerprint"] = "card"
            self.fixture.store.approve("team", sibling, self.fixture.store.generation)
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual(len(self.submissions), 1)
            pool.hold_for_queue(dict(head="waiting", device_only=True), until)
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual(self.jobs["child-2"]["allocated_devices"], ["cuda:1"])
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                reply = await self.chat(http)
                self.assertEqual((await reply.json())["model"], "Chat")
                self.assertEqual(reply.headers["X-Mycelium-Recipe"], sibling)

    async def test_production_drain_keeps_the_turn_and_routes_new_work_to_a_spare(self):
        started, finish = asyncio.Event(), asyncio.Event()

        async def engine(request):
            started.set()
            await finish.wait()
            return web.json_response({"model": "Chat", "answer": "original"})

        async with self.server() as (gateway, http):
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                row, = await self.status(http)
                pinned = dict(AUTH, **{"X-Mycelium-Resident-Only": row["resident_allocation"]})
                turn = asyncio.create_task(self.chat(http, headers=scoped))
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    # Production needs this whole device. The second slot
                    # is still free, but the queue has ordered a drain.
                    self.jobs["child-1"]["state"] = "stopping"
                    self.assertEqual((await self.chat(http, headers=pinned)).status, 409)
                    self.assertEqual(len(self.submissions), 1)
                    self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
                    self.assertEqual([j["allowed_machines"] for j in self.submissions], [["worker"], ["peer"]])
                    self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                    async with self.worker(gateway, http, "child-2"):
                        reply = await self.chat(http, headers=scoped)
                        self.assertEqual((await reply.json())["model"], "Chat")
                        self.assertEqual(reply.headers["X-Mycelium-Recipe"], self.fixture.peer)
                        self.assertEqual(gateway.demand("Chat").child(scope["id"]), "child-2")
                        self.assertFalse(turn.done())
                        self.client.cancel.assert_not_called()
                finally:
                    finish.set()
                    self.assertEqual((await (await turn).json())["answer"], "original")

    @asynccontextmanager
    async def draining(self):
        """Start one held turn on child-1, then drain it."""
        started, finish = asyncio.Event(), asyncio.Event()

        async def engine(request):
            started.set()
            await finish.wait()
            return web.json_response({"model": "Chat", "answer": "original"})

        self.fixture.store.revoke(self.fixture.peer)
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                turn = asyncio.create_task(self.chat(http))
                try:
                    await asyncio.wait_for(started.wait(), 2)
                    pool = next(p for p in gateway.pools() if "child-1" in p.published)
                    drain = asyncio.create_task(self.drain(http))
                    await asyncio.wait_for(pool.connected["child-1"].drain_started.wait(), 2)
                    yield gateway, http, pool, drain, finish
                finally:
                    finish.set()
                    self.assertEqual((await (await turn).json())["answer"], "original")

    async def drain(self, http, **kwargs):
        return await http.post("/v1/drain", headers=AUTH, json=dict(model="Chat", engine="child-1", **kwargs))

    async def test_drain_serves_other_models_and_releases_once_after_the_turn(self):
        other = self.additional_recipe("Other")
        self.fixture.store.approve("team", other, self.fixture.store.generation)
        async with self.draining() as (gateway, http, pool, drain, finish):
            async with timeout(5):
                self.assertEqual((await self.chat(http, model="Other")).status, 503)
                self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                async with self.worker(gateway, http, "child-2"):
                    self.assertEqual((await self.chat(http, model="Other")).status, 200)
                    rows = {row["model"]: row for row in await self.status(http)}
                    self.assertEqual(rows["Other"]["state"], "loaded")
                    self.assertEqual(rows["Chat"]["engines"],
                                     [dict(id="child-1", state="draining", in_flight=1, streams=0)])
                    racing = await self.drain(http, only_if_idle=True)
                    self.assertEqual((await racing.json())["error"]["code"], "capacity_changing")

                    fenced = asyncio.Event()
                    with patch.object(pool, "fence", side_effect=lambda c, f=pool.fence: (fenced.set(), f(c))[1]):
                        second = asyncio.create_task(self.drain(http))
                        await fenced.wait()
                    waiting = asyncio.create_task(self.chat(http, headers={**AUTH, "Prefer": "wait=5"}))
                    while not any(w.selected for w in gateway.waiting.values()):
                        await asyncio.sleep(0)
                    async with gateway.lock:
                        await pool.expire()
                    self.client.cancel.assert_not_called()
                    self.assertFalse(drain.done() or second.done() or waiting.done())
                    self.assertEqual(len(self.submissions), 2)

                    finish.set()
                    for reply in await asyncio.gather(drain, second):
                        self.assertEqual((reply.status, (await reply.json())["state"]), (200, "drained"))
                    self.client.cancel.assert_called_once_with("child-1")
                    # The turn that waited out the drain gets the only reload.
                    while not any("child-3" in p.published for p in gateway.pools()):
                        await asyncio.sleep(0)
                    self.assertEqual((await self.launch(gateway, http, "child-3")).status, 204)
                    async with self.worker(gateway, http, "child-3"):
                        self.assertEqual((await waiting).status, 200)
                    self.assertEqual(len(self.submissions), 3)

    async def test_cancelled_drain_stays_fenced_and_releases_after_the_turn(self):
        async with self.draining() as (gateway, http, pool, drain, finish):
            drain.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await drain
            async with timeout(5):
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual(pool.state.retiring, {"child-1"})
                self.client.cancel.assert_not_called()
                finish.set()
                while pool.state.retiring:
                    await asyncio.sleep(0)
            self.client.cancel.assert_called_once_with("child-1")
            self.assertEqual(len(self.submissions), 1)

    async def test_shutdown_during_drain_keeps_the_turn_and_releases_once(self):
        async with self.draining() as (gateway, http, pool, drain, finish):
            async with timeout(5):
                stop = asyncio.create_task(gateway.shutdown(None))
                while not pool.closing:
                    await asyncio.sleep(0)
                self.client.cancel.assert_not_called()
                self.assertFalse(drain.done() or stop.done())
                finish.set()
                await stop
                self.assertEqual((await drain).status, 200)
            self.client.cancel.assert_called_once_with("child-1")
            self.assertEqual(pool.state.keys, {})

    async def test_different_model_can_use_warm_card_only_after_active_turn(self):
        other = self.additional_recipe("Other")
        store = self.fixture.store
        store.approve("team", other, store.generation)
        self.machines[0]["lending"] = False
        entered, finish = asyncio.Event(), asyncio.Event()

        async def engine(request):
            entered.set()
            await finish.wait()
            return web.json_response({"model": "Chat"})

        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1", engine=engine):
                turn = asyncio.create_task(self.chat(http))
                try:
                    await asyncio.wait_for(entered.wait(), 2)
                    self.assertEqual((await self.chat(http, model="Other")).status, 503)
                    self.assertEqual(len(self.submissions), 1)
                    self.client.cancel.assert_not_called()
                finally:
                    finish.set()
                    self.assertEqual((await turn).status, 200)
                self.assertEqual((await self.chat(http, model="Other")).status, 503)
                self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
            self.run_job("child-2")
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                self.assertEqual((await self.chat(http, model="Other")).status, 200)

    async def test_short_turn_preserves_queued_window_and_each_workflows_engine(self):
        store = self.fixture.store
        small = self.additional_recipe("Chat", window=64000)
        store.approve("team", small, store.generation)
        store.revoke(self.fixture.peer)
        for machine in self.machines:
            machine["sample"]["free_cpus"] = 0
        model = {"model": "Chat"}
        async with self.server() as (gateway, http):
            large = await (await http.post("/v1/workflows", json=model, headers=AUTH)).json()
            short = await (await http.post("/v1/workflows", json=model, headers=AUTH)).json()
            a = dict(AUTH, **{WORKFLOW_HEADER: large["id"]})
            b = dict(AUTH, **{WORKFLOW_HEADER: short["id"]})
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual((await self.chat(http, headers=a)).status, 503)
            self.machines[1]["sample"]["free_cpus"] = 2
            self.assertEqual((await self.chat(http, headers=b, context=32000)).status, 503)
            self.client.withdraw_replica.assert_not_called()
            self.assertEqual(self.jobs["child-1"]["state"], "queued")
            self.assertEqual(self.jobs["child-2"]["machine"], "peer")
            self.machines[0]["sample"]["free_cpus"] = 2
            self.run_job("child-1")
            for child in self.jobs:
                self.assertEqual((await self.launch(gateway, http, child)).status, 204)
            async with self.worker(gateway, http, "child-1"), self.worker(gateway, http, "child-2"):
                self.assertEqual((await self.chat(http, headers=a)).status, 200)
                self.assertEqual((await self.chat(http, headers=b, context=32000)).status, 200)
                path = "/v1/workflows/" + short["id"]
                self.assertEqual((await http.put(path, headers=AUTH, json=model)).status, 200)

        async with self.server() as (gateway, http):
            async with self.worker(gateway, http, "child-1"), self.worker(gateway, http, "child-2"):
                for child in self.jobs:
                    drain = dict(model, engine=child, only_if_idle=True)
                    response = await http.post("/v1/drain", headers=AUTH, json=drain)
                    self.assertEqual((await response.json())["error"]["code"], "engine_not_idle")
                path = "/v1/workflows/" + large["id"]
                self.assertEqual((await http.delete(path, headers=AUTH, json=model)).status, 204)
                drain = dict(model, engine="child-1", only_if_idle=True)
                self.assertEqual((await http.post("/v1/drain", headers=AUTH, json=drain)).status, 200)
                self.assertEqual((await self.chat(http, headers=b, context=32000)).status, 200)

    async def test_cold_admission_prices_setup_and_queue_before_upload(self):
        def quote(jobs):
            self.client.upload_file.assert_not_called()
            preview = self.preview(jobs)
            for job, (piece,) in zip(jobs, preview["sets"], strict=True):
                self.assertIn(".myce-source.tar", job["files"])
                self.assertIn("relay.py", job["files"])
                self.assertNotIn("private request", json.dumps(job))
                if piece["machine"] == "worker":
                    piece["setup_us"] = 30_000_000
                else:
                    # Waiting briefly for the peer still beats a cold
                    # preparation on the immediately available worker.
                    piece.update(ready=False, wait_us=1_000_000, reason=dict(code="waiting_for_room"))
            return preview

        self.client.preview_replicas.side_effect = quote
        async with self.server() as (gateway, http):
            reply = await self.chat(http, messages=[{"role": "user", "content": "private request"}])
            self.assertEqual(reply.status, 503)
            self.client.preview_replicas.assert_called_once()
            job, = self.submissions
            self.assertEqual(job["allowed_machines"], ["peer"])
            self.assertEqual(self.jobs["child-1"]["state"], "queued")
            offered, = [j for j in self.client.preview_replicas.call_args.args[0] if j["allowed_machines"] == ["peer"]]
            self.assertEqual(job["placement_cost"], offered["placement_cost"])
            self.assertEqual(job["run"], offered["run"])

    async def test_missing_competition_measurement_is_not_idle_speed(self):
        def quote(jobs):
            preview = self.preview(jobs)
            for (piece,) in preview["sets"]:
                if piece["machine"] == "worker":
                    del piece["service"]
                else:
                    piece["setup_us"] = 100
            return preview

        self.client.preview_replicas.side_effect = quote
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.assertEqual(self.jobs["child-1"]["machine"], "peer")

    async def test_backlog_prices_turns_at_their_projected_occupancy(self):
        from mycelium.qualified_gateway import WaitingTurn, turn_profile

        gateway = QualifiedGateway(self.client, self.args, "caller")
        turn = turn_profile(dict(model="Chat", messages=BODY["messages"]))
        # Two turns finish together in three seconds. After that, one
        # caller costs two seconds, two simultaneous callers cost four.
        cost = dict(warm=[dict(occupancy=n, features=["chat"], first_us=1000,
                               prompt_tokens=100, low_us=n * 2_000_000, high_us=n * 2_000_000)
                          for n in (1, 2)])
        replica = SimpleNamespace(active=2, clients=["a", "b"], pending={})
        pool = SimpleNamespace(model="Chat", slots=2, route=dict(cost=cost, window=262144),
                               live=lambda: {"child": replica}, published={"child"})
        gateway.in_flight = {"a": (turn, 9), "b": (turn, 9)}
        with patch("mycelium.qualified_gateway.time") as clock:
            clock.monotonic.return_value = 10
            self.assertEqual(gateway.busy_finish([pool], turn)["high_us"], 5_000_000)
            gateway.waiting["earlier"] = WaitingTurn("Chat", 262144, turn, 1)
            self.assertEqual(gateway.busy_finish([pool], turn)["high_us"], 7_000_000)
            gateway.waiting["second"] = WaitingTurn("Chat", 262144, turn, 1)
            self.assertEqual(gateway.busy_finish([pool], turn)["high_us"], 9_000_000)
            clock.monotonic.return_value = 14
            self.assertIsNone(gateway.busy_finish([pool], turn))

            # An earlier waiter takes the free slot. The current caller
            # has half its work left at the new, two-turn rate.
            replica.active = 1
            replica.clients = ["a"]
            del gateway.waiting["second"]
            clock.monotonic.return_value = 10
            self.assertEqual(gateway.busy_finish([pool], turn)["high_us"], 6_000_000)
            # With an overdue peer only the earlier waiter has a known end.
            clock.monotonic.return_value = 14
            self.assertEqual(gateway.busy_finish([pool], turn)["high_us"], 8_000_000)

    async def test_busy_resident_beats_a_cold_load_until_the_backlog_grows(self):
        # Five seconds per turn, eight seconds to load a second copy.
        def costs(record, *args, **kwargs):
            cost = _serving_cost(record, *args, **kwargs)
            allocation = record["receipt"]["rounds"][0]["engines"][0]["launch"]["allocation"]
            load = 0 if allocation["machine"] == "peer" else 8_000_000
            cost["load_us"] = dict(low=load, median=load, high=load)
            for sample in cost["warm"]:
                sample.update(first_us=100_000, low_us=5_000_000, high_us=5_000_000)
            return cost

        started, finish, planned = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def engine(request):
            body = await request.json()
            started.set()
            await finish.wait()
            return web.json_response(dict(model=body["model"], messages=body["messages"]))

        with patch("mycelium.qualification._serving_cost", costs):
            async with self.server() as (gateway, http):
                self.assertEqual((await self.chat(http)).status, 503)
                self.assertEqual(self.jobs["child-1"]["machine"], "peer")
                self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
                async with self.worker(gateway, http, "child-1", engine=engine):
                    first = asyncio.create_task(self.chat(http))
                    await asyncio.wait_for(started.wait(), 2)
                    capacity = gateway.capacity

                    async def observe(*args):
                        result = await capacity(*args)
                        planned.set()
                        return result

                    gateway.capacity = observe
                    self.client.preview_replicas.reset_mock()
                    second = asyncio.create_task(self.chat(http, headers=dict(AUTH, Prefer="wait=5")))
                    try:
                        await asyncio.wait_for(planned.wait(), 2)
                        self.assertEqual(len(self.submissions), 1)
                        self.client.preview_replicas.assert_not_called()
                        # Five seconds of staging makes the spare slower
                        # than waiting behind the two turns already here.
                        def staging(jobs):
                            result = self.preview(jobs)
                            for (quote,) in result["sets"]:
                                quote["setup_us"] = 5_000_000
                            return result

                        self.client.preview_replicas.side_effect = staging
                        self.assertEqual((await self.chat(http)).status, 503)
                        self.assertEqual(len(self.submissions), 1)
                        self.client.preview_replicas.side_effect = self.preview
                        self.assertEqual((await self.chat(http)).status, 503)
                        self.assertEqual(self.jobs["child-2"]["machine"], "worker")
                        self.assertEqual((await self.chat(http)).status, 503)
                        self.assertEqual(len(self.submissions), 2)
                    finally:
                        finish.set()
                        replies = await asyncio.gather(first, second)
                    self.assertEqual([reply.status for reply in replies], [200, 200])

    async def test_turn_cost_compares_a_free_resident_with_a_new_load(self):
        # Two measured workloads from the serving design. The second card
        # prefills more slowly but decodes faster after a four-second load.
        def request(tokens, output):
            return dict(messages=[dict(role="user", content="x" * tokens)], max_tokens=output)

        def costs(record, *args, **kwargs):
            cost = _serving_cost(record, *args, **kwargs)
            allocation = record["receipt"]["rounds"][0]["engines"][0]["launch"]["allocation"]
            peer = allocation["machine"] == "peer"
            load = 4_000_000 if peer else 0
            cost["load_us"] = dict(low=load, median=load, high=load)
            cost["warm"] = []
            for tokens, output in [(32768, 64), (512, 1024)]:
                rate = 500 if peer else 250 if kwargs.get("competitor") else 1000
                first = tokens * 1_000_000 // rate
                decode = output * 1_000_000 // (50 if peer else 20)
                cost["warm"].append(dict(occupancy=1, features=["chat"], first_us=first, decode_us=decode,
                                         low_us=first + decode, high_us=first + decode, prompt_tokens=tokens,
                                         input_bytes=prompt_bytes(request(tokens, output)), output_tokens=output))
            return cost

        wait = 0

        def preview(jobs):
            result = self.preview(jobs)
            for (piece,) in result["sets"]:
                if piece["machine"] == "peer":
                    piece.update(wait_us=wait, ready=wait == 0)
            return result

        self.client.preview_replicas.side_effect = preview
        long, short = request(32768, 64), request(512, 1024)
        with patch("mycelium.qualification._serving_cost", costs):
            async with self.server() as (gateway, http):
                self.assertEqual((await self.chat(http, **long)).status, 503)
                self.assertEqual(self.jobs["child-1"]["machine"], "worker")
                self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
                async with self.worker(gateway, http, "child-1"):
                    self.assertEqual((await self.chat(http, **long)).status, 200)
                    for wait in (30_000_000, None):
                        self.assertEqual((await self.chat(http, **short)).status, 200)
                    wait = 0
                    row, = await self.status(http)
                    pin = dict(AUTH, **{"X-Mycelium-Resident-Only": row["resident_allocation"]})
                    self.assertEqual((await self.chat(http, headers=pin, **short)).status, 200)
                    self.assertEqual(len(self.submissions), 1)
                    # A competing grant can take the spare after the quote.
                    self.client.submit.side_effect = ModelNotLoadedError(APIError(409, '{"code":"model_not_loaded"}'),
                                                                        "occupied")
                    # A CPU grant between turns slows prefill. The spare now
                    # wins at 71s versus 134s, even though solo took only 36s.
                    before = self.client.submit.call_count
                    self.machines[0]["running"].append(dict(Ref=dict(id="cpu", attempt=1)))
                    self.assertEqual((await self.chat(http, **long)).status, 200)
                    self.assertEqual(self.client.submit.call_count, before + 1)
                    self.machines[0]["running"].pop()
                    self.assertEqual((await self.chat(http, **long)).status, 200)
                    self.assertEqual(self.client.submit.call_count, before + 1)
                    fallback = await self.chat(http, **short)
                    self.assertEqual(fallback.status, 200)
                    self.assertEqual(fallback.headers["X-Mycelium-Recipe"], self.fixture.wide)
                    self.client.submit.side_effect = self.submit
                    started = asyncio.Event()
                    spawn = gateway.spawn

                    def launch(*args, **kwargs):
                        load, task = spawn(*args, **kwargs)
                        task.add_done_callback(lambda _: started.set())
                        return load, task

                    gateway.spawn = launch
                    waiting = asyncio.create_task(self.chat(http, headers=dict(AUTH, Prefer="wait=5"), **short))
                    await asyncio.wait_for(started.wait(), 2)
                    self.assertEqual(self.jobs["child-2"]["machine"], "peer")
                    self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
                    # A capped reply tells us nothing about natural length.
                    # An uncapped four-token answer favors fast prefill on
                    # the next request, even with a 1024-token budget.
                    replies = iter([("length", 1024), ("stop", 4)])

                    async def peer(request):
                        self.assertEqual((await request.json())["max_tokens"], 1024)
                        reason, count = next(replies, ("stop", 4))
                        return web.json_response(dict(model="Chat", choices=[dict(finish_reason=reason)],
                                                      usage=dict(completion_tokens=count)))

                    async with self.worker(gateway, http, "child-2", engine=peer):
                        self.assertEqual((await waiting).headers["X-Mycelium-Recipe"], self.fixture.peer)
                        for data, recipe in ((short, self.fixture.peer), (long, self.fixture.wide),
                                             (short, self.fixture.wide)):
                            response = await self.chat(http, **data)
                            self.assertEqual(response.headers["X-Mycelium-Recipe"], recipe)
                    self.assertEqual(len(self.submissions), 2)

    async def test_unstarted_load_moves_to_a_newly_available_card_unless_original_started(self):
        for racing in (True, False):
            with self.subTest(racing=racing):
                for machine in self.machines:
                    machine["sample"]["free_cpus"] = 0
                async with self.server() as (gateway, http):
                    self.assertEqual((await self.chat(http)).status, 503)
                    original = "child-" + str(len(self.submissions))
                    self.assertEqual(self.jobs[original]["state"], "queued")
                    peer = next(m for m in self.machines if m["id"] != self.jobs[original]["machine"])
                    peer["sample"]["free_cpus"] = 2

                    def withdraw(child):
                        self.assertEqual(child, original)
                        if racing:
                            self.run_job(original)
                        return self.withdraw(child)

                    self.client.withdraw_replica.side_effect = withdraw
                    self.assertEqual((await self.chat(http)).status, 503)
                    self.client.withdraw_replica.assert_called_with(original)
                    self.client.withdraw_replica.side_effect = self.withdraw
                    candidate = "child-" + str(len(self.submissions))
                    self.assertEqual(self.jobs[candidate]["machine"], peer["id"])
                    winner, loser = (original, candidate) if racing else (candidate, original)
                    self.assertEqual(self.jobs[loser]["state"], "cancelled")
                    self.assertEqual((await self.launch(gateway, http, winner)).status, 204)
                    async with self.worker(gateway, http, winner):
                        self.assertEqual((await self.chat(http)).status, 200)
                    await next(pool for pool in gateway.pools() if winner in pool.published).retire(winner)

    async def test_waiting_turn_moves_when_capacity_returns_without_a_second_request(self):
        self.args.idle_seconds = 1  # also sets the maintenance interval
        for machine in self.machines:
            machine["sample"]["free_cpus"] = 0
        async with self.server() as (gateway, http):
            published = asyncio.Queue()
            original = gateway.publish_load

            async def publish(load, pool, key):
                await original(load, pool, key)
                published.put_nowait(next(iter(pool.published)))

            gateway.publish_load = publish
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            headers = dict(AUTH, Prefer="wait=8", **{WORKFLOW_HEADER: scope["id"]})
            turn = asyncio.create_task(self.chat(http, headers=headers))
            try:
                first = await asyncio.wait_for(published.get(), 2)
                self.assertEqual(self.jobs[first]["state"], "queued")
                spare = next(m for m in self.machines if m["id"] != self.jobs[first]["machine"])
                spare["sample"]["free_cpus"] = 2
                second = await asyncio.wait_for(published.get(), 3)
                self.assertEqual(self.jobs[first]["state"], "cancelled")
                self.assertEqual(self.jobs[second]["machine"], spare["id"])
                self.assertEqual((await self.launch(gateway, http, second)).status, 204)
                async with self.worker(gateway, http, second):
                    response = await asyncio.wait_for(turn, 2)
                    self.assertEqual(response.status, 200)
                    self.assertEqual((await response.json())["messages"], BODY["messages"])
                self.assertEqual(len(self.submissions), 2)
            finally:
                turn.cancel()
                await asyncio.gather(turn, return_exceptions=True)

    async def test_requeued_grant_can_use_spare_without_withdrawing_previous_attempt(self):
        async with self.server() as (gateway, http):
            self.assertEqual((await self.chat(http)).status, 503)
            self.jobs["child-1"]["state"] = "queued"
            self.machines[0]["running"].clear()
            self.machines[0]["sample"]["free_cpus"] = 0
            self.assertEqual((await self.chat(http)).status, 503)
            self.client.withdraw_replica.assert_not_called()
            self.assertEqual(self.jobs["child-1"]["state"], "queued")
            self.assertEqual(self.jobs["child-2"]["machine"], "peer")
            self.assertEqual((await self.launch(gateway, http, "child-2")).status, 204)
            async with self.worker(gateway, http, "child-2"):
                self.assertEqual((await self.chat(http)).status, 200)

    async def test_workflow_joins_chat_before_publication(self):
        staged = asyncio.Event()
        proceed = threading.Event()
        loop = asyncio.get_running_loop()

        def upload(*args, **kwargs):
            loop.call_soon_threadsafe(staged.set)
            if not proceed.wait(3):
                raise RuntimeError("test staging gate timed out")
            return self.upload(*args, **kwargs)

        self.client.upload_file.side_effect = upload
        async with self.server() as (gateway, http):
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            turn = asyncio.create_task(self.chat(http))
            try:
                await asyncio.wait_for(staged.wait(), 2)
                self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
            finally:
                proceed.set()
            self.assertEqual((await turn).status, 503)
            self.assertEqual(len(self.submissions), 1)
            self.assertEqual((await self.launch(gateway, http, "child-1")).status, 204)
            async with self.worker(gateway, http, "child-1"):
                drain = dict(model="Chat", engine="child-1", only_if_idle=True)
                response = await http.post("/v1/drain", headers=AUTH, json=drain)
                self.assertEqual((await response.json())["error"]["code"], "engine_not_idle")
                self.assertEqual((await self.chat(http, headers=scoped)).status, 200)

    async def test_workflow_load_outlives_disconnected_turn_and_uses_one_queue_key(self):
        staged = asyncio.Event()
        proceed = threading.Event()
        loop = asyncio.get_running_loop()

        def upload(*args, **kwargs):
            loop.call_soon_threadsafe(staged.set)
            if not proceed.wait(3):
                raise RuntimeError("test staging gate timed out")
            return self.upload(*args, **kwargs)

        self.client.upload_file.side_effect = upload
        self.machines[0]["sample"]["free_cpus"] = self.machines[1]["sample"]["free_cpus"] = 0
        async with self.server() as (gateway, http):
            scope = await (await http.post("/v1/workflows", json={"model": "Chat"}, headers=AUTH)).json()
            scoped = dict(AUTH, **{WORKFLOW_HEADER: scope["id"]})
            turn = asyncio.create_task(self.chat(http, headers=scoped))
            try:
                await asyncio.wait_for(staged.wait(), 2)
                turn.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await turn
                self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
                self.assertEqual(self.submissions, [])
                _, loading = next(iter(gateway.pending.values()))
                proceed.set()
                await asyncio.wait_for(loading, 2)
            finally:
                proceed.set()
            self.assertEqual(len(self.submissions), 1)
            self.assertEqual(self.jobs["child-1"]["state"], "queued")
            self.assertEqual((await self.chat(http, headers=scoped)).status, 503)
            self.assertEqual(len(self.submissions), 1)
            self.assertEqual((await http.delete("/v1/workflows/" + scope["id"], json={"model": "Chat"},
                                                headers=AUTH)).status, 204)
            await gateway.pools()[0].expire_idle()
            self.assertEqual(self.jobs["child-1"]["state"], "cancelled")
