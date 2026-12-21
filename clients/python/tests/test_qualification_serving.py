"""Select and stage from sealed qualification grids without GPU or queue access."""
from copy import deepcopy
import importlib.util
from types import SimpleNamespace
import unittest
from unittest.mock import patch

if not importlib.util.find_spec("aiohttp"):
    raise unittest.SkipTest("install the serving extra")

import test_serving
from mycelium.client import Client, _normalize
from mycelium.gguf import Refusal
from mycelium.qualification import digest, sidecar_command
from mycelium.qualification_run import _aggregate, _stage
from mycelium.qualified_gateway import resident_choice, turn_profile


class ApprovedServingTests(unittest.TestCase):
    def setUp(self):
        self.fixture = test_serving.QualificationTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.store = self.fixture.store
        self.client = self.fixture.client
        self.fixture.candidate.update(slots=2)
        self.fixture.candidate["flags"].update({"cont-batching": True, "kv-unified-per-slot": 272000})
        grid = self.fixture.manifest["workloads"]
        grid.update(tools=dict(grid["short"]), reasoning=dict(grid["middle"]), sampling=dict(grid["short"]))
        original_plan = self.fixture.plan

        def agent_plan():
            plan = original_plan()
            for case in plan["suite"]["tools"]:
                case.update(tools=[dict(type="function", function=dict(name="lookup"))],
                            finish="tool_calls", expected=dict(name="lookup", arguments={}))
            for case in plan["suite"]["reasoning"]:
                case.update(reasoning_effort="high")
            for case in plan["suite"]["sampling"]:
                case.update(temperature=1)
            self.fixture.manifest["suite"] = digest(plan["suite"])
            return plan

        self.agent_plan = agent_plan

        def wide_plan():
            plan = agent_plan()
            plan["policy"]["limits"]["combined_bytes"] = 2 << 30
            self.fixture.manifest["policy"] = digest(plan["policy"])
            return plan

        def slower_shared_turns(manifest, candidate, hardware, policy, rounds):
            for row in rounds:
                for batch in row["batches"]:
                    if row["competitor"] and batch["mode"] == "warm":
                        batch["elapsed_us"] = 120
                        for turn in batch["turns"]:
                            turn.update(elapsed_us=120, decode_us=110)
                        continue
                    if (batch["mode"] == "warm" and batch["occupancy"] == 2
                            and batch["turns"][0]["prompt_tokens"] > 1024):
                        batch["elapsed_us"] = 90
                        for turn in batch["turns"]:
                            turn.update(elapsed_us=90, decode_us=80)
            return _aggregate(manifest, candidate, hardware, policy, rounds)

        with patch.object(self.fixture, "plan", wide_plan), patch(
                "mycelium.qualification_run._aggregate", slower_shared_turns):
            self.wide = self.fixture.grid_recipe("wide", peak_bytes=2 << 30)
        self.fixture.candidate.update(slots=1, draft=None)
        del self.fixture.files["draft/Draft-BF16.gguf"]
        self.fixture.job_id = "narrow-eval"

        def slower_cold_load(manifest, candidate, hardware, policy, rounds):
            for row in rounds:
                row["load_us"] = 850
            return _aggregate(manifest, candidate, hardware, policy, rounds)

        with patch("mycelium.qualification_run._aggregate", slower_cold_load):
            self.narrow = self.fixture.grid_recipe("narrow")
        self.fixture.job_id = "peer-eval"
        with patch.object(self.fixture, "plan", agent_plan):
            self.peer = self.fixture.grid_recipe("peer", machine="peer")
        self.classes = {("host", ("card",)): self.fixture.hardware}
        self.machines = self.client.status.return_value["machines"]
        self.machines[0].update(lending=True, sample=dict(free_cpus=2, pools=[
            dict(pool="ram", free_bytes=4 << 30, capacity_bytes=64 << 30, interactive_reserve_bytes=1 << 30)
        ]))
        self.machines.append(dict(deepcopy(self.machines[0]), id="peer"))
        devices = self.machines[0]["inventory"]["devices"]
        devices.append(dict(devices[0], id="cuda:1", fingerprint="spare"))
        self.classes[("host", ("spare",))] = self.fixture.hardware
        self.store.approve_all("team", [self.narrow, self.wide, self.peer], self.store.generation)

    def select(self, **kwargs):
        request = dict(scope="team", model="Chat", context=262144, classes=self.classes, project="fixture")
        return self.store.serving_routes(**dict(request, **kwargs))

    def assert_refused(self, code, **kwargs):
        with self.assertRaises(Refusal) as caught:
            self.select(**kwargs)
        self.assertEqual(caught.exception.details["code"], code)
        return caught.exception.details

    def test_wrong_local_artifact_stays_local_before_any_claim(self):
        wide, _ = self.select()
        manifest = self.store.read(wide["recipe"])["manifest"]
        candidate, = manifest["candidates"]
        path = self.fixture.root / "unrelated"
        path.write_text("wrong local file")
        paths = {sha: path for sha in wide["artifacts"].values()}
        client = Client("http://127.0.0.1", token="fixture")
        plan = dict(project="fixture", key=path, artifacts=paths)
        with patch.object(self.client, "upload_file", client.upload_file), patch.object(
                client, "_call", side_effect=AssertionError("claimed unverified bytes")):
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                self.store.stage_serving_artifacts(wide, paths)
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                _stage(client, plan, manifest, candidate)

    def test_first_report_grace_excludes_only_the_recovering_worker(self):
        wide, _ = self.select()
        worker = self.machines[0]
        worker.update(fresh=False, silent=False)
        self.assertEqual([r["recipe"] for r in self.select()], [self.peer])
        self.assert_refused("attempt_proof_pending", allowed_machines={"worker"})
        self.assert_refused("attempt_proof_pending", expected=wide)
        worker["disabled"] = "maintenance"
        self.assert_refused("stale_qualification", expected=wide)
        worker.update(disabled="", silent=True)
        self.assert_refused("stale_qualification", expected=wide)
        worker["silent"] = False
        self.store.revoke(self.wide)
        self.assert_refused("stale_qualification", expected=wide)

    def test_rank_stage_and_pin_qualified_candidate(self):
        self.client.status.reset_mock()
        wide, peer = self.select()
        self.client.status.assert_called_once_with(sections="machines")
        self.assertEqual([(r["machine"], r["device"], r["recipe"]) for r in (wide, peer)],
                         [("worker", "cuda:0", self.wide), ("peer", "cuda:0", self.peer)])
        record = self.store.read(self.wide)
        candidate, = record["manifest"]["candidates"]
        sidecar, = wide["job"]["run"]["sidecars"]
        self.assertEqual(sidecar["command"], sidecar_command(record["manifest"], candidate, backend="cuda"))
        self.assertEqual(wide["target"], digest(record["manifest"]["target"]))
        self.assertEqual(wide["window"], 272000)
        self.assertEqual(wide["cost"]["load_us"]["median"], 150)
        self.assertEqual(wide["cost"]["prefill_us"]["median"], 10)
        self.assertEqual(wide["cost"]["decode_us"]["median"], 20)
        self.assertGreaterEqual(wide["cost"]["prompt_tokens"]["median"], 262144)
        self.assertEqual(self.select(concurrency=2)[0]["cost"]["occupancy"], 2)
        job = _normalize(wide["job"])
        self.assertEqual(job["class"], "interactive")
        self.assertTrue(job["exclusive_device"] and job["prepare_source"] and job["preemptible"])
        self.assertEqual(job["allowed_machines"], ["worker"])
        self.assertEqual(job["needs"]["gpu"], {"devices": ["cuda:0"]})
        self.assertEqual(job["needs"]["min_host_memory_gb"], 2)
        self.assertEqual(job["needs"]["min_device_memory_gb"], 0)
        self.assertEqual(job["disk"]["min_scratch_bytes"], 5)

        paths = {sha: sha for sha in wide["artifacts"].values()}
        with self.assertRaisesRegex(ValueError, "missing local qualified artifact"):
            self.store.stage_serving_artifacts(wide, {})
        self.client.upload_file.assert_not_called()
        self.client.upload_file.side_effect = lambda sha, **_: dict(sha256=sha, size_bytes=100)
        staged = self.store.stage_serving_artifacts(wide, paths)
        self.assertEqual({name: ref["sha256"] for name, ref in staged["files"].items()}, wide["artifacts"])
        self.assertEqual(staged["files"][".myce-source.tar"]["sha256"], candidate["engine"]["environment"])
        self.assertIn("draft/Draft-BF16.gguf", staged["files"])
        self.assertEqual(len([name for name in staged["files"] if name.startswith("target/")]), 3)
        self.assertNotIn("relay.key", staged["files"])
        self.assertEqual(self.select(expected=wide), [wide])
        draft = wide["artifacts"]["draft/Draft-BF16.gguf"]
        self.client.upload_file.assert_called_with(paths[draft], project="fixture", class_="interactive",
                                                   expected_sha256=draft)
        self.client.upload_file.side_effect = None
        self.client.upload_file.return_value = dict(sha256=digest("replacement"), size_bytes=100)
        with self.assertRaisesRegex(ValueError, "sha256"):
            self.store.stage_serving_artifacts(wide, paths)
        self.client.submit.assert_not_called()

    def test_revocation_during_first_upload_stops_remaining_artifacts(self):
        wide, _ = self.select()
        paths = {sha: sha for sha in wide["artifacts"].values()}

        def withdraw(sha, **_):
            self.store.revoke(wide["recipe"])
            return dict(sha256=sha, size_bytes=100)

        self.client.upload_file.side_effect = withdraw
        with self.assertRaises(Refusal) as caught:
            self.store.stage_serving_artifacts(wide, paths)
        self.assertEqual(caught.exception.details["code"], "stale_qualification")
        self.client.upload_file.assert_called_once()

    def test_only_its_own_withdrawal_invalidates_a_route(self):
        wide, _ = self.select()
        store, stale = self.store, self.store.generation
        paths = {sha: sha for sha in wide["artifacts"].values()}
        status = {"machines": self.machines}

        def trial(name):
            self.fixture.job_id = name + "-eval"
            recipe = self.fixture.grid_recipe(name)
            self.client.status.return_value = status
            return recipe

        dormant = trial("dormant")
        changes = dict(
            trial=lambda: trial("unapproved"),
            other_scope=lambda: store.approve("other", dormant, store.generation),
            sibling=lambda: store.approve("team", dormant, store.generation),
            sibling_withdrawn=lambda: store.revoke(dormant),
            failed_trial=lambda: store.failed_recheck("unrelated", "cuda:0"),
        )
        for name, change in changes.items():
            with self.subTest(change=name):
                before = store.generation

                def during_snapshot(**_):
                    self.client.status.side_effect = None
                    change()
                    return status

                # The change lands inside the recheck, after its first read.
                self.client.status.side_effect = during_snapshot
                current, = self.select(expected=wide)
                self.assertGreater(store.generation, before)
                self.assertEqual((current["recipe"], current["job"]), (wide["recipe"], wide["job"]))
                self.client.upload_file.side_effect = lambda sha, **_: dict(sha256=sha, size_bytes=100)
                store.stage_serving_artifacts(wide, paths)
        # Index writers still compare the whole store.
        with self.assertRaisesRegex(ValueError, "stale"):
            store.approve("other", self.wide, stale)
        store.approve("other", self.wide, store.generation)

        store.revoke(self.wide)
        with self.assertRaisesRegex(ValueError, "revoked"):
            store.approve("team", self.wide, store.generation)
        fresh = trial("fresh")
        store.approve("team", fresh, store.generation)
        self.assertIn(fresh, {route["recipe"] for route in self.select(context=1024)})
        self.assertFalse(store.approved(wide))
        self.assert_refused("stale_qualification", expected=wide)
        with self.assertRaises(Refusal):
            store.stage_serving_artifacts(wide, paths)

    def test_resident_cost_uses_turn_size_and_post_admission_occupancy(self):
        wide_route, peer_route = self.select()
        wide = (SimpleNamespace(route=wide_route), "worker", SimpleNamespace(active=0))
        peer = (SimpleNamespace(route=peer_route), "peer", SimpleNamespace(active=0))
        # Equally fast solo turns stay with their workflow. Only a second
        # large request on the wide replica incurred the measured slowdown.
        def choose(content):
            turn = turn_profile(dict(messages=[dict(role="user", content=content)], max_tokens=32))
            return resident_choice([peer, wide], turn, "worker")

        large = "word " * 8192
        self.assertIs(choose(large), wide)
        wide[2].active = 1
        self.assertIs(choose(large), peer)
        self.assertIs(choose("short"), wide)

    def test_estimate_between_prompt_sizes_uses_only_matching_measurements(self):
        from mycelium.performance import TurnProfile

        def sample(size, first, **options):
            return dict(dict(input_bytes=size, prompt_tokens=size // 4, output_tokens=100,
                             occupancy=2, features=["chat"], first_us=first, decode_us=1000,
                             low_us=first + 900, high_us=first + 1100), **options)

        small = sample(512, 100)
        large = sample(32768, 900)
        mid = (512 + 32768) // 2
        cost = dict(warm=[small, large, sample(mid, 1, occupancy=1)])

        def estimate(size, limit=25):
            return TurnProfile(frozenset({"chat"}), size, limit).timing(cost, 2)

        self.assertEqual(estimate(mid), dict(first_us=500, low_us=650, high_us=850))
        self.assertEqual(estimate(mid, None), dict(first_us=500, low_us=1400, high_us=1600))
        self.assertEqual(estimate(mid, 1000), estimate(mid, None))
        self.assertEqual(estimate(128), estimate(512))
        self.assertEqual(estimate(50000), estimate(32768))
        self.assertEqual(estimate(mid, 1)["low_us"], 500)
        # A schema probe with almost the same bytes can have a much
        # longer reply. It must not displace two comparable chat probes.
        schema = sample(mid, 5000, features=["chat", "schema"], output_tokens=514)
        cost["warm"].append(schema)
        for extras in ([], ["stream"]):
            small["features"] = large["features"] = ["chat", *extras]
            schema["features"] = ["chat", *extras, "schema"]
            self.assertEqual(estimate(mid), dict(first_us=500, low_us=650, high_us=850))
            self.assertEqual(estimate(mid, None)["low_us"], 1400)
            self.assertLess(estimate(mid + 1)["high_us"], 851)
        cost["warm"].pop()
        small["features"] = ["chat"]
        # A change in the measured feature mix can account for a timing gap.
        large["features"] = ["chat", "tools"]
        self.assertEqual(estimate(mid), estimate(32768))

    def test_long_agent_turn_keeps_tool_decode_and_prices_the_longer_prefill(self):
        from mycelium.performance import TurnProfile

        # This engine proved tool use on short prompts and long context on
        # retrieval. Include first-event delay exactly once, keep the tool's
        # output distribution and ignore the much faster single-user rate.
        features = frozenset({"chat", "tools", "reasoning-high"})
        tool = dict(features=sorted(features), occupancy=2, prompt_tokens=200, input_bytes=600,
                    output_tokens=80, prefill_us=100, first_us=120, decode_us=800,
                    low_us=900, median_us=920, high_us=940)
        long = dict(tool, features=["chat", "schema"], prompt_tokens=200000, input_bytes=600000,
                    output_tokens=512, prefill_us=100000, first_us=120000, decode_us=50000,
                    low_us=150000, median_us=170000, high_us=180000)
        cost = dict(warm=[tool, long, dict(long, occupancy=1, prefill_us=30000)])
        turn = TurnProfile(features, 600000, 40)
        self.assertEqual(turn.timing(cost, 2),
                         dict(first_us=100020, low_us=100400, median_us=100420, high_us=100440, tokens=40))
        self.assertEqual(TurnProfile(features, 300300, None).timing(cost, 2)["median_us"], 50870)
        self.assertFalse(TurnProfile(features | {"schema"}, 600000, 40).fits(cost))

    def test_availability_drift_and_generation(self):
        wide, _ = self.select()
        for field in ("slots", "window"):
            self.assert_refused("stale_qualification", expected={**wide, field: wide[field] + 1})
        worker = self.machines[0]
        pool = worker["sample"]["pools"][0]
        pool["free_bytes"] = 2 << 30
        routes = self.select()
        self.assertEqual({route["recipe"] for route in routes}, {self.narrow, self.peer})
        self.assertEqual(routes[0]["recipe"], self.peer)
        self.assertGreater(routes[1]["cost"]["estimate_us"], routes[0]["cost"]["estimate_us"])
        self.assertFalse(self.select(expected=wide)[0]["availability"]["ready"])
        worker["running"] = [{"Devices": ["cuda:0"]}]
        self.assertEqual(self.select()[0]["recipe"], self.peer)
        busy, = self.select(allowed_machines={"worker"})
        self.assertEqual(busy["availability"]["reason"], "device already holds an attempt")
        worker["devices_off"] = {"cuda:0": "maintenance"}
        self.assertIn("off", self.select(expected=wide)[0]["availability"]["reason"])

        self.assert_refused("model_not_found", model="chat")
        self.assert_refused("model_not_found", scope="other")
        self.assertEqual(self.assert_refused("no_qualified_recipe", context=272001)["max_context"], 272000)
        self.assert_refused("no_qualified_recipe", concurrency=3)
        self.assert_refused("model_not_loaded", allowed_machines=set())
        self.assert_refused("model_not_loaded", classes={("host", ("card",)): dict(self.fixture.hardware, driver="drift")})
        worker["inventory"]["devices"][0]["fingerprint"] = "drift"
        self.assert_refused("stale_qualification", expected=wide)
        self.assertEqual([r["recipe"] for r in self.select()], [self.peer])
        worker["inventory"]["devices"][0]["fingerprint"] = "card"
        status = self.client.status.return_value

        def revoke_during_snapshot(**_):
            self.store.revoke(self.wide)
            return status

        with patch.object(self.client.status, "side_effect", revoke_during_snapshot):
            self.assert_refused("stale_qualification", expected=wide)
        self.assert_refused("stale_qualification", expected=wide)
        self.assertEqual({route["recipe"] for route in self.select()}, {self.narrow, self.peer})
