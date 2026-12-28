"""The whole tuning loop on a disposable queue with a fake engine, and its decisions."""
from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

if os.name != "posix":
    raise unittest.SkipTest("the qualification store requires POSIX locks")

from mycelium import bench, engine_pool
from mycelium.client import APIError, Client
from mycelium.tuning import RECENT_DAYS, Tuner, next_change, blank, regular_use, trial_job, verdict

DAY = 86400
FIXTURES = Path(__file__).parent / "fixtures"
SOURCE = Path(engine_pool.__file__).parent
LAUNCH = """set -eu
mkdir engine
cp fake_llama.py engine/llama-server
cp fake_llama.py engine/llama-fit-params
chmod +x engine/llama-server engine/llama-fit-params
exec python3 engine_pool.py --window 8192 --parallel 2 -- engine/llama-server -m none --alias demo-engine \\
  --port "$MYCE_SIDECAR_PORT" --api-key-file relay.key --batch-size 2048 --ubatch-size 512
"""


def used_daily(clock, days=3):
    tuner = SimpleNamespace(clock=None)
    usage = {}
    for ago in reversed(range(days)):
        tuner.clock = lambda: clock() - ago * DAY
        for _ in range(4):
            Tuner.observe(tuner, usage, 6000)
    return usage


def report(before, after, stopped=None):
    runs = [dict(arm=arm, settings={}, total_ms=sum(times), phases=[
        dict(width=w, elapsed_ms=t) for w, t in zip((1, 2), times)])
        for arm, rows in (("incumbent", before), ("candidate", after)) for times in rows]
    return dict(runs=runs, stopped=stopped)


class DecisionTests(unittest.TestCase):
    def test_benchmark_reports_when_minimum_prompt_does_not_fit(self):
        engine = Mock(window=256)
        # Bound the reproduction even if the benchmark keeps tokenizing
        # the same minimum prompt.
        engine.tokens.side_effect = [80] * 32
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "report.json"
            with patch.object(bench, "Engine", return_value=engine), \
                    patch.object(bench, "Path", return_value=output), \
                    patch.object(bench.signal, "signal"):
                bench.main(dict(prompt_bytes=1024, incumbent={}))
            result = json.loads(output.read_bytes())
        self.assertEqual(verdict(result), ("invalid", "incumbent_context_too_small"))
        self.assertEqual(result["runs"], [])
        engine.stop.assert_called_once()

    def test_only_a_clear_and_correct_win_counts(self):
        self.assertEqual(verdict(report([(10, 20), (11, 21)], [(8, 15), (9, 16)]))[0], "won")
        self.assertEqual(verdict(report([(10, 20), (14, 24)], [(8, 15), (12, 20)])), ("lost", "not_clearly_faster"))
        # Timing noise at an unchanged width must not hide a real win.
        self.assertEqual(verdict(report([(1000, 2027), (1010, 2007)], [(1012, 1610), (1011, 1527)]))[0], "won")
        # A faster burst may not cost a lone turn.
        self.assertEqual(verdict(report([(10, 40), (11, 41)], [(20, 15), (21, 16)])), ("lost", "slower_at_1"))
        self.assertEqual(verdict(report([(10, 20)], [], "candidate_wrong")), ("lost", "candidate_wrong"))
        self.assertEqual(verdict(report([], [], "incumbent_wrong"))[0], "invalid")

    def test_occasional_models_are_never_tuned(self):
        def clock():
            return 1_800_000_000
        self.assertIsNone(regular_use([used_daily(clock, 1)], clock))
        self.assertIsNone(regular_use([used_daily(clock, 2)], clock))
        self.assertEqual(regular_use([used_daily(clock, 3)], clock), (72000, 4096))
        # Two backends of one model count as one use. Old use expires.
        halves = used_daily(clock, 3)
        first = {day: halves.pop(day) for day in list(halves)[:1]}
        self.assertIsNotNone(regular_use([halves, first], clock))
        self.assertIsNone(regular_use([used_daily(clock)], lambda: clock() + RECENT_DAYS * DAY))

    def test_search_repeats_a_win_and_never_reopens_a_pair(self):
        entry = blank()

        def add(change, outcome, day="1", reason="candidate_wrong"):
            entry["trials"].append({"workload": 1, "from": dict(entry["steps"]), "to": change,
                                    "outcome": outcome, "reason": reason, "day": day, "knobs": ["parallel", "ubatch"]})
        self.assertEqual(next_change(entry, 1, "1"), ("parallel", {"parallel": 1}))
        add({"parallel": 1}, "won")
        self.assertEqual(next_change(entry, 1, "1"), ("parallel", {"parallel": 1}))
        add({"parallel": 1}, "lost")
        self.assertEqual(next_change(entry, 1, "1"), ("parallel", {"parallel": -1}))
        add({"parallel": -1}, "invalid")
        self.assertIsNone(next_change(entry, 1, "1"))
        self.assertEqual(next_change(entry, 1, "2"), ("parallel", {"parallel": -1}))
        add({"parallel": -1}, "won")
        add({"parallel": -1}, "won")
        entry["steps"] = {"parallel": -1}
        self.assertEqual(next_change(entry, 1, "2"), ("parallel", {"parallel": -2}))
        add({"parallel": -2}, "lost")
        add({"parallel": -1, "ubatch": 1}, "lost")
        add({"parallel": -1, "ubatch": -1}, "lost")
        self.assertIsNone(next_change(entry, 1, "2"))
        # Noise can make a faster setting look slower once, so a loss on time is repeated too.
        for lost in ("slower", "not_clearly_faster", "slower_at_1"):
            entry = blank()
            for outcome, reason, after in (("lost", lost, 1), ("won", "faster", 1), ("lost", lost, -1)):
                add({"parallel": 1}, outcome, reason=reason)
                self.assertEqual(next_change(entry, 1, "1"), ("parallel", {"parallel": after}))
        # Another typical size is another question.
        self.assertIsNotNone(next_change(entry, 2, "2"))

    def test_launcher_applies_steps_to_its_own_flags(self):
        flags = ["-m", "x", "-ub", "512", "-md", "draft", "--batch-size", "512"]
        self.assertEqual(engine_pool.tune(flags, {}), (flags, dict(ubatch=512, batch=512, draft=3)))
        tuned, values = engine_pool.tune(flags, {"ubatch": 1, "draft": 1})
        self.assertEqual(values, dict(ubatch=1024, batch=1024, draft=4))
        self.assertEqual(tuned, ["-m", "x", "-ub", "1024", "-md", "draft", "--batch-size", "1024",
                                 "--spec-draft-n-max", "4"])


class Gate(socketserver.ThreadingTCPServer):
    """Holds the fake engine's turns open until the test releases them."""
    daemon_threads, request_queue_size = True, 64

    def __init__(self):
        self.measuring, self.released = threading.Event(), threading.Event()
        super().__init__(("127.0.0.1", 0), None)
        threading.Thread(target=self.serve_forever, daemon=True).start()

    def finish_request(self, *_):
        self.measuring.set()
        self.released.wait()

    def close(self):
        self.released.set()
        self.shutdown()
        self.server_close()


class LoopTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_restart_keeps_unconfirmed_submission_until_cancelled(self):
        client = Mock(url="test")
        client.status.return_value = {"machines": [{"id": "one", "fresh": True}]}
        trial = dict(key="lost-reply", job=None, identity="route", project="fixture",
                     machine="one", workload=4096, **{"from": {}})
        tuner = Tuner(client, lambda: [], self.root)
        tuner.change(lambda state: state["pending"].update(slot=trial))

        client.cancel_submission.side_effect = [
            APIError(503, '{"code":"queue_stopping"}'), {"will_not_run": True},
        ]
        restarted = Tuner(client, lambda: [], self.root)
        with self.assertRaises(APIError):
            restarted.step()
        self.assertEqual(restarted.read()["pending"], {"slot": trial})
        client.submit.assert_not_called()

        restarted.step()
        self.assertEqual(restarted.read()["pending"], {})
        self.assertEqual([call.args for call in client.cancel_submission.call_args_list],
                         [("fixture", "lost-reply")] * 2)

    def test_cancel_error_does_not_block_other_devices(self):
        client = Mock(url="test")
        client.status.return_value = {"machines": [
            {"id": "one", "fresh": True}, {"id": "two", "fresh": True},
        ]}
        client.get.return_value = {"id": "finished", "state": "failed"}
        stale = dict(key="lost-reply", job=None, identity="old", project="fixture",
                     machine="one", workload=4096, **{"from": {}})
        finished = dict(job="finished", identity="current", machine="two", workload=4096,
                        model="fixture", device="device", **{"from": {}, "to": {"ubatch": 1}})
        tuner = Tuner(client, lambda: [], self.root)
        tuner.change(lambda state: state["pending"].update(first=stale, second=finished))
        client.cancel_submission.side_effect = TimeoutError("the reply was lost")

        with patch.object(tuner, "wanted", return_value={"second": [
            {"identity": "current", "workload": 4096, "machine": "two"},
        ]}), patch.object(tuner, "submit"), self.assertRaises(TimeoutError):
            tuner.step()

        self.assertNotIn("second", tuner.read()["pending"])
        self.assertEqual(tuner.read()["engines"]["current"]["trials"][0]["job"], "finished")

    def test_changed_driver_discards_the_waiting_trial_and_its_settings(self):
        device = dict(id="fake:0", selector="0", platform="fake", fingerprint="driver 1", memory_bytes=8 << 30)
        inventory = dict(kind={}, fingerprint="host 1", ram_bytes=8 << 30, devices=[device])
        machine = dict(id="one", fresh=True, lending=True, inventory=inventory)
        client = Mock(url="test")
        client.status.side_effect = lambda **_: dict(machines=[deepcopy(machine)])
        client.upload_file.return_value = dict(sha256="0" * 64, size_bytes=1)
        client.submit.side_effect = [dict(id="first"), dict(id="second")]
        client.get.return_value = dict(id="first", state="queued")
        job = dict(name="chat", project="fixture", files={}, needs=dict(platform=["fake"], memory_gb=6), run=dict(
            sidecars=[dict(name="engine", command=["engine"], readiness=dict(path="/health"))]))
        pool = SimpleNamespace(model="demo", job=job, state=SimpleNamespace(usage=used_daily(time.time)))
        tuner = Tuner(client, lambda: [pool], self.root)
        tuner.step()
        tuner.step()
        client.submit.assert_called_once()
        spec = client.submit.call_args.args[0]
        self.assertEqual((spec["job_priority"], spec["preemptible"], spec["replica_spare"], spec["exclusive_device"]), ("low", True, True, True))
        engine, = [t["identity"] for t in tuner.read()["pending"].values()]
        tuner.change(lambda state: state["engines"].update({engine: dict(blank(), steps={"ubatch": 1})}))
        self.assertIn("ENGINE_SETTINGS", str(tuner.configure(job, job)))
        device["fingerprint"] = "driver 2"
        client.cancel_submission.side_effect = [
            APIError(503, '{"code":"queue_stopping"}'), {"will_not_run": True},
        ]
        with self.assertRaises(APIError):
            Tuner(client, lambda: [pool], self.root).step()
        client.submit.assert_called_once()
        retained, = tuner.read()["pending"].values()
        self.assertEqual(retained["job"], "first")

        # The old driver's settings stop applying, and its trial can't be counted.
        client.get.return_value = dict(id="first", state="succeeded")
        self.assertEqual(tuner.configure(job, job), job)
        tuner.step()
        self.assertEqual(client.cancel_submission.call_count, 2)
        client.download_result.assert_not_called()
        trial, = tuner.read()["pending"].values()
        self.assertEqual((trial["job"], trial["from"]), ("second", {}))
        self.assertNotEqual(trial["identity"], engine)
        self.assertEqual(tuner.read()["engines"][engine]["trials"], [])

    def test_loop_on_a_real_queue(self):
        if os.environ.get("MYCE_TEST_TUNING") != "1":
            cli = os.environ.get("MYCE_TEST_CLI")
            if not cli:
                self.skipTest("set MYCE_TEST_CLI to run the disposable queue")
            subprocess.run([cli, "dev", "--workers", "1", "--", "env", "MYCE_TEST_TUNING=1",
                            sys.executable, "-m", "unittest", self.id()], check=True, timeout=600)
            return

        def timed_trial(*args):
            spec = trial_job(*args)
            spec["run"]["command"][1:2] = ["fake_llama.py", "--benchmark"]
            return spec

        timing = patch("mycelium.tuning.trial_job", timed_trial)
        timing.start()
        self.addCleanup(timing.stop)
        knobs = patch("mycelium.tuning.KNOBS", ("parallel", "ubatch"))
        knobs.start()
        self.addCleanup(knobs.stop)
        gate = Gate()
        self.addCleanup(gate.close)
        client = Client(timeout=15)
        launch = self.root / "launch.sh"
        launch.write_text(LAUNCH)
        secret = self.root / "relay.key"
        secret.write_text("serving secret")
        files = {path.name: client.upload_file(path, project="fixture", class_="interactive")
                 for path in (launch, secret, FIXTURES / "fake_llama.py", SOURCE / "engine_pool.py")}
        needs = dict(platform=["fake"], memory_gb=6, host_memory_gb=1)
        job = {"name": "chat", "project": "fixture", "files": files, "needs": needs, "run": {
            "command": ["python3", "relay.py"], "sidecars": [{
                "name": "engine", "port": 0, "command": ["sh", "launch.sh"], "env": {
                    "ENGINE_MEMORY_GB": "6", "FAKE_GATE": str(gate.server_address[1])},
                "readiness": {"path": "/health", "timeout": "30s"}}]}}
        pool = SimpleNamespace(model="demo", job=job, state=SimpleNamespace(usage={}))
        tuner = Tuner(client, lambda: [pool], self.root / "store")
        tuner.step()
        self.assertEqual(tuner.read()["pending"], {})  # nobody uses it regularly
        pool.state.usage = used_daily(time.time)

        def pending():
            return next(iter(tuner.read()["pending"].values()), None)

        # A real job arrives while the first trial is measuring. The trial's turn is
        # held open, so the real job can only finish if the trial is stopped for it.
        tuner.step()
        trial = pending()["job"]
        self.assertTrue(gate.measuring.wait(60))
        arrived = time.time()
        real = client.submit({"name": "real", "project": "fixture", "class": "experiment", "needs": needs,
                              "advanced": {"exclusive": "device"}, "run": {"command": ["true"]}})
        self.assertEqual(client.wait(real["id"], timeout=60)["state"], "succeeded")
        print(f"real job finished {time.time() - arrived:.1f}s after it arrived", file=sys.stderr)
        self.assertNotEqual(client.get(trial)["state"], "succeeded")
        self.assertEqual(tuner.status()[0]["trials"], [])
        gate.released.set()

        # A restarted gateway picks the same trial up again.
        tuner = Tuner(client, lambda: [pool], self.root / "store")
        deadline = time.time() + 480
        while True:
            tuner.step()
            if not pending():
                break
            self.assertLess(time.time(), deadline)
            client.wait(pending()["job"], timeout=120)
        row, = tuner.status()
        for t in row["trials"]:
            print(t["from"], "->", t["to"], t["outcome"], t["reason"],
                  *(t.get(arm, {}).get("total_ms") for arm in ("incumbent", "candidate")), file=sys.stderr)
        self.assertEqual(row["steps"], {"parallel": -1, "ubatch": 1})
        self.assertEqual(row["trials"][0]["job"], trial)
        self.assertEqual([t["job"] for t in row["trials"]].count(trial), 1)
        self.assertGreater(client.get(trial)["attempt"], 1)
        reasons = {json.dumps(t["to"], sort_keys=True): t["reason"] for t in row["trials"]}
        self.assertEqual(reasons['{"parallel": -1, "ubatch": 2}'], "candidate_wrong")
        self.assertNotIn("serving secret", (self.root / "store/index.json").read_text())

        # The next engine load starts with the winner. One undo restores the last settings for good.
        def served():
            spec = tuner.configure(job, job)
            engine = dict(spec["run"]["sidecars"][0])
            job_id = client.submit({
                "name": "serve", "project": "fixture", "class": "experiment", "needs": needs, "files": files,
                "run": {"command": ["cp", "settings.json", "seen.json"], "sidecars": [engine]},
                "outputs": {"seen.json": "results"}})["id"]
            client.wait(job_id, timeout=60)
            path = client.download_result(job_id, "seen.json", self.root / "seen.json")
            return json.loads(path.read_bytes())["settings"]
        self.assertEqual(served(), dict(parallel=1, ubatch=1024, batch=2048))
        self.assertEqual(len(tuner.undo("demo")), 1)
        # Either change can win first, so go back to whichever the search had before.
        before = tuner.status()[0]["steps"]
        self.assertEqual(len(before), 1)
        self.assertEqual(served(), dict(parallel=2 + before.get("parallel", 0), batch=2048,
                                        ubatch=512 << before.get("ubatch", 0)))
        entry, = tuner.read()["engines"].values()
        self.assertEqual(entry["undone"], [{"parallel": -1, "ubatch": 1}])


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def test_gateway_counts_use_applies_settings_and_undoes_them(self):
        from unittest.mock import AsyncMock
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium.serving import Gateway, PoolState, answer_turn, tune

        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(state_file=Path(tmp, "pool.json"))
            client = Mock(url="test")
            client.submit.return_value = dict(fan_out=dict(children=["engine"]))
            state = PoolState(args.state_file, client, "fixture")
            pool = Gateway(client, {"project": "fixture"}, "demo", "caller", state, 1)
            app = pool.app()
            with patch.object(Tuner, "step") as step:
                tuner = tune(app, pool, args, client, "caller")
                async with TestClient(TestServer(app)) as web:
                    self.assertEqual((await web.get("/v1/tuning")).status, 401)
                    auth = {"Authorization": "Bearer caller"}
                    self.assertEqual((await (await web.get("/v1/tuning", headers=auth)).json()), {"data": []})
                    undo = await web.post("/v1/tuning/undo", headers=auth, json={"model": "demo"})
                    self.assertEqual((undo.status, (await undo.json())["error"]["code"]), (404, "not_tuned"))
                    tuner.change(lambda s: s["engines"].update(one=dict(
                        blank(), model="demo", machine="m", device="d", steps={"ubatch": 1}, history=[{}])))
                    undo = await web.post("/v1/tuning/undo", headers=auth, json={"model": "demo"})
                    self.assertEqual((await undo.json())["undone"], [dict(machine="m", device="d", steps={})])
                    step.assert_called()
                    with patch.object(tuner, "configure", side_effect=lambda job, spec: dict(spec, tuned=True)):
                        await pool.submit_set(pool.job, 1)
                    self.assertTrue(client.submit.call_args.args[0]["tuned"])
                    self.assertNotIn("tuned", pool.job)
                    replica = Mock(answer=AsyncMock(return_value="reply"))
                    await answer_turn(Mock(content_length=700), {}, pool, "engine", replica, None)
                    self.assertEqual(list(PoolState(args.state_file, client, "fixture").usage.values()), [[1, 700]])
                    client.cancel_submission.return_value = dict(will_not_run=True, release="confirmed")


if __name__ == "__main__":
    unittest.main()
