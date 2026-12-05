#!/usr/bin/env python3
"""Exercise the private replay gate's verdict and input boundary."""

import importlib.util
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SPEC = importlib.util.spec_from_file_location("gate", Path(__file__).with_name("gate-release-perf.py"))
gate = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(gate)


def report(load, checkins=(5, 7, 10), jobs=None, offer_round=None):
    jobs = {"job-1": "worker-a", "job-2": ""} if jobs is None else jobs
    return {"load_ns": load * 1_000_000_000,
            "phases_ns": {"load_record_rows": load * 1_000_000_000},
            "checkin_ns": [ms * 1_000_000 for ms in checkins],
            "jobs": jobs,
            "offer_round": {job: 1 for job, dest in jobs.items() if dest} if offer_round is None else offer_round,
            "workers": 5,
            "first_offer_ns": (load + 1) * 1_000_000_000,
            "mixed_checkin_ns": [100_000_000] * 150,
            "mixed_submit_ns": [400_000_000] * 15,
            "mixed_refusals": 0}


class ReplayGate(unittest.TestCase):
    def test_gate_release_resolves_inputs_from_caller(self):
        script = Path(__file__).resolve().with_name("gate.sh")
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            inputs = {"relative.db": b"SQLite format 3\0", "workers.json": b"[]"}
            for name, content in inputs.items():
                path = root / name
                path.write_bytes(content)
                path.chmod(0o600)
            (root / "files").mkdir(mode=0o700)
            result = subprocess.run(
                ["bash", str(script), "release", "--state", "relative.db", "--workers", "workers.json",
                 "--files", "files", "--at", "2026-01-01T00:00:00Z", "--baseline", "invalid"],
                cwd=root, env=dict(os.environ, GOCACHE=str(root / "go-build")),
                capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn("Replay FAIL: supply the full commit SHA", result.stderr)

    def test_catalog_probe_follows_queue_source(self):
        with tempfile.TemporaryDirectory() as d:
            package = Path(d)
            self.assertEqual(gate.catalog_probe(package), gate.NO_CATALOG)
            models = package / "models.go"
            models.write_text("package myce\n")
            self.assertEqual(gate.catalog_probe(package), gate.NO_CATALOG)
            models.write_text("package myce\nfunc (q *Queue) ConfigureModels(c ModelConfig) error { return nil }\n")
            self.assertEqual(gate.catalog_probe(package), gate.LEGACY_CATALOG)

    def verdict(self, old, new, *, queue_core=False):
        output = io.StringIO()
        passed = gate.compare(old, new, output, queue_core=queue_core)
        return passed, output.getvalue()

    def test_incident_startup_regression_fails(self):
        passed, output = self.verdict(report(14), report(134))
        self.assertFalse(passed)
        self.assertIn("14.000 -> 134.000 (9.57x) REGRESSION", output)
        self.assertIn("load_record_rows", output)

    def test_startup_bound_includes_exactly_one_and_a_half(self):
        self.assertTrue(self.verdict(report(14), report(21))[0])
        self.assertFalse(self.verdict(report(14), report(21.001))[0])

    def test_bounded_checkin_jitter_and_regression(self):
        self.assertTrue(self.verdict(report(14), report(14, (7, 10, 20)))[0])
        passed, output = self.verdict(report(14), report(14, (7, 10, 21)))
        self.assertFalse(passed)
        self.assertIn("check-in p99 (ms): 10.000 -> 21.000", output)

    def test_new_offer_passes_lost_offer_and_moves_fail(self):
        old = report(14)
        for jobs, expected, label in (
            ({"job-1": "worker-a", "job-2": "worker-b"}, True, "NEW OFFER"),
            ({"job-1": "", "job-2": ""}, False, "REGRESSION"),
            ({"job-1": "worker-b", "job-2": ""}, False, "REVIEW PLACEMENT"),
            ({"job-1": "worker-a/card-1", "job-2": ""}, False, "REVIEW PLACEMENT"),
            ({"job-1": "worker-a"}, False, "SNAPSHOT DIFFERENCE"),
        ):
            with self.subTest(jobs=jobs):
                passed, output = self.verdict(old, report(14, jobs=jobs))
                self.assertEqual(passed, expected)
                self.assertIn(label, output)

    def test_offering_paused_work_is_a_regression(self):
        old = report(14)
        old["paused"] = {"job-2": True}
        new = report(14, jobs={"job-1": "worker-a", "job-2": "worker-b"})
        passed, output = self.verdict(old, new)
        self.assertFalse(passed)
        self.assertIn("REGRESSION (paused job offered)", output)

    def test_later_offer_on_same_worker_is_a_regression(self):
        old = report(14, offer_round={"job-1": 2})
        self.assertTrue(self.verdict(old, report(14))[0])
        passed, output = self.verdict(old, report(14, offer_round={"job-1": 3}))
        self.assertFalse(passed)
        self.assertIn("worker-a (2) -> worker-a (3) REGRESSION (later offer)", output)

    def test_swap_demands_absolute_mixed_targets_and_restart(self):
        old = report(14)
        new = report(14)
        self.assertTrue(self.verdict(old, new, queue_core=True)[0])
        for key, invalid in (
            ("mixed_checkin_ns", [250_000_000] * 150),
            ("mixed_submit_ns", [1_000_000_000] * 15),
            ("first_offer_ns", old["first_offer_ns"] + 1),
            ("first_offer_ns", 0),
        ):
            with self.subTest(key=key, invalid=invalid[:1] if isinstance(invalid, list) else invalid):
                candidate = {**new, key: invalid}
                self.assertTrue(self.verdict(old, candidate)[0])
                self.assertFalse(self.verdict(old, candidate, queue_core=True)[0])

    def test_incomplete_or_refused_mixed_traffic_fails_any_release(self):
        old = report(14)
        for update in ({"mixed_submit_ns": [1] * 14}, {"mixed_refusals": 1}):
            with self.subTest(update=update):
                self.assertFalse(self.verdict(old, {**old, **update})[0])

    def test_input_refuses_active_checkout_and_open_databases(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            db = root / "queue.db"
            db.write_bytes(b"SQLite format 3\0")
            db.chmod(0o600)
            self.assertEqual(gate.private_copy(db), db)
            db.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "private"):
                gate.private_copy(db)
            db.chmod(0o600)
            for suffix in (".lock", "-wal", "-shm", "-journal"):
                sidecar = root / (db.name + suffix)
                sidecar.touch()
                with self.assertRaisesRegex(ValueError, "sidecars or a queue lock"):
                    gate.private_copy(db)
                sidecar.unlink()
            (root / ".git").touch()
            with self.assertRaisesRegex(ValueError, "outside Git checkouts"):
                gate.private_copy(db)

    def test_each_leg_gets_an_independent_copy(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            db = root / "snapshot.db"
            db.write_bytes(b"original")
            workers = root / "workers.json"
            evidence = b'{"machines":[{"model_config_hash":"captured"}]}'
            workers.write_bytes(evidence)
            a, b = root / "deployed", root / "candidate"
            gate.prepare_run(db, None, a, workers=workers)
            gate.prepare_run(db, None, b, workers=workers)
            (a / "queue.db").write_bytes(b"modified")
            (a / "workers.json").write_bytes(b"modified")
            self.assertEqual((b / "queue.db").read_bytes(), b"original")
            self.assertEqual((b / "workers.json").read_bytes(), evidence)
            self.assertEqual(db.read_bytes(), b"original")
            self.assertEqual(workers.read_bytes(), evidence)


if __name__ == "__main__":
    unittest.main()
