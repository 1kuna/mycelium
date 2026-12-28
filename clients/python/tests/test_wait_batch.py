"""Consumer batching and mixed-version wait journeys with an injected clock."""
import io
import json
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import quote, unquote

from mycelium import APIError, Client, QueueStalledError, WaitIntervention
from mycelium.client import _wait_notice
from test_adaptive import Clock, Reply


class BatchWaitTests(unittest.TestCase):
    def test_wait_notice_shows_only_scheduled_times(self):
        deadline = "2026-12-08T12:10:00Z"
        room = {"code": "waiting_for_room", "owner": "mycelium", "detail": "room frees",
                "next": "wait", "deadline": deadline}
        maintenance = {"code": "machine_off", "owner": "operator", "detail": "maintenance",
                       "next": "check the schedule", "deadline": deadline}
        self.assertEqual(_wait_notice({"state": "queued", "hold": room}),
                         "waiting_for_room (owner mycelium): room frees; next: wait")
        self.assertIn(f"scheduled return {deadline}",
                      _wait_notice({"state": "queued", "hold": maintenance}))

    def test_terminal_wait_rejects_payload_for_a_different_job(self):
        client = Client(token="fixture")
        requests = []

        def respond(request, **kwargs):
            requests.append(request.selector)
            if request.selector == "/api/wait":
                return Reply({"jobs": [{"id": "expected-job", "state": "succeeded", "revision": 2}]})
            return Reply({"id": "another-job", "state": "succeeded", "output_refs": {"other.txt": {}}})

        client._urlopen = respond
        with self.assertRaises(APIError) as caught:
            client.wait("expected-job")
        self.assertEqual(caught.exception.code, "job_reply_invalid")
        self.assertEqual(requests, ["/api/wait", "/api/jobs/expected-job?view=wait"])


    def test_wait_many_rejects_scalar_job_ids_before_request(self):
        client = Client("http://example.invalid", "fixture")
        with patch.object(client, "_urlopen", return_value=Reply({"jobs": []})) as open_url:
            for ids in ("example-job", b"example-job"):
                with self.subTest(ids=ids), self.assertRaisesRegex(ValueError, "pass an iterable of job IDs"):
                    client.wait_many(ids)
            self.assertEqual(open_url.call_count, 0)

    def test_wait_http_failures(self):
        for status in (401, 404, 408, 429, 500, 501, 502, 503, 504):
            with self.subTest(status=status):
                client = Client(token="fixture")
                clock = client._clock = Clock()
                client._jitter = lambda: 0
                job = {"id": "job", "state": "succeeded", "revision": 1}
                calls = []

                def respond(request, **kwargs):
                    calls.append(request.selector)
                    if len(calls) == 1:
                        raise HTTPError(request.full_url, status, "error", {}, Reply({"code": "request_failed"}))
                    return Reply({"jobs": [job]} if request.selector == "/api/wait" else job)

                client._urlopen = respond
                if status in {408, 429, 502, 503, 504}:
                    self.assertEqual(client.wait("job"), job)
                    self.assertEqual(clock.sleeps, [1])
                else:
                    with self.assertRaises(APIError) as caught:
                        client.wait("job")
                    self.assertEqual(caught.exception.status, status)
                    self.assertEqual(calls, ["/api/wait"])
                    self.assertEqual(clock.sleeps, [])

    def test_wait_recovers_past_the_request_retry_window(self):
        client = Client(token="fixture")
        clock = client._clock = Clock()
        client._jitter = lambda: 0
        polls, reads = [], []
        job = {"id": "job", "state": "failed", "reason": "command exited", "revision": 2}

        def respond(request, **kwargs):
            if request.selector == "/api/wait":
                after = json.loads(request.data)["after"]
                polls.append(after)
                if not after:
                    return Reply({"jobs": [{"id": "job", "state": "running", "revision": 1}]})
                if len(polls) == 2:
                    raise TimeoutError("wait response timed out")
                if clock.now < 125:
                    self.assertEqual(after, {"job": 1})
                    raise ConnectionRefusedError()
                return Reply({"jobs": [job]})
            reads.append(request.selector)
            if len(reads) == 1:
                raise QueueStalledError("GET", request.selector, 7, 4)
            return Reply(job)

        client._urlopen = respond
        with redirect_stderr(io.StringIO()) as notice:
            self.assertEqual(client.wait("job", timeout=180, verbose=True), job)
        self.assertEqual(reads, ["/api/jobs/job?view=wait"] * 2)
        self.assertEqual(clock.sleeps[:5], [1, 2, 4, 8, 10])
        self.assertEqual(notice.getvalue().count("still waiting"), 1)

    def test_intervention_is_structured_and_reattach_preserves_input_order(self):
        client = Client(token="fixture")
        client._clock = Clock()
        hold = {"owner": "consumer", "code": "needs_you", "detail": "checkpoint",
                "next": "fix the checkpoint and resume"}
        retry = {"owner": "mycelium", "code": "retrying", "detail": "worker moved",
                 "next": "wait"}
        settled = False
        reads = []
        def respond(request, **kwargs):
            if request.selector == "/api/wait":
                rows = {job_id: {"id": job_id, "state": state, "revision": 2 if settled else 1}
                        for job_id, state in (("parent", "succeeded"), ("peer", "cancelled"))}
                if not settled:
                    rows["parent"].update(state="queued", piece_holds=[{"count": 2, "hold": hold}])
                    rows["peer"].update(state="queued", hold=retry)
                return Reply({"jobs": [rows[job_id] for job_id in json.loads(request.data)["ids"]]})
            reads.append(request.selector)
            if request.selector == "/api/jobs/parent?view=wait":
                return Reply({"id": "parent", "state": "succeeded", "fan_out": {"results": {"a": {}}}})
            return Reply({"id": "peer", "state": "cancelled", "next": "check cancellation"})

        client._urlopen = respond
        with redirect_stderr(io.StringIO()) as notice:
            with self.assertRaises(WaitIntervention) as caught:
                client.wait_many(["peer", "parent", "parent"], stop_on_intervention=True)
            self.assertEqual(caught.exception.job_ids, ["peer", "parent", "parent"])
            self.assertEqual([job["id"] for job in caught.exception.jobs], ["parent"])
            self.assertIn("2 pieces", str(caught.exception))
            self.assertIn("fix the checkpoint and resume", str(caught.exception))
            self.assertEqual(reads, [])
            settled = True
            jobs = client.wait(caught.exception.job_ids)
        self.assertEqual(notice.getvalue(), "")
        self.assertEqual([job["state"] for job in jobs], ["cancelled", "succeeded", "succeeded"])
        self.assertEqual(reads, ["/api/jobs/peer?view=wait", "/api/jobs/parent?view=wait"])
        self.assertIn("fan_out", jobs[1])

    def test_wait_reports_parity_required_before_blocking_again(self):
        client = Client("http://example.invalid", "fixture")
        hold = {"owner": "consumer", "code": "parity_required",
                "detail": "missing production approval for linux/arm64/cpu",
                "next": "compare outputs against the reference, then record the accepted kind with myce parity add"}
        waiting = {"id": "example", "state": "queued", "revision": 1, "hold": hold}
        done = dict(waiting, state="succeeded", revision=2)

        for stop in (False, True):
            with self.subTest(stop=stop), redirect_stderr(io.StringIO()) as notice:
                with patch.object(client, "_urlopen", side_effect=[
                    Reply({"jobs": [waiting]}), Reply({"jobs": [done]}), Reply(done),
                ]) as requests:
                    if stop:
                        with self.assertRaises(WaitIntervention) as caught:
                            client.wait("example", stop_on_intervention=True)
                        self.assertIn(hold["next"], str(caught.exception))
                        self.assertEqual(caught.exception.job_ids, ["example"])
                        self.assertEqual(requests.call_count, 1)
                    else:
                        self.assertEqual(client.wait("example"), done)
                        self.assertIn(hold["next"], notice.getvalue())

    def test_download_results_uses_parent_piece_manifests(self):
        client = Client(token="fixture")
        parent = {"id": "parent", "state": "succeeded",
                  "fan_out": {"results": {"a": {"output_refs": {"a.txt": {"fixture": "a"}}},
                                          "b": {"output_refs": {"b.txt": {"fixture": "b"}}}}}}
        with TemporaryDirectory() as dest, patch.object(client, "_download_ref", side_effect=lambda ref, path: path) as transfer:
            root = Path(dest).absolute()
            self.assertEqual(client.download_results(parent, dest),
                             {"a/a.txt": root / "a/a.txt", "b/b.txt": root / "b/b.txt"})
            self.assertEqual([(call.args[0]["fixture"], call.args[1]) for call in transfer.call_args_list],
                             [("a", root / "a/a.txt"), ("b", root / "b/b.txt")])

    def test_single_and_many_unchanged_jobs_use_one_wait(self):
        for ids in (["job-0"], ["job/one"], [f"job-{n}" for n in range(12)]):
            with self.subTest(ids=ids):
                clock = Clock()
                client = Client(token="fixture")
                client._clock = clock
                gets, batches = [], []

                def respond(request, **kwargs):
                    clock.now += .01
                    if request.selector == "/api/wait":
                        body = json.loads(request.data)
                        self.assertEqual(body["ids"], ids)
                        self.assertNotIn("collect", body)  # Previous queues reject unknown JSON fields.
                        self.assertIsNone(request.get_header("X-myce-collect-completion"))
                        self.assertEqual(body["after"], {} if not batches else dict.fromkeys(ids, 1))
                        batches.append(body)
                        state = "succeeded" if len(batches) == 6 else "running"
                        return Reply({"jobs": [{"id": key, "state": state, "revision": 1 if state == "running" else 2} for key in ids]})
                    gets.append(request.selector)
                    key = unquote(request.selector.split("/api/jobs/")[1].split("?")[0])
                    return Reply({"id": key, "state": "succeeded" if len(batches) == 6 else "running",
                                  "output_refs": {"answer": {"size_bytes": 42}}}, {"X-Myce-Wait": "batch-v1"})

                client._urlopen = respond
                result = client.wait(ids[0] if len(ids) == 1 else ids)
                rows = [result] if len(ids) == 1 else result
                self.assertEqual([row["id"] for row in rows], ids)
                self.assertTrue(all(row["output_refs"] for row in rows))
                self.assertCountEqual(gets, [f"/api/jobs/{quote(key, safe='')}?view=wait" for key in ids])
                self.assertTrue(all(batch["seconds"] == 20 for batch in batches))
                self.assertEqual(clock.sleeps, [])
                self.assertEqual(len(batches), 6)

    def test_wait_visits_second_protocol_batch_while_first_is_running(self):
        ids = [f"job-{n:04}" for n in range(257)]
        client = Client(token="fixture")
        client._clock = Clock()
        batches = []

        def respond(request, **kwargs):
            if request.selector == "/api/wait":
                body = json.loads(request.data)
                batches.append(body)
                expected = ids[256:] if len(batches) == 2 else ids[:256]
                self.assertEqual(body["ids"], expected)
                self.assertEqual(body["after"], dict.fromkeys(expected, 1) if len(batches) == 3 else {})
                state = "running" if len(batches) == 1 else "succeeded"
                return Reply({"jobs": [{"id": key, "state": state, "revision": len(batches)} for key in expected]})
            key = request.selector.split("/api/jobs/")[1].split("?")[0]
            return Reply({"id": key, "state": "succeeded"})

        client._urlopen = respond
        with redirect_stderr(io.StringIO()):
            self.assertEqual([row["id"] for row in client.wait_many(ids)], ids)
        self.assertEqual(len(batches), 3)

    def test_completed_job_deadline_does_not_bound_peer(self):
        client = Client(token="fixture")
        client._clock = Clock()
        batches = []
        def respond(request, **kwargs):
            if request.selector == "/api/wait":
                ids = json.loads(request.data)["ids"]
                batches.append(ids)
                return Reply({"jobs": [{"id": key, "state": "succeeded" if key == "done" or len(batches) > 1 else "running",
                                        "revision": len(batches), "spec": {"deadline": "2026-11-05T11:00:00Z"} if key == "done" else {}} for key in ids]})
            key = request.selector.split("/api/jobs/")[1].split("?")[0]
            return Reply({"id": key, "state": "succeeded"})
        client._urlopen = respond
        self.assertEqual(len(client.wait_many(["done", "peer"], timeout=30)), 2)
        self.assertEqual(batches, [["done", "peer"], ["peer"]])

    def test_reopened_job_keeps_its_deadline_when_wait_omits_spec(self):
        client = Client("http://127.0.0.1:9", "fixture")
        clock = client._clock = Clock()
        spec = {"deadline": "2026-11-05T12:00:05Z"}
        failed = {"id": "job", "state": "failed", "revision": 1, "spec": spec}
        queued = {**failed, "state": "queued", "revision": 2}
        holds = []

        def respond(request, **kwargs):
            if request.get_method() == "GET":
                return Reply(queued)
            seconds = json.loads(request.data)["seconds"]
            holds.append(seconds)
            if len(holds) == 1:
                return Reply({"queue_time": "2026-11-05T12:00:00Z", "jobs": [failed]})
            self.assertEqual(seconds, 5)
            clock.now += seconds
            # Reply normally inserts an empty spec for fixtures. This queue omits it.
            reply = io.BytesIO(b'{"queue_time":"2026-11-05T12:00:05Z","jobs":'
                               b'[{"id":"job","state":"queued","revision":2}]}')
            reply.headers = {}
            return reply

        client._urlopen = respond
        with self.assertRaisesRegex(TimeoutError, "job is still queued"):
            client.wait("job")
        self.assertEqual(holds, [20, 5])
        self.assertEqual(clock.now, 5)

    def test_replayed_wait_snapshot_cannot_renew_a_job_deadline(self):
        client = Client("http://127.0.0.1:9", "fixture")
        clock = client._clock = Clock()
        running = {"id": "job", "state": "running", "revision": 1,
                   "spec": {"deadline": "2026-11-05T12:00:22Z"}}
        holds = []

        def respond(request, **kwargs):
            seconds = json.loads(request.data)["seconds"]
            holds.append(seconds)
            self.assertLessEqual(len(holds), 3, "the same snapshot renewed the deadline")
            if len(holds) > 1:
                clock.now += seconds
            return Reply({"queue_time": "2026-11-05T12:00:00Z", "jobs": [running]})

        client._urlopen = respond
        with self.assertRaisesRegex(TimeoutError, "job is still running"):
            client.wait("job")
        self.assertEqual(holds, [20, 20, 2])
        self.assertEqual(clock.now, 22)

    def test_wait_honors_fractional_go_deadline(self):
        client = Client(token="fixture")
        client._clock = Clock()
        running = {"id": "job", "state": "running", "revision": 1,
                   "spec": {"deadline": "2026-11-05T13:00:02.5+01:00"}}
        terminal = {"id": "job", "state": "succeeded", "revision": 2}
        at = client._clock.time()
        with patch.object(client, "_wait_batch", side_effect=[([running], at), ([terminal], at)]) as poll, \
                patch.object(client, "_read_job", return_value=terminal):
            self.assertEqual(client.wait("job"), terminal)
        self.assertEqual(poll.call_args.kwargs["deadline"], 2.5)

    def test_shed_bootstrap_resolves_prefix_like_queue_and_go_client(self):
        client = Client(token="fixture")
        client._clock = Clock()
        full_id = "12345678abcdef"
        batches = []

        def respond(request, **kwargs):
            client._clock.now += .01
            if request.selector == "/api/wait":
                body = json.loads(request.data)
                batches.append(body["ids"])
                return Reply({"jobs": [{"id": full_id, "state": "running" if len(batches) == 1 else "succeeded", "revision": len(batches)}]})
            if request.selector.endswith("?view=wait"):
                return Reply({"id": full_id, "state": "succeeded", "output_refs": {"answer": {"size_bytes": 42}}})
            raise HTTPError(request.full_url, 429, "shed", {"Retry-After": "1"}, Reply({"code": "client_rate_limited"}))

        client._urlopen = respond
        row = client.wait(full_id[:8], timeout=10)
        self.assertEqual(row["id"], full_id)
        self.assertTrue(row["output_refs"])
        self.assertEqual(batches, [[full_id[:8]], [full_id]])

    def test_failed_terminal_payload_does_not_discard_completed_peer(self):
        client = Client(token="fixture")
        clock = client._clock = Clock()
        client._jitter = lambda: 0
        batches, peer_payloads = [], []

        def respond(request, **kwargs):
            clock.now += .01
            if request.selector == "/api/wait":
                body = json.loads(request.data)
                batches.append(body["ids"])
                if len(batches) > 1:
                    clock.now = max(clock.now, 1)
                return Reply({"jobs": [{"id": key, "state": "running" if len(batches) == 1 else "succeeded", "revision": len(batches),
                                        "spec": {"deadline": "2026-11-05T12:00:02Z"} if key == "b" else {}} for key in body["ids"]]})
            key = request.selector.split("/api/jobs/")[1].split("?")[0]
            if request.selector.endswith("?view=wait"):
                if key == "a" and clock.now < 3:
                    raise HTTPError(request.full_url, 503, "busy", {"Retry-After": "1"}, Reply({}))
                if key == "b":
                    peer_payloads.append(clock.now)
                return Reply({"id": key, "state": "succeeded", "output_refs": {"answer": {"size_bytes": 42}}})
            return Reply({"id": key, "state": "running", "spec": {"deadline": "2026-11-05T12:00:02Z"} if key == "b" else {}},
                         {"X-Myce-Wait": "batch-v1"})

        client._urlopen = respond
        rows = client.wait_many(["a", "b"], timeout=10)
        self.assertEqual([row["id"] for row in rows], ["a", "b"])
        self.assertEqual(len(peer_payloads), 1)
        self.assertLess(peer_payloads[0], 2)
        self.assertTrue(all(batch == ["a"] for batch in batches[2:]))

    def test_batch_retains_deadline_during_outage(self):
        client = Client(token="fixture")
        clock = client._clock = Clock()
        calls, reads = [], []
        def batch(ids, after, seconds, timeout, *, deadline):
            calls.append(ids)
            clock.now += min(.01, timeout) if timeout is not None else .01
            if len(calls) > 1:
                raise HTTPError("http://fixture.invalid/api/wait", 503, "busy", {}, Reply({}))
            return [{"id": "job", "state": "running", "revision": 1, "spec": {"deadline": "2026-11-05T12:00:01Z"}}], clock.time()
        def read(job_id, **kwargs):
            reads.append(job_id)
            return {"id": job_id, "state": "running", "spec": {"deadline": "2026-11-05T12:00:01Z"}}
        client._wait_batch, client._read_job = batch, read
        with self.assertRaises(TimeoutError):
            client.wait("job")
        self.assertEqual(reads, [])
        self.assertAlmostEqual(clock.now, 1, places=6)
