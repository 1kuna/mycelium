import io
import hashlib
import json
import os
from contextlib import redirect_stderr
from pathlib import Path
import selectors
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from mycelium import APIError, Client, TransferStalledError
from mycelium.adaptive import retry_after
from mycelium.transfer import _Poll, _ProgressSocket


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []
    def monotonic(self):
        return self.now
    def time(self):
        return 1793880000 + self.now  # 2026-11-05T12:00:00Z
    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class Reply(io.BytesIO):
    def __init__(self, value, headers=None):
        if isinstance(value, dict) and isinstance(value.get("jobs"), list):
            for row in value["jobs"]:
                row.setdefault("spec", {})
        super().__init__(json.dumps(value).encode())
        self.headers = headers or {}


class AdaptiveTests(unittest.TestCase):
    @unittest.skipUnless(hasattr(time, "tzset"), "requires time.tzset")
    def test_retry_after_uses_utc_for_legacy_http_dates(self):
        try:
            with patch.dict(os.environ, {"TZ": "EST5"}):
                time.tzset()
                self.assertEqual(retry_after("Thu Nov  5 12:00:07 2026", Clock().time()), 7)
        finally:
            time.tzset()

    def test_interrupted_download_retries_until_recovery_or_owner_timeout(self):
        body = b"accepted artifact"
        ref = {"sha256": hashlib.sha256(body).hexdigest(), "size_bytes": len(body)}
        for returns in (True, False):
            with self.subTest(returns=returns), tempfile.TemporaryDirectory() as folder:
                client = Client(token="fixture", transfer_timeout=None if returns else 135)
                clock = client._clock = Clock()
                client._jitter = lambda: 0
                requests = []

                def respond(request, **_):
                    requests.append(request)
                    reply = io.BytesIO(body[:4] if len(requests) == 1 else body[4:])
                    if len(requests) == 1:
                        reply.status, reply.headers = 200, {"Content-Length": str(len(body))}
                    elif len(requests) == 2:
                        raise ConnectionRefusedError("listener down")
                    elif clock.now < 130 or not returns:
                        raise HTTPError(request.full_url, 502, "queue restarting", {}, io.BytesIO())
                    else:
                        reply.status = 206
                        reply.headers = {"Content-Range": f"bytes 4-{len(body) - 1}/{len(body)}"}
                    return reply

                client._urlopen = respond
                dest = Path(folder) / "artifact"
                dest.write_bytes(b"previous output")
                notice = io.StringIO()
                with redirect_stderr(notice):
                    if returns:
                        client._download_ref(ref, dest)
                        self.assertEqual(dest.read_bytes(), body)
                        self.assertGreaterEqual(clock.now, 130)
                    else:
                        with self.assertRaisesRegex(TransferStalledError, "file transfer owner timeout"):
                            client._download_ref(ref, dest)
                        self.assertEqual(dest.read_bytes(), b"previous output")
                        self.assertEqual(clock.now, 135)
                self.assertTrue(all(request.get_header("Range") == "bytes=4-" for request in requests[1:]))
                self.assertEqual(list(Path(folder).iterdir()), [dest])
                self.assertEqual(notice.getvalue(), "myce: queue appears to be restarting; retrying\n")

    def test_keyed_submission_survives_a_long_restart(self):
        client = Client(token="fixture")
        clock = client._clock = Clock()
        client._jitter = lambda: 0
        submitted = []

        def respond(request, **kwargs):
            submitted.append(request.data)
            if clock.now < 130:
                raise HTTPError(request.full_url, 503, "restarting", {}, io.BytesIO())
            return Reply({"id": "job"})

        client._urlopen = respond
        with redirect_stderr(io.StringIO()):
            result = client.submit({"project": "fixture", "submission_key": "key", "run": {"command": ["true"]}})
        self.assertEqual(result["id"], "job")
        self.assertGreaterEqual(clock.now, 130)
        self.assertEqual(len(set(submitted)), 1)

    def test_permanent_queue_error_does_not_retry(self):
        for error in (APIError(401, ""), APIError(503, '{"code":"file_store_busy"}'),
                      URLError("unknown url type")):
            with self.subTest(error=error):
                client = Client(token="fixture", timeout=5)
                clock = client._clock = Clock()
                with patch.object(client, "_urlopen", side_effect=error) as opener:
                    with self.assertRaises(type(error)):
                        client.get("job")
                    opener.assert_called_once()
                self.assertEqual(clock.sleeps, [])

    def test_unchanged_waits_at_different_installation_latencies(self):
        for latency in (.002, 2):
            with self.subTest(latency=latency):
                clock = Clock()
                client = Client(token="fixture")
                client._clock = clock
                calls, holds = [], []
                def respond(request, **kwargs):
                    calls.append(request)
                    clock.now += latency
                    state = "succeeded" if len(calls) >= 7 else "queued"
                    job = {"id": "job", "state": state}
                    if request.selector == "/api/wait":
                        holds.append(json.loads(request.data)["seconds"])
                        job["revision"] = 1
                        job = {"jobs": [job]}
                    return Reply(job)
                client._urlopen = respond
                self.assertEqual(client.wait("job")["state"], "succeeded")
                self.assertTrue(holds)
                self.assertGreaterEqual(holds[-1], holds[0])

    def test_wait_deadline_uses_queue_clock_across_new_year(self):
        from datetime import datetime, timedelta
        before = datetime.fromisoformat("2026-12-31T23:59:30-05:00")
        deadline = "2027-01-01T05:00:30.000000000Z"
        for skew in (-180, 180):
            for finishes in (True, False):
                with self.subTest(skew=skew, finishes=finishes):
                    clock = Clock()
                    clock.time = lambda: before.timestamp() + skew + clock.now
                    client = Client(token="fixture")
                    client._clock = clock
                    requests = []

                    def respond(request, **kwargs):
                        if request.get_method() == "GET":
                            return Reply({"id": "job", "state": "succeeded"})
                        seconds = json.loads(request.data)["seconds"]
                        if requests:
                            clock.now += seconds
                        requests.append(seconds)
                        state = "succeeded" if finishes and clock.now >= 40 else "running"
                        queue_time = (before + timedelta(seconds=clock.now)).isoformat()
                        return Reply({"queue_time": queue_time, "jobs": [{
                            "id": "job", "state": state, "revision": 1,
                            "spec": {"deadline": deadline},
                        }]})

                    client._urlopen = respond
                    if finishes:
                        self.assertEqual(client.wait("job", timeout=80)["state"], "succeeded")
                        self.assertEqual(clock.now, 40)
                    else:
                        with self.assertRaisesRegex(TimeoutError, "job is still running"):
                            client.wait("job", timeout=80)
                        self.assertEqual(clock.now, 60)

    def test_retry_after_no_retry_count_limit_and_owner_timeout(self):
        for status in (429, 503):
            for signal in ("7", "Thu, 05 Nov 2026 12:00:07 GMT"):
                clock = Clock()
                client = Client(token="fixture")
                client._clock, client._jitter = clock, lambda: .5
                attempts = []
                def respond(request, **kwargs):
                    attempts.append(clock.now)
                    clock.now += .001
                    if len(attempts) <= 4:
                        raise HTTPError(request.full_url, status, "busy", {"Retry-After": signal},
                                        io.BytesIO(b'{"code":"client_rate_limited"}'))
                    return Reply({"id": "job", "state": "succeeded"})
                client._urlopen = respond
                notice = io.StringIO()
                with redirect_stderr(notice):
                    self.assertEqual(client.get("job")["state"], "succeeded")
                if status == 429:
                    self.assertEqual(notice.getvalue(), "myce: queue is rate limiting requests; retrying\n")
                self.assertEqual(len(attempts), 5)
                self.assertGreaterEqual(clock.sleeps[0], 7)
                clock.now, attempts[:] = 0, []
                client._jitter = lambda: 0
                signal = "7"  # A fresh not-before signal on every owner-bounded retry.
                with self.assertRaises(TimeoutError):
                    client.wait("job", timeout=10)
                self.assertEqual(clock.now, 10)
                self.assertEqual(len(attempts), 2)


    def test_transfer_owner_timeout_bounds_progress(self):
        clock = Clock()
        class Socket:
            def setblocking(self, blocking):
                pass

            def send(self, data):
                clock.now += .1
                return 1

        transfer = _ProgressSocket(Socket(), deadline=.5)
        with patch("mycelium.transfer.time", clock), self.assertRaisesRegex(TimeoutError, "owner timeout"):
            transfer.sendall(b"long progressing upload")
        self.assertEqual(clock.now, .5)

    def test_transfer_includes_complete_service_period(self):
        for writing in (False, True):
            with self.subTest(writing=writing):
                clock = Clock()

                class Socket:
                    period = .000001
                    ready = False
                    transferred = 0

                    def setblocking(self, blocking):
                        pass

                    def send(self, data):
                        if not self.ready:
                            raise BlockingIOError
                        self.ready = False
                        self.transferred += len(data)
                        return len(data)

                    def ready_after(self, write, timeout):
                        if self.period > timeout:
                            return False
                        clock.now += self.period
                        self.ready = True
                        return True

                sock = Socket()
                transfer = _ProgressSocket(sock)
                with patch("mycelium.transfer.time", clock), patch.object(transfer, "_ready", sock.ready_after):
                    data = bytearray(256)
                    operation = transfer.sendall if writing else lambda data: transfer.read(sock.send, data)
                    operation(data)
                    operation(data)
                    # Two adjacent readiness events can belong to one burst.
                    sock.period = .05
                    operation(data)
                    clock.now += 1  # Buffered draining/consumer work between readiness edges.
                    operation(data)
                    sock.period = 2
                    operation(data)
                    self.assertEqual(sock.transferred, 5 * len(data))


class BufferedProgressTests(unittest.TestCase):
    def test_buffered_progress_survives_wire_gaps_and_then_stalls(self):
        for owner in (None, .8):
            clock = Clock()
            with self.subTest(owner=owner), patch("mycelium.transfer.time", clock):
                receiver, sender = socket.socketpair()
                chunk = b"x" * 8192
                bursts = iter([chunk] * 6)

                check_events = self.assertEqual

                class ScheduledSelector(_Poll):
                    def select(self, budget):
                        check_events(self.get_key(receiver).events, selectors.EVENT_READ)
                        data = next(bursts, b"")
                        if data and budget >= .05:
                            clock.now += .05
                            sender.sendall(data)
                        else:
                            clock.now += budget
                        return super().select(0)

                with receiver, sender, patch("mycelium.transfer._Poll", ScheduledSelector):
                    transfer = _ProgressSocket(receiver, deadline=owner)
                    with transfer.makefile("rb") as stream:
                        for _ in range(6 * (len(chunk) // 256)):
                            self.assertEqual(stream.read1(256), b"x" * 256)
                        self.assertAlmostEqual(clock.now, .3)
                        with self.assertRaisesRegex(TimeoutError, "file transfer made no network progress"):
                            stream.read1(256)
                        self.assertAlmostEqual(clock.now, 1.3 if owner is None else owner)

class LongPollCompletionTests(unittest.TestCase):
    def test_completion_between_long_polls_is_observed_before_owner_timeout(self):
        for name, complete, timeout, stale, next_cost, max_calls in (
            ("long wait", 350, 600, None, .01, 33),
            ("resumed", 18.54, 20, None, .01, 18),
            ("slow early reply", 8, 20, (.19, 12.19), .01, 14),
            ("slow late reply", 18.54, 20, (18.45, 19.30), .50, 19),
            ("healthy short wait", 1.42, 2, None, .01, 12),
        ):
            with self.subTest(case=name):
                clock = Clock()
                client = Client(token="fixture", poll_interval=.05 if timeout == 20 else None)
                client._clock = clock
                transitions = ((0, "queued"), (.1, "running"), (complete, "succeeded"))
                calls, captured = [], False

                def observation(at):
                    return max((i, state) for i, (when, state) in enumerate(transitions, 1) if when <= at)

                def respond(request, *, timeout):
                    nonlocal captured
                    start = clock.now
                    calls.append(start)
                    if request.selector != "/api/wait":
                        clock.now += .01
                        return Reply({"id": "job", "state": observation(clock.now)[1], "attempt": 2})
                    body = json.loads(request.data)
                    revision, state = observation(start)
                    seconds = body["seconds"]
                    # Delay the stale running reply under either request schedule.
                    if stale and not captured and (
                        round(start, 2) == stale[0]
                        or (body["after"] and start < stale[0] < complete <= start + seconds)
                    ):
                        revision, state = observation(stale[0])
                        captured = True
                        clock.now = stale[1]
                    else:
                        if revision < len(transitions) and body["after"].get("job") == revision:
                            clock.now = min(start + seconds, transitions[revision][0])
                        clock.now += next_cost if captured else .01
                        if timeout is not None and clock.now >= start + timeout:
                            clock.now = start + timeout
                            raise TimeoutError("socket timeout")
                        revision, state = observation(clock.now)
                    return Reply({"jobs": [{"id": "job", "state": state, "revision": revision}]})

                client._urlopen = respond
                result = client.wait("job", timeout=timeout)
                self.assertEqual((result["state"], result["attempt"]), ("succeeded", 2))
                self.assertEqual(captured, stale is not None)
                self.assertAlmostEqual(clock.now, (stale[1] + next_cost if stale else complete + .01) + .01)
                self.assertLessEqual(len(calls), max_calls)
                self.assertEqual(clock.sleeps, [])

        with self.subTest(case="owner deadline while poll is open"):
            clock = Clock()
            client = Client(token="fixture")
            client._clock = clock
            opened = threading.Event()
            release = threading.Event()
            requests = []

            def respond(request, *, timeout):
                requests.append((json.loads(request.data)["seconds"], timeout))
                opened.set()
                release.wait(5)
                return Reply({"jobs": [{"id": "job", "state": "running", "revision": 1}]})

            def await_reply(done, seconds):
                self.assertTrue(opened.wait(5))
                clock.now += seconds
                return done.is_set()

            client._urlopen, client._await = respond, await_reply
            try:
                with self.assertRaisesRegex(TimeoutError, "status unavailable"):
                    client.wait("job", timeout=.25)
                self.assertEqual(clock.now, .25)
                self.assertEqual(len(requests), 1)
                hold, transport_timeout = requests[0]
                self.assertEqual(hold, 1)
                self.assertGreaterEqual(transport_timeout, hold)
            finally:
                release.set()
