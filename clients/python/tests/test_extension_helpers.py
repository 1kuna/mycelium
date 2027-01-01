import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import call, patch
from urllib.error import URLError
from mycelium import APIError, Client, TransferStalledError, quiet
from mycelium.client import _UploadBody
from test_adaptive import Clock


def pending_long_poll(clock, job):
    def reply(_ids, after, _seconds, _timeout, *, deadline):
        if after:
            clock.now = deadline
            raise TimeoutError("queue request timed out")
        return [dict(job, revision=1)], clock.time()

    return reply


class ExtensionClientTests(unittest.TestCase):
    def test_project_upload_carries_claim_through_resume(self):
        client = Client(token="fixture")
        calls = []
        digest = hashlib.sha256(b"data").hexdigest()
        def request(method, endpoint, data=None, headers=None, **_):
            self.assertEqual(headers["X-Myce-Input-Claim"], "issued")
            self.assertEqual(headers["X-Myce-Input-Upload"], "1")
            calls.append(method)
            if method == "HEAD" and "/blobs/" in endpoint and calls.count("HEAD") <= 2:
                raise APIError(404, "missing")
            if method == "PATCH":
                self.assertEqual(data.read(int(headers["Content-Length"])), b"data")
            response = io.BytesIO()
            response.headers = {"Upload-Offset": headers["Content-Length"] if method == "PATCH" else "0", "Upload-Length": "4",
                                "Content-Length": "4", "ETag": '"' + digest + '"'}
            if method == "PATCH":
                response.headers["X-Myce-Verified-Upload"] = digest
            return response
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder, "input")
            source.write_bytes(b"data")
            with patch.object(client, "_call", return_value={"id": "issued"}) as claim, \
                 patch.object(client, "_file_request", side_effect=request):
                ref = client.upload_file(source, project="demo", class_="experiment")
            claim.assert_called_once_with("POST", "/api/files/input-claims", {"project": "demo", "class": "experiment", "file": ref})
        self.assertEqual(calls, ["HEAD", "POST", "PATCH"])

    def test_capacity_retries_patch_from_durable_offset_within_deadline(self):
        for refusal in ("POST", "PATCH", "persistent PATCH"):
            with self.subTest(refusal=refusal):
                clock = Clock()
                client = Client(token="fixture", transfer_timeout=2)
                client._clock, client._jitter = clock, lambda: 0
                digest = hashlib.sha256(b"data").hexdigest()
                offsets = []

                def request(method, endpoint, data=None, headers=None, **kwargs):
                    self.assertEqual(headers["X-Myce-Input-Upload"], "1")
                    self.assertEqual(kwargs["deadline"], 2)
                    capacity = APIError(507, '{"code":"file_store_capacity"}')
                    if method == "HEAD":
                        raise APIError(404, "missing")
                    reply = io.BytesIO()
                    if method == "POST":
                        if refusal == "POST":
                            raise capacity
                        reply.headers = {"Upload-Length": "4", "Upload-Offset": "2" if offsets else "0"}
                    else:
                        offset = int(headers["Upload-Offset"])
                        self.assertEqual(data.read(int(headers["Content-Length"])), b"data"[offset:])
                        offsets.append(offset)
                        if len(offsets) == 1 or refusal == "persistent PATCH":
                            raise capacity
                        reply.headers = {"Upload-Offset": "4", "X-Myce-Verified-Upload": digest}
                    return reply

                with tempfile.TemporaryDirectory() as folder:
                    source = Path(folder, "input")
                    source.write_bytes(b"data")
                    with patch.object(client, "_file_request", side_effect=request):
                        if refusal == "POST":
                            with self.assertRaises(APIError) as caught:
                                client.upload_file(source)
                            self.assertEqual(caught.exception.status, 507)
                            self.assertEqual(clock.sleeps, [])
                        elif refusal == "persistent PATCH":
                            with self.assertRaises(TransferStalledError):
                                client.upload_file(source)
                            self.assertEqual(clock.now, 2)
                            self.assertEqual(offsets[0], 0)
                            self.assertTrue(all(offset == 2 for offset in offsets[1:]))
                        else:
                            self.assertEqual(client.upload_file(source)["sha256"], digest)
                            self.assertTrue(clock.sleeps)
                            self.assertEqual(offsets, [0, 2])

    @unittest.skipUnless(os.name == "posix", "requires the shared file-lock rate limiter")
    def test_upload_bodies_share_the_quiet_rate(self):
        with tempfile.TemporaryDirectory() as folder, \
             patch.object(quiet, "_path", side_effect=Path(folder).joinpath), \
             patch.object(quiet, "_seen", (float("-inf"), None)), \
             patch.object(quiet, "time") as clock:
            year_end = 1798761599  # 2026-12-31 23:59:59 UTC
            clock.time.return_value = year_end
            clock.time_ns.return_value = year_end * 1_000_000_000
            clock.monotonic.return_value = 0
            Path(folder, "quiet.json").write_text(json.dumps({
                "until": year_end + 1, "bytes_per_second": 1_000_000,
            }))

            first = _UploadBody(lambda n: b"x" * n, 20_000, lambda: None)
            second = _UploadBody(lambda n: b"y" * n, 20_000, lambda: None)

            def read_body(body):
                return [body.read(20_000) for _ in range(3)]

            with ThreadPoolExecutor(2) as threads:
                self.assertEqual(list(threads.map(read_body, (first, second))), [
                    [b"x" * 10_000, b"x" * 10_000, b""],
                    [b"y" * 10_000, b"y" * 10_000, b""],
                ])
            clock.sleep.assert_has_calls([call(0), call(.01), call(.02), call(.03)], any_order=True)

            clock.time.return_value = year_end + 1
            clock.time_ns.return_value += 1_000_000_000
            clock.monotonic.return_value = 1
            clock.sleep.reset_mock()
            body = _UploadBody(lambda n: b"x" * n, 20_000, lambda: None)
            self.assertEqual(body.read(20_000), b"x" * 20_000)
            clock.sleep.assert_not_called()

    def test_concurrent_pinned_uploads_claim_separately_and_send_once(self):
        client = Client(token="fixture", transfer_timeout=10)
        sha = hashlib.sha256(b"data").hexdigest()
        sent, checked = [], set()
        published = threading.Event()
        joined = threading.Barrier(3, timeout=5)
        local = threading.local()

        def rendezvous():
            if not getattr(local, "joined", False):
                local.joined = True
                joined.wait()

        def wait(event, remaining):
            rendezvous()
            return event.wait(remaining)

        def request(method, endpoint, data=None, headers=None, **kwargs):
            response = io.BytesIO()
            response.headers = {"Content-Length": "4", "ETag": '"' + sha + '"', "Upload-Length": "4",
                                "Upload-Offset": "4" if method == "PATCH" else "0"}
            if "/blobs/" in endpoint:
                checked.add(headers["X-Myce-Input-Claim"])
                if not published.is_set():
                    raise APIError(404, "missing")
            if method == "PATCH":
                sent.append(data.read(4))
                rendezvous()
                published.set()
            return response

        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder, "shard")
            source.write_bytes(b"data")
            client._await = wait
            with patch.object(client, "_call", side_effect=[{"id": c} for c in "abc"]), \
                 patch.object(client, "_file_request", side_effect=request), ThreadPoolExecutor(3) as threads:
                futures = [threads.submit(client.upload_file, source, project="demo", class_=kind, expected_sha256=sha)
                           for kind in ("interactive", "eval", "interactive")]
                self.assertEqual([f.result() for f in futures], [dict(sha256=sha, size_bytes=4)] * 3)
        self.assertEqual(checked, set("abc"))
        self.assertEqual(sent, [b"data"])

    def test_upload_republishes_expired_content(self):
        client = Client(token="fixture")
        body = b"republished input"
        sha = hashlib.sha256(body).hexdigest()
        blob = "/api/files/blobs/" + sha
        upload = "/api/files/uploads/" + sha
        calls = []

        def request(method, endpoint, data=None, headers=None, **_):
            calls.append((method, endpoint))
            if method == "POST":
                self.assertIn("purpose am9iLWlucHV0", headers["Upload-Metadata"])
            if (method, endpoint) == ("HEAD", blob) and calls.count(("HEAD", blob)) <= 2:
                raise APIError(410, '{"code":"result_expired","error":"expired"}')
            if method == "PATCH":
                self.assertEqual(data.read(int(headers["Content-Length"])), body)
            response = io.BytesIO()
            response.headers = {"Upload-Offset": str(len(body) if method == "PATCH" else 0),
                                "Upload-Length": str(len(body)), "Content-Length": str(len(body)), "ETag": '"' + sha + '"'}
            if method == "POST":
                response.headers = {}  # Older queues require a separate progress lookup.
            return response

        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder, "input")
            source.write_bytes(body)
            with patch.object(client, "_file_request", side_effect=request):
                self.assertEqual(client.upload_file(source), {"sha256": sha, "size_bytes": len(body)})
        self.assertEqual(calls, [("HEAD", blob), ("POST", "/api/files/uploads/"), ("HEAD", blob),
                                 ("HEAD", upload), ("PATCH", upload), ("HEAD", blob)])

    def test_missing_upload_reconciles_verified_blob_or_retries_within_deadline(self):
        for phase in ("HEAD", "PATCH"):
            for outcome in ("published", "pending", "absent", "wrong_hash", "wrong_size", "unavailable",
                            "probe_interrupted", "offset", "conflict"):
                with self.subTest(phase=phase, outcome=outcome):
                    clock = Clock()
                    client = Client(token="fixture", transfer_timeout=2)
                    client._clock, client._jitter = clock, lambda: 0
                    digest = hashlib.sha256(b"data").hexdigest()
                    ref = {"sha256": digest, "size_bytes": 4}
                    calls, published = [], False
                    failures = 0
                    probe_failed = False

                    def request(method, endpoint, data=None, headers=None, **kwargs):
                        nonlocal failures, published, probe_failed
                        self.assertEqual(kwargs["deadline"], 2)
                        calls.append((method, endpoint))
                        reply = io.BytesIO()
                        reply.headers = {"Upload-Offset": str(4 if method == "PATCH" else 0), "Upload-Length": "4",
                                         "Content-Length": "4", "ETag": '"' + digest + '"'}
                        if method == "POST" and phase == "HEAD":
                            reply.headers = {}
                        if "/blobs/" in endpoint:
                            if not published:
                                raise APIError(404, "missing")
                            if outcome == "probe_interrupted" and not probe_failed:
                                probe_failed = True
                                raise URLError("lost verification response")
                            if outcome == "wrong_hash":
                                reply.headers["ETag"] = '"' + "0" * 64 + '"'
                            if outcome == "wrong_size":
                                reply.headers["Content-Length"] = "3"
                            if outcome == "unavailable":
                                raise APIError(503, '{"code":"file_blob_unavailable","error":"unavailable"}')
                        elif method == phase and "/uploads/" in endpoint and method != "POST":
                            failures += 1
                            if failures == 1 or outcome == "absent":
                                if outcome == "offset":
                                    raise APIError(409, '{"code":"file_upload_offset_mismatch"}')
                                if outcome == "conflict":
                                    raise APIError(409, '{"code":"file_upload_conflict"}')
                                published = outcome not in ("pending", "absent")
                                raise APIError(404, '{"code":"file_upload_not_found","error":"missing"}')
                        if method == "PATCH":
                            self.assertEqual(data.read(int(headers["Content-Length"])), b"data")
                            published = True
                        return reply

                    with tempfile.TemporaryDirectory() as folder:
                        source = Path(folder, "input")
                        source.write_bytes(b"data")
                        with patch.object(client, "_file_request", side_effect=request):
                            if outcome == "absent":
                                with self.assertRaises(TransferStalledError):
                                    client.upload_file(source)
                                self.assertEqual(clock.now, 2)
                            elif outcome in ("wrong_hash", "wrong_size"):
                                with self.assertRaisesRegex(ValueError, "identity mismatch"):
                                    client.upload_file(source)
                                self.assertFalse(clock.sleeps)
                            elif outcome in ("unavailable", "conflict"):
                                with self.assertRaises(APIError) as caught:
                                    client.upload_file(source)
                                self.assertEqual(caught.exception.code, "file_upload_conflict" if outcome == "conflict"
                                                 else "file_blob_unavailable")
                                self.assertFalse(clock.sleeps)
                            else:
                                self.assertEqual(client.upload_file(source), ref)
                                self.assertEqual(len(clock.sleeps), int(outcome in ("pending", "probe_interrupted", "offset")))
                    self.assertEqual(calls[-1][0], phase if outcome == "conflict" else "HEAD")

    def test_completed_retry_rejects_changed_source_even_if_restored_after_send(self):
        for changed, restore in ((b"evil", True), (b"dat", True), (b"data!", False)):
            with self.subTest(changed=changed, restore=restore), tempfile.TemporaryDirectory() as folder:
                source = Path(folder, "input")
                source.write_bytes(b"data")
                digest = hashlib.sha256(b"data").hexdigest()
                client = Client(token="fixture")
                published = False
                sent = []

                def request(method, endpoint, data=None, headers=None, **_):
                    nonlocal published
                    reply = io.BytesIO()
                    reply.headers = {"Content-Length": "4", "ETag": '"' + digest + '"',
                                     "Upload-Length": "4", "Upload-Offset": "0"}
                    if "/blobs/" in endpoint:
                        if not published:
                            raise APIError(404, "missing")
                    elif method == "POST":
                        # Identity was computed before any requests. Change the
                        # opened source before its PATCH body is captured.
                        source.write_bytes(changed)
                    elif method == "PATCH":
                        sent.append(data.read(int(headers["Content-Length"])))
                        self.assertEqual(sent[-1], changed[:4])
                        # Another uploader completes the original bytes. A fresh
                        # rehash after the 404 must not hide what this one sent.
                        published = True
                        if restore:
                            source.write_bytes(b"data")
                        raise APIError(404, '{"code":"file_upload_not_found","error":"missing"}')
                    return reply

                with patch.object(client, "_file_request", side_effect=request), \
                     self.assertRaisesRegex(ValueError, "source size or SHA-256 mismatch"):
                    client.upload_file(source)
                self.assertEqual(sent, [changed[:4]])
                self.assertTrue(published)
                # Qualification pins the bytes before the first request.
                # The same race must fail before the changed bytes leave.
                source.write_bytes(b"data")
                published = False
                sent.clear()
                with patch.object(client, "_file_request", side_effect=request), \
                     self.assertRaisesRegex(ValueError, "source size or SHA-256 mismatch"):
                    client.upload_file(source, expected_sha256=digest)
                self.assertFalse(sent)
                self.assertFalse(published)

    def test_keyed_submit_wait_and_terminal_failure(self):
        client = Client(token="fixture")
        clock = client._clock = Clock()
        with self.assertRaisesRegex(ValueError, "submission_key"):
            client.submit_and_wait({"project": "demo"})
        spec = {"project": "demo", "submission_key": "stable"}

        def accept(*args, **kwargs):
            clock.now += 2
            return {"id": "original"}

        with patch.object(client, "submit", side_effect=accept) as submit, \
             patch.object(client, "wait", return_value={"id": "original", "state": "failed"}) as wait:
            self.assertEqual(client.submit_and_wait(spec, timeout=5)["state"], "failed")
        submit.assert_called_once_with(spec, timeout=5, notify=None)
        wait.assert_called_once_with("original", timeout=3)

    def test_lost_response_retries_same_key_but_conflict_does_not(self):
        client = Client(token="fixture")
        spec = {"project": "demo", "submission_key": "stable"}
        # Retry ownership now lives in submit itself, shared by both entry points.
        with patch.object(client, "_call", side_effect=[ConnectionResetError("lost response"), {"id": "original"}]) as submit:
            with patch.object(client, "wait", return_value={"id": "original", "state": "succeeded"}):
                client.submit_and_wait(spec, notify="orch")
                self.assertEqual(submit.call_count, 2)
                first, second = submit.call_args_list
                self.assertEqual(first.args, second.args)
                self.assertEqual(first.kwargs["headers"], second.kwargs["headers"])
                self.assertIsNone(second.kwargs["timeout"])
                self.assertEqual(submit.call_args.args[1], "/api/jobs/notify")
                self.assertEqual(submit.call_args.kwargs["headers"], {"X-Myce-Completion-Target": "orch"})
        with patch.object(client, "_call", side_effect=APIError(409, "conflict")) as submit:
            with self.assertRaises(APIError):
                client.submit_and_wait(spec)
            self.assertEqual(submit.call_count, 1)

    def test_artifact_verification_and_explicit_destination(self):
        client = Client(token="fixture")
        body = b'actual accepted bytes'
        ref = {"sha256": hashlib.sha256(body).hexdigest(), "size_bytes": len(body)}
        job = {"state": "succeeded", "output_refs": {"../../worker-path": ref}}
        with tempfile.TemporaryDirectory() as folder:
            dest = Path(folder, "chosen-result")
            dest.write_bytes(b"prior app result")
            with patch.object(client, "get", return_value=job):
                with patch.object(client, "_file_request", return_value=io.BytesIO(body)) as request:
                    self.assertEqual(client.download_result("job", "../../worker-path", dest), dest)
                    self.assertEqual(dest.read_bytes(), body)
                    self.assertEqual(request.call_args.args, ("GET", "/api/files/blobs/" + ref["sha256"]))
                for corrupt in (b'corrupt', body + b'extra'):
                    with patch.object(client, "_file_request", return_value=io.BytesIO(corrupt)):
                        with self.assertRaisesRegex(ValueError, "artifact"):
                            client.download_result("job", "../../worker-path", dest)
                    self.assertEqual(dest.read_bytes(), body)
                self.assertEqual(list(Path(folder).iterdir()), [dest])
            for state in ("queued", "running", "failed", "cancelled"):
                with patch.object(client, "get", return_value={**job, "state": state}):
                    with self.assertRaises(APIError) as caught:
                        client.download_result("job", "../../worker-path", dest)
                    self.assertEqual((caught.exception.status, caught.exception.code), (409, "request_stale"))

    def test_missing_result_errors_are_typed(self):
        client = Client(token="fixture")
        with patch.object(client, "get", return_value={"state": "succeeded", "files_expired": True}):
            with self.assertRaises(APIError) as caught:
                client.download_result("job", "result", "unused")
            self.assertEqual((caught.exception.status, caught.exception.code), (410, "result_expired"))
        with patch.object(client, "_call", side_effect=APIError(404, '{"code":"job_unknown","error":"job is unknown"}')):
            with self.assertRaises(APIError) as caught:
                client.download_result("missing", "result", "unused")
            self.assertEqual((caught.exception.status, caught.exception.code), (404, "job_unknown"))
        with patch.object(client, "get", return_value={"state": "succeeded", "output_refs": {}}):
            with self.assertRaises(APIError) as caught:
                client.download_result("job", "missing", "unused")
            self.assertEqual((caught.exception.status, caught.exception.code), (404, "artifact_unknown"))

    def test_rejects_invalid_artifact_identity(self):
        client = Client(token="fixture")
        with patch.object(client, "get", return_value={"state": "succeeded", "output_refs": {"result": {"sha256": "../escape", "size_bytes": 3}}}):
            with self.assertRaisesRegex(ValueError, "identity"):
                client.download_result("job", "result", "unused")

    def test_run_uploads_submits_and_downloads_in_one_call(self):
        client = Client(token="fixture")
        ref = {"sha256": "a" * 64, "size_bytes": 1}
        job = {"id": "12345678abcdef", "state": "succeeded", "output_refs": {"result.json": ref}}
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(client, "upload_file", return_value=ref) as upload, \
                 patch.object(client, "submit_and_wait", return_value=job) as submit, \
                 patch.object(client, "_download_ref") as download:
                self.assertEqual(client.run("example@1", inputs={"input.json": "local.json"},
                    outputs=directory, project="demo", class_="batch", key="stable", timeout=5, notify="orch"), job)
                upload.assert_called_once_with("local.json", project="demo", class_="batch")
                submit.assert_called_once_with({"name": "example@1", "project": "demo", "class": "batch",
                    "extension": "example@1", "submission_key": "stable", "authoring_origin": "extension", "files": {"input.json": ref}},
                    timeout=5, notify="orch")
                download.assert_called_once_with(ref, Path(directory).absolute() / "result.json")

    def test_run_consumes_whole_parent_binding(self):
        client = Client(token="fixture")
        after = {"job": "producer", "outputs": {"first/input": "first/out"}}
        binding = {"state": "ready", "executions": {"first": {"id": "wave", "attempt": 2}}}
        job = {"id": "gather", "state": "succeeded", "dependency": binding}
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(client, "_call", return_value={"id": "gather"}) as submit, \
                 patch.object(client, "wait", return_value=job):
                result = client.run("example@1", inputs={}, outputs=directory,
                                    project="demo", key="whole", after=after)
        self.assertEqual(submit.call_args.args[2]["after"], after)
        self.assertEqual(result["dependency"]["executions"]["first"], {"id": "wave", "attempt": 2})

    def test_run_failed_job_points_to_logs_and_never_downloads(self):
        client = Client(token="fixture")
        with patch.object(client, "submit_and_wait", return_value={"id": "12345678abcdef", "state": "failed", "attempt": 1, "reason": "execution failed"}), \
             patch.object(client, "_download_ref") as download:
            with self.assertRaises(APIError) as caught:
                client.run("example@1", inputs={}, outputs="results", project="demo", key="stable")
            self.assertEqual(caught.exception.code, "job_failed")
            self.assertEqual(caught.exception.job_id, "12345678abcdef")
            self.assertNotIn("HTTP", str(caught.exception))
            self.assertIn("myce logs 12345678", str(caught.exception))
            download.assert_not_called()

    def test_run_before_launch_uses_terminal_action_without_traceback(self):
        client = Client(token="fixture")
        for state, action in (("failed", "use accepted upstream outputs"), ("cancelled", "check the producer"), ("failed", "")):
            job = dict(id="consumer", state=state, attempt=0, reason=f"upstream {state}", next=action)
            with patch.object(client, "submit_and_wait", return_value=job), self.assertRaises(APIError) as caught:
                client.run("example@1", inputs={}, outputs="results", project="demo", key="stable")
            self.assertIn(action or "myce status consumer", str(caught.exception))
            self.assertNotIn("myce logs", str(caught.exception))

    def test_run_rejects_unsafe_paths(self):
        client = Client(token="fixture")
        with patch.object(client, "upload_file") as upload:
            for name in ("../escape", "/absolute", "a/../b", "a\\b", "a:b"):
                with self.assertRaisesRegex(ValueError, "relative"):
                    client.run("example@1", inputs={name: "local"}, outputs="results", project="demo", key="stable")
            upload.assert_not_called()
        with tempfile.TemporaryDirectory() as directory:
            for name in ("../escape", "/absolute", "a/../b", "a\\b", "a:b"):
                with patch.object(client, "submit_and_wait", return_value={"id": "job", "state": "succeeded", "output_refs": {name: {}}}), \
                     patch.object(client, "_download_ref") as download:
                    with self.assertRaisesRegex(ValueError, "relative"):
                        client.run("example@1", inputs={}, outputs=directory, project="demo", key="stable")
                    download.assert_not_called()
            Path(directory, "nested").symlink_to(Path(directory).parent, target_is_directory=True)
            with patch.object(client, "submit_and_wait", return_value={"id": "job", "state": "succeeded", "output_refs": {"nested/escape": {}}}):
                with self.assertRaisesRegex(ValueError, "symlink"):
                    client.run("example@1", inputs={}, outputs=directory, project="demo", key="stable")

    def test_wait_and_run_timeout_report_actual_reason_without_cancelling(self):
        client = Client(token="fixture")
        job = {"id": "12345678abcdef", "state": "queued",
               "reason": "no hypha has a qualified extension for this kind of work"}
        for run in (False, True):
            client._clock = Clock()
            with patch.object(client, "_wait_batch", side_effect=pending_long_poll(client._clock, job)), \
                 patch.object(client, "submit", return_value=job), \
                 patch.object(client, "cancel_submission") as cancel:
                with self.assertRaises(TimeoutError) as caught:
                    if run:
                        client.run("sample@1", inputs={}, outputs="unused", project="demo", key="key", timeout=.05)
                    else:
                        client.wait(job["id"], timeout=.05)
                for expected in (job["id"], "still queued", job["reason"]):
                    self.assertIn(expected, str(caught.exception))
                cancel.assert_not_called()
                self.assertEqual(job["state"], "queued")

    def test_verbose_wait_and_log_follow_render_identical_holds(self):
        for code, owner in (("darwin_job_repair", "mycelium"), ("darwin_job_cleanup", "operator"),
                            ("cant_run_anywhere", "consumer"), ("machine_off", "operator")):
            client = Client(token="fixture")
            client._clock = Clock()
            deadline = "2099-01-02T03:04:05Z" if code in {"darwin_job_repair", "machine_off"} else None
            hold = dict(code=code, owner=owner, detail="fixture detail", next="fixture action",
                        deadline=deadline, scope="fixture scope")
            job = dict(id="example", state="queued", hold=hold)
            want = f"{code} (owner {owner}) on fixture scope: fixture detail"
            if code == "machine_off":
                want += f" (scheduled return {deadline})"
            want += "; next: fixture action"
            for verbose in (False, True):
                with patch.object(client, "_wait_batch", side_effect=pending_long_poll(client._clock, job)), \
                     patch("sys.stderr", new_callable=io.StringIO) as err:
                    with self.assertRaises(TimeoutError) as caught:
                        client.wait(job["id"], timeout=1, verbose=verbose)
                    self.assertIn(want, str(caught.exception))
                    expected = f"example queued. {want}\n" if verbose or owner == "consumer" else ""
                    self.assertEqual(err.getvalue(), expected)
            parent = dict(id="example", state="queued", piece_holds=[dict(count=2, hold=hold)])
            with patch.object(client, "_read_job", side_effect=[job, job, parent, dict(id="example", state="succeeded")]), \
                 patch.object(client, "_call", return_value=[]), patch("sys.stderr", new_callable=io.StringIO) as err:
                self.assertEqual(list(client.logs(job["id"], follow=True)), [])
                self.assertEqual(err.getvalue(), f"example queued. {want}\nexample queued. 2 pieces: {want}\n")

    def test_expired_wait_uses_recovery_instead_of_live_action(self):
        client = Client(token="fixture")
        hold = dict(code="waiting_on_upstream", owner="mycelium", detail="producer",
                    next="nothing: it starts when the producer is accepted")
        for fields in (dict(hold=hold), dict(piece_holds=[dict(count=1, hold=hold)])):
            job = dict(id="example", state="failed", next="after recovery, resubmit with --supersedes example", **fields)
            with patch.object(client, "_wait_batch", return_value=([job], 0)), patch.object(client, "_read_job", return_value=job), \
                 patch("sys.stderr", new_callable=io.StringIO) as err:
                self.assertEqual(client.wait(job["id"]), job)
                self.assertEqual(err.getvalue(), "")
                self.assertEqual(client.wait(job["id"], verbose=True), job)
                self.assertIn(hold["code"], err.getvalue())
                self.assertIn(job["next"], err.getvalue())
                self.assertNotIn(hold["next"], err.getvalue())

    def test_wait_timeout_for_running_job_does_not_claim_waiting_for_hypha(self):
        client = Client(token="fixture")
        job = {"id": "12345678abcdef", "state": "running"}
        client._clock = Clock()
        with patch.object(client, "_wait_batch", side_effect=pending_long_poll(client._clock, job)):
            with self.assertRaises(TimeoutError) as caught:
                client.wait(job["id"], timeout=.05)
        message = str(caught.exception)
        self.assertIn("still running", message)
        self.assertNotIn("waiting for a hypha", message)

    def test_upload_ignores_out_of_range_quiet_state(self):
        with tempfile.TemporaryDirectory() as folder, \
             patch.object(quiet, "_path", side_effect=Path(folder).joinpath), \
             patch.object(quiet, "time") as clock:
            clock.time.return_value = 1_800_000_000
            clock.time_ns.return_value = 1_800_000_000_000_000_000
            clock.monotonic.return_value = 0
            state = Path(folder)
            for rate in ("1e309", str(2**63)):
                with self.subTest(rate=rate), patch.object(quiet, "_seen", (float("-inf"), None)):
                    (state / "quiet.next").unlink(missing_ok=True)
                    (state / "quiet.json").write_text(
                        f'{{"until": 1800000060, "bytes_per_second": {rate}}}'
                    )
                    body = _UploadBody(io.BytesIO(b"payload").read, 7, lambda: None)
                    self.assertEqual(body.read(3), b"pay")
                    self.assertEqual(body.read(4), b"load")
                    self.assertFalse((state / "quiet.next").exists())
