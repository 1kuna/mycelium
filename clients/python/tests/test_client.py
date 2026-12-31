import base64
import fcntl
import hashlib
import http.client
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import re
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from mycelium import APIError, Checkpoint, Client, EntryFailedError, EntryInterrupted, EntryPreparationError, ModelNotLoadedError, StopSignal

ROOT = Path(__file__).resolve().parents[3]

class Reply(io.BytesIO):
    def __init__(self, body=b"", length=None):
        super().__init__(body)
        self.headers = {} if length is None else {"Content-Length": str(length)}


# #218: a nominal 0.4 s sleep measured 0.50–0.53 s in Darwin workers.
# Separate the phases: old API timeout (0.2 s) < header delay < idle budget
# < genuine stall. Three header periods leave scheduling room; the true stall
# stays beyond both the idle deadline and the proportional completion bound.
SLOW_HEADER_DELAY = 0.4
TRANSFER_IDLE_BUDGET = 3 * SLOW_HEADER_DELAY
GENUINE_STALL_DELAY = 4 * TRANSFER_IDLE_BUDGET
STALL_COMPLETION_BOUND = 3 * TRANSFER_IDLE_BUDGET


class FileTransferTimeoutTests(unittest.TestCase):
    """#218: streamed results have progress budgets, not a whole-request timeout."""

    def serve(self, body, *, stall):
        import hashlib
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        ref = {"sha256": hashlib.sha256(body).hexdigest(), "size_bytes": len(body)}

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                if self.path == "/api/jobs/job":
                    reply = json.dumps({"id": "job", "state": "succeeded", "output_refs": {"result": ref}}).encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(reply)))
                    self.end_headers()
                    self.wfile.write(reply)
                    return
                time.sleep(SLOW_HEADER_DELAY)  # The queue rehashes before replying.
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                chunk = len(body) // 10
                for i in range(10):
                    if stall and i == 5:
                        time.sleep(GENUINE_STALL_DELAY)
                        return
                    self.wfile.write(body[i * chunk:(i + 1) * chunk])
                    self.wfile.flush()
                    time.sleep(0.06)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        # The old fixed client timeout is shorter than the header wait and stream.
        client = Client(f"http://127.0.0.1:{server.server_address[1]}", "fixture", timeout=0.2)
        client._transfer_idle = TRANSFER_IDLE_BUDGET
        return client

    def test_slow_stream_succeeds_and_stall_fails_typed(self):
        from mycelium import TransferStalledError
        body = b"frame" * 2000
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "result"
            self.serve(body, stall=False).download_result("job", "result", destination)
            self.assertEqual(destination.read_bytes(), body)
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "result"
            start = time.monotonic()
            with self.assertRaises(TransferStalledError) as caught:
                self.serve(body, stall=True).download_result("job", "result", destination)
            self.assertLess(time.monotonic() - start, STALL_COMPLETION_BOUND)
            self.assertEqual(caught.exception.code, "result_download_failed")
            self.assertIn("result_download_failed", str(caught.exception))
            self.assertEqual(os.listdir(directory), [])

    def test_download_verifies_all_bytes_when_response_ends_early(self):
        requests = []
        ref = {"sha256": hashlib.sha256(b"result").hexdigest(), "size_bytes": 6}

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def do_GET(self):
                requests.append(self.headers.get("Range"))
                self.send_response(200)
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(b"6\r\nresult\r\n")
                self.close_connection = True

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = Client(f"http://127.0.0.1:{server.server_address[1]}", "fixture", transfer_timeout=5)
        with tempfile.TemporaryDirectory() as directory:
            job = {"state": "succeeded", "output_refs": {"result": ref}}
            self.assertEqual(client.download_results(job, directory)["result"].read_bytes(), b"result")
        self.assertEqual(requests, [None])

    def test_progressing_chunked_upload_succeeds(self):
        import hashlib
        import socket
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        body = b"data" * (1024 * 1024)  # The reported 4 MiB sendall failure.
        received = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_PATCH(self):
                remaining = int(self.headers["Content-Length"])
                digest = hashlib.sha256()
                while remaining:
                    # Pace 16 reads over the same nominal 2.56 s. Darwin
                    # coalesces tiny sleeps in background workers. With 512
                    # sleeps the already buffered tail alone exceeded idle.
                    chunk = self.rfile.read(min(256 * 1024, remaining))
                    if not chunk:
                        return
                    digest.update(chunk)
                    remaining -= len(chunk)
                    time.sleep(0.16)
                received.append(digest.hexdigest())
                self.send_response(204)
                self.end_headers()

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # Bound both sides. A large receive window can acknowledge most of
        # the upload at once, then go silent while the handler drains it.
        server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        client = Client(f"http://127.0.0.1:{server.server_address[1]}", "fixture", timeout=0.2)
        client._transfer_idle = TRANSFER_IDLE_BUDGET
        connect = http.client.HTTPConnection.connect

        def small_send_buffer(connection):
            connect(connection)
            connection.sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)

        start = time.monotonic()
        with patch.object(http.client.HTTPConnection, "connect", small_send_buffer):
            with client._file_request("PATCH", "/upload", body) as response:
                self.assertEqual(response.status, 204)
        self.assertGreater(time.monotonic() - start, client._transfer_idle)
        self.assertEqual(received, [hashlib.sha256(body).hexdigest()])


class ClientTests(unittest.TestCase):
    def test_download_results_reads_pieces_from_legacy_fan_out(self):
        payload = b"accepted output"
        ref = {"sha256": hashlib.sha256(payload).hexdigest(), "size_bytes": len(payload)}
        jobs = {
            "parent": {"id": "parent", "state": "succeeded", "fan_out": {"children": ["child"]}},
            "child": {"id": "child", "state": "succeeded", "output_refs": {"out.txt": ref},
                      "batch": {"parent": "parent", "pieces": [{"key": "part"}]}},
        }
        client = Client(url="http://127.0.0.1:1", token="test-only")

        def response(request, **_):
            body = json.dumps(jobs[request.full_url.rsplit("/", 1)[1]]).encode()
            return Reply(body, len(body))

        with tempfile.TemporaryDirectory() as root, patch.object(client, "_urlopen", side_effect=response), patch.object(
                client, "_file_request", side_effect=lambda *_, **__: Reply(payload, len(payload))):
            downloaded = client.download_results("parent", root)
            self.assertEqual(list(downloaded), ["part/out.txt"])
            self.assertEqual(downloaded["part/out.txt"].read_bytes(), payload)

    def test_job_reply_invalid(self):
        client = Client(token="test-only")
        for body in (b'{"jobs":[{"id":"fixture","state":"succeeded"}]}',
                     b'{"id":"","state":"succeeded"}',
                     b'{"id":"fixture","state":""}',
                     b"<html>wrong endpoint</html>",
                     b'{"id":"fixture","state":tru',
                     b"\xff",
                     b""):
            for read in (client.get, client.wait):
                with self.subTest(body=body, read=read.__name__):
                    with patch.object(client, "_urlopen", side_effect=lambda *_, **__: Reply(body, len(body))), patch(
                            "mycelium.client.time.sleep", side_effect=AssertionError("invalid reply was polled")):
                        with self.assertRaises(APIError) as caught:
                            read("fixture")
                        self.assertEqual(caught.exception.code, "job_reply_invalid")

    def test_submit_requires_job_id(self):
        client = Client("https://queue.invalid", "test-only")
        for body in (b"{}", b"null", b'{"id":""}', b'{"id":1}'):
            with self.subTest(body=body), patch.object(client, "_urlopen", return_value=Reply(body)) as request:
                with self.assertRaisesRegex(APIError, "missing a job ID") as caught:
                    client.submit({"project": "sample", "submission_key": "same-intent"})
                self.assertEqual(caught.exception.code, "job_reply_invalid")
                request.assert_called_once()

    def test_job_reply_truncated(self):
        class Dropped(Reply):
            def read(self, *_):
                raise http.client.IncompleteRead(b'{"id":"fixture"')
        short = b'{"id":"fixture","state":tru'
        bodies = [Dropped(), Reply(short, len(short) + 2), Reply(b'{"jobs":[{"id":"fixture","state":"succeeded","revision":1}]}'), Reply(b'{"id":"fixture","state":"succeeded"}')]
        client = Client(token="test-only")
        with patch.object(client, "_urlopen", side_effect=lambda *_, **__: bodies.pop(0)), patch("mycelium.client.time.sleep"):
            self.assertEqual(client.wait("fixture")["state"], "succeeded")
        # Ordinary reads now share wait's cutover recovery policy.
        bodies = [Dropped(), Reply(short, len(short) + 2), Reply(b'{"id":"fixture","state":"succeeded"}')]
        with patch.object(client, "_urlopen", side_effect=lambda *_, **__: bodies.pop(0)), patch("mycelium.client.time.sleep"):
            self.assertEqual(client.get("fixture")["state"], "succeeded")

    def test_job_reply_unauthorized_truncated_body_not_retried(self):
        class Dropped(io.BytesIO):
            def read(self, *_):
                raise http.client.IncompleteRead(b'{"code":"unauth')
        client = Client(token="test-only")
        response = HTTPError("http://queue/api/jobs/job", 401, "Unauthorized", {}, Dropped())
        with patch.object(client, "_urlopen", side_effect=response), patch(
                "mycelium.client.time.sleep", side_effect=AssertionError("authentication failure was polled")):
            with self.assertRaises(http.client.IncompleteRead):
                client.wait("job")

    def test_installed_libressl_requires_openssl(self):
        with patch("ssl.OPENSSL_VERSION", "LibreSSL 2.8.3"):
            with patch("mycelium.installed.installed_authority") as authority:
                authority.return_value = ("https://queue.invalid", "fixture", object())
                with self.assertRaisesRegex(RuntimeError, r"requires OpenSSL \(3 recommended\); macOS system LibreSSL is unsupported") as raised:
                    Client.from_installed()
                from mycelium import UnsupportedTLSRuntimeError
                self.assertIsInstance(raised.exception, UnsupportedTLSRuntimeError)
                self.assertIn("LibreSSL", str(raised.exception))
                authority.assert_not_called()
        with patch("ssl.OPENSSL_VERSION", "OpenSSL 3.5.0"):
            with patch("mycelium.installed.installed_authority", return_value=(
                    "https://queue.invalid", "fixture", object())):
                self.assertEqual(Client.from_installed().url, "https://queue.invalid")

    def test_installed_defers_to_dev_session(self):
        session = {"MYCE_DEV_SESSION_ROOT": "/dev-session", "MYCE_QUEUE": "http://127.0.0.1:9/",
                   "MYCE_TOKEN": "dev-session-token"}
        with patch.dict(os.environ, session), patch("ssl.OPENSSL_VERSION", "LibreSSL 2.8.3"), patch(
                "mycelium.installed.installed_authority", side_effect=AssertionError("installed authority read")):
            client = Client.from_installed()
            for missing in ("MYCE_QUEUE", "MYCE_TOKEN"):
                with patch.dict(os.environ, {missing: ""}), self.assertRaisesRegex(ValueError, "dev session"):
                    Client.from_installed()
        self.assertEqual((client.url, client.token, client._authority), ("http://127.0.0.1:9", "dev-session-token", "environment"))

    def test_installed_finds_the_queue_after_it_moved(self):
        from transfer_tls import transfer_tls
        cert, key = transfer_tls(self)
        job = b'{"id":"job","state":"queued"}'

        class Moved(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(job)))
                self.end_headers()
                self.wfile.write(job)

            def log_message(self, *_):
                pass

        queue = ThreadingHTTPServer(("127.0.0.1", 0), Moved)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        queue.socket = context.wrap_socket(queue.socket, server_side=True)
        threading.Thread(target=queue.serve_forever, daemon=True).start()
        # One machine is off, and the process on another hangs: the system still
        # takes connections for it.
        with socket.socket() as off, socket.create_server(("127.0.0.1", 0)) as hangs, tempfile.TemporaryDirectory() as directory:
            off.bind(("127.0.0.1", 0))  # bound but not listening, so it refuses
            joining, config = Path(directory, "joining.json"), Path(directory, "config.json")
            saved = {"version": 1, "token": "fixture", "address": f"https://127.0.0.1:{off.getsockname()[1]}",
                     "fingerprint": hashlib.sha256(ssl.PEM_cert_to_DER_cert(cert.read_text())).hexdigest()}

            def save(**changes):
                joining.write_text(json.dumps({**saved, **changes}))
                joining.chmod(0o600)

            save()
            config.write_text(json.dumps({"joining_file": str(joining)}))
            try:
                client = Client.from_installed(config)
                # The worker heard of them since.
                save(others=[f"https://127.0.0.1:{port}" for port in (hangs.getsockname()[1], queue.server_port)])
                self.assertEqual(client.get("job")["state"], "queued")
            finally:
                queue.shutdown()
                queue.server_close()

    def test_job_reply_old_queue(self):
        client = Client(token="fixture")
        for body in (b"404 page not found", b'{"code":"job_unknown","error":"job is unknown"}'):
            for read in (client.get, client.wait):
                with self.subTest(body=body, read=read.__name__):
                    def missing(*args, **kwargs):
                        raise HTTPError("http://queue/api/jobs/job", 404, "Not Found", {}, io.BytesIO(body))
                    with patch.object(client, "_urlopen", side_effect=missing):
                        with self.assertRaises(APIError) as caught:
                            read("job")
                    self.assertEqual(caught.exception.status, 404)
                    if b"job_unknown" in body:
                        self.assertEqual(caught.exception.code, "job_unknown")
                    else:
                        self.assertEqual(caught.exception.code, "queue_upgrade_required")
                        self.assertIn("queue too old for this client; upgrade the queue first", str(caught.exception))

    def test_job_spec_invalid_message(self):
        reason = "needs.host_memory_gb must be finite and nonnegative"
        error = APIError(400, json.dumps({"code": "job_spec_invalid", "error": reason}))
        self.assertEqual(error.status, 400)
        self.assertEqual(error.code, "job_spec_invalid")
        self.assertEqual(str(error), "job_spec_invalid: " + reason)

    def test_ledger_snapshot_pagination_and_get_summary(self):
        client = Client(token="test-only")
        pages = [
            {"job_id": "job/one", "complete": True, "high_water": 2,
             "next": 1, "has_more": True, "entries": [{"sequence": 1}]},
            {"job_id": "job/one", "complete": True, "high_water": 2,
             "next": 2, "has_more": False, "entries": [{"sequence": 2}]},
        ]
        with patch.object(client, "_call", side_effect=pages) as call:
            first = client.ledger("job/one", limit=1)
            second = client.ledger("job/one", after=first["next"],
                                   high_water=first["high_water"], limit=1)
            self.assertEqual([p["sequence"] for page in (first, second)
                              for p in page["entries"]], [1, 2])
            self.assertEqual(call.call_args_list[0].args,
                             ("GET", "/api/jobs/job%2Fone/ledger?after=0&limit=1"))
            self.assertEqual(call.call_args_list[1].args,
                             ("GET", "/api/jobs/job%2Fone/ledger?after=1&limit=1&high_water=2"))
        job = {"id": "job", "state": "queued", "ledger": {"complete": True, "high_water": 0}}
        with patch.object(client, "_read_job", return_value=job):
            self.assertEqual(client.get("job")["ledger"], job["ledger"])
        with patch.object(client, "_call", side_effect=APIError(410, '{"code":"job_ledger_unavailable"}')):
            with self.assertRaises(APIError) as caught:
                client.ledger("expired")
            self.assertEqual(caught.exception.code, "job_ledger_unavailable")

    def test_cancellation_acknowledgements(self):
        client = Client(token="test-only")
        ack = {"job_id": None, "project": "test", "submission_key": "key",
               "state": "absent", "will_not_run": True,
               "release": "not_applicable", "acknowledged_at": "2026-10-17T12:00:00Z"}
        with patch.object(client, "_call", return_value=ack) as call:
            self.assertEqual(client.cancel_submission("test", "key"), ack)
            self.assertEqual(call.call_args.args, ("POST", "/api/jobs/cancel",
                             {"project": "test", "submission_key": "key"}))
            ack = {**ack, "job_id": "job/one", "state": "stopping", "release": "pending"}
            call.return_value = ack
            self.assertEqual(client.cancel("job/one"), ack)
            self.assertEqual(call.call_args.args, ("POST", "/api/jobs/job%2Fone/cancel", {}))
        self.assertEqual(APIError(404, '{"code":"job_unknown","will_not_run":null}').code, "job_unknown")

    def test_scoped_cancel_checks_project_and_sends_exact_id(self):
        client = Client(token="test-only")
        job = {"id": "job/one", "spec": {"project": "test"}}
        ack = {"job_id": "job/one", "project": "test", "state": "cancelled",
               "will_not_run": True, "release": "confirmed"}
        with patch.object(client, "get", return_value=job) as get, patch.object(client, "_call", return_value=ack) as call:
            with self.assertRaisesRegex(ValueError, "belongs to project 'test'"):
                client.cancel("job", project="other")
            call.assert_not_called()
            self.assertEqual(client.cancel("job", project="test"), ack)
            get.assert_called_with("job")
            self.assertEqual(call.call_args.args, ("POST", "/api/jobs/job%2Fone/cancel?project=test", {}))

    def test_pause_yield_and_resume(self):
        client = Client(token="test-only")
        with patch.object(client, "get", return_value={"attempt": 3, "pause_revision": 4}), patch.object(client, "_call", return_value={"state": "stopping"}) as call:
            self.assertEqual(client.pause("job/one", project="test", reason="capacity", yield_=True), {"state": "stopping"})
            self.assertEqual(call.call_args.args, ("POST", "/api/jobs/job%2Fone/pause", {
                "project": "test", "reason": "capacity", "yield": True,
                "confirm_restart": False, "if_attempt": 3,
            }))
            client.pause("job/one", project="test", reason="capacity", yield_=True,
                         confirm_restart=True, until="2027-01-01T00:00:00Z")
            self.assertTrue(call.call_args.args[2]["confirm_restart"])
            self.assertEqual(call.call_args.args[2]["until"], "2027-01-01T00:00:00Z")
            client.resume("job/one")
            self.assertEqual(call.call_args.args, ("POST", "/api/jobs/job%2Fone/resume", {"if_revision": 4}))
        with self.assertRaisesRegex(ValueError, "project"):
            client.pause("job", reason="capacity", yield_=True)
        with self.assertRaisesRegex(ValueError, "requires yield_"):
            client.pause("job", reason="capacity", confirm_restart=True)

    def test_log_pages_and_terminal_drain(self):
        client = Client(token="test-only")
        page = [{"seq": n, "attempt": 1, "text": str(n)} for n in range(1, 257)]
        responses = [page, [], [{"seq": 257, "attempt": 2, "text": "final"}]]
        with patch.object(client, "_call", side_effect=responses) as call:
            with patch.object(client, "_read_job", return_value={"state": "succeeded"}):
                chunks = list(client.logs("test", follow=True))
        self.assertEqual(len(chunks), 257)
        self.assertEqual(chunks[-1]["text"], "final")
        self.assertEqual(call.call_args_list[-1].args[1], "/api/jobs/test/logs?after=256")

    def test_logs_drains_large_queue_pages_without_follow(self):
        client = Client(token="test-only")
        page = [{"seq": n, "attempt": 1, "text": str(n)} for n in range(1, 1001)]
        final = {"seq": 1001, "attempt": 1, "text": "final"}
        with patch.object(client, "_call", side_effect=[page, [final]]) as call:
            chunks = list(client.logs("test"))
        self.assertEqual(len(chunks), 1001)
        self.assertEqual(chunks[-1], final)
        self.assertEqual(call.call_args_list[-1].args[1], "/api/jobs/test/logs?after=1000")

    def test_optional_imports_are_lazy(self):
        client = Client(token="test-only")
        with patch.dict(sys.modules, {"yaml": None}):
            with self.assertRaisesRegex(ImportError, "yaml"):
                client.submit_yaml("name: test")


class LocalFirstCheckpointTests(unittest.TestCase):
    def test_file_generation_respects_worker_disk_floor(self):
        from mycelium import CheckpointError
        unit = 4096
        total = (200 << 30) // unit
        available = (50 * 10**9 + (1 << 20)) // unit
        volume = os.statvfs_result((unit, unit, total, available, available, 0, 0, 0, 0, 255))
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-files-v1"}):
            checkpoint = Checkpoint(folder)
            with patch("mycelium.checkpoint.os.statvfs", return_value=volume):
                with self.assertRaises(CheckpointError) as refused:
                    with checkpoint.save_files(expected_bytes=2 << 20):
                        self.fail("writes were allowed below the worker disk floor")
            self.assertEqual(refused.exception.code, "checkpoint_local_capacity")
            self.assertIsNone(checkpoint.load_files())
            self.assertFalse(Path(folder, "generation-1").exists())

    def test_local_generation_sync_failure_keeps_previous_manifest(self):
        from mycelium import CheckpointError
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-first-v1"}):
            checkpoint = Checkpoint(folder)
            with patch.object(checkpoint, "_wait_accepted"):
                checkpoint.save({"step": 1})
                marker = Path(folder, "generation.json").read_bytes()
                with patch("mycelium.checkpoint.os.fsync", side_effect=OSError("local flush failed")):
                    with self.assertRaises(OSError):
                        checkpoint.save({"step": 2})
                self.assertEqual(Path(folder, "generation.json").read_bytes(), marker)
                self.assertEqual(checkpoint.load(), {"step": 1})
                with self.assertRaises(CheckpointError) as refused:
                    checkpoint.save({}, "custom.json")
                self.assertEqual(refused.exception.code, "checkpoint_protocol_unsupported")
                with self.assertRaises(CheckpointError) as refused:
                    checkpoint.save("x" * (1 << 20))
                self.assertEqual(refused.exception.code, "checkpoint_protocol_unsupported")

    def test_concurrent_local_writer_refuses(self):
        from mycelium import CheckpointError
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-first-v1"}):
            checkpoint = Checkpoint(folder)
            with Path(folder, ".myce-writer.lock").open("a+b") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(CheckpointError) as refused:
                    checkpoint.save(1)
                self.assertEqual(refused.exception.code, "checkpoint_protocol_unsupported")

    def test_local_disk_pressure_and_checksum_refuse(self):
        from mycelium import CheckpointError
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"MYCE_CHECKPOINT_PROTOCOL": "checkpoint-local-first-v1"}):
            checkpoint = Checkpoint(folder)
            with patch.object(checkpoint, "_wait_accepted"):
                checkpoint.save(1)
                with patch("mycelium.checkpoint.os.statvfs", return_value=os.statvfs_result((4096,4096,100,0,0,0,0,0,0,255))):
                    with self.assertRaises(CheckpointError) as refused:
                        checkpoint.save(2)
                self.assertEqual(refused.exception.code, "checkpoint_local_capacity")
                Path(folder, "generation-1.json").write_text("torn")
                with self.assertRaises(CheckpointError) as refused:
                    checkpoint.load()
                self.assertEqual(refused.exception.code, "checkpoint_generation_invalid")


class CheckpointTests(unittest.TestCase):
    def test_local_notification_after_durable_save(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder, "nas")
            notice = Path(folder, "notice.json")
            with patch.dict(os.environ, {"MYCE_CHECKPOINT_DIR": str(root), "MYCE_CHECKPOINT_NOTIFY": str(notice)}):
                checkpoint = Checkpoint()
                checkpoint.save({"step": 1})
                self.assertEqual(json.loads(notice.read_bytes()), {"name": "checkpoint.json", "generation": 1})
                with patch("mycelium.checkpoint.os.fsync", side_effect=OSError("save failed")):
                    with self.assertRaises(OSError):
                        checkpoint.save({"step": 2})
                self.assertEqual(json.loads(notice.read_bytes())["generation"], 1)
                Checkpoint(Path(folder, "other")).save({"unrelated": True})
                self.assertEqual(json.loads(notice.read_bytes())["generation"], 1)
                with patch.object(checkpoint, "_saves", side_effect=AssertionError("save reread NAS")):
                    checkpoint.save({"step": 2})
                self.assertEqual(json.loads(notice.read_bytes())["generation"], 2)

    def test_newest_atomic_and_temp_ignored(self):
        with tempfile.TemporaryDirectory() as folder:
            checkpoint = Checkpoint(folder)
            old = checkpoint.save({"step": 1}, "one.json")
            os.utime(old, ns=(1, 1))
            checkpoint.save({"step": 2}, "two.json")
            Path(folder, "unfinished.tmp").write_text("garbage")
            self.assertEqual(checkpoint.load(), {"step": 2})
            with self.assertRaises(ValueError):
                checkpoint.save({}, "../outside.json")
            with patch("mycelium.checkpoint.os.fsync", side_effect=OSError("NAS down")):
                with self.assertRaises(OSError):
                    checkpoint.save({"step": 3}, "two.json")
            self.assertEqual(checkpoint.load(), {"step": 2})
            Path(folder, "two.json").write_text("corrupt")
            with self.assertRaises(json.JSONDecodeError):
                checkpoint.load()

    def test_cifs_save_keeps_file_sync_and_atomic_generations(self):
        with tempfile.TemporaryDirectory() as folder:
            checkpoint = Checkpoint(folder)
            sync = os.fsync
            calls = []
            def file_sync_only(fd):
                import stat
                self.assertFalse(stat.S_ISDIR(os.fstat(fd).st_mode), "CIFS directory fsync must be skipped")
                calls.append(fd)
                sync(fd)
            with patch("mycelium.checkpoint._is_linux_cifs", return_value=True, create=True):
                with patch("mycelium.checkpoint.os.fsync", side_effect=file_sync_only):
                    checkpoint.save({"step": 1})
                    checkpoint.save({"step": 2})
                self.assertEqual(checkpoint.load(), {"step": 2})
                self.assertEqual(len(calls), 2)
                with patch("mycelium.checkpoint.os.fsync", side_effect=OSError("file flush failed")):
                    with self.assertRaises(OSError):
                        checkpoint.save({"step": 3})
                self.assertEqual(checkpoint.load(), {"step": 2})
                self.assertEqual(json.loads(Path(folder, "checkpoint.json").read_text())["myce_checkpoint"]["generation"], 2)

    def test_cifs_mount_selection_and_unknown_mounts_keep_sync(self):
        from mycelium.checkpoint import _is_linux_cifs
        mounts = "1 0 8:1 / / rw - ext4 /dev/root rw\n2 1 0:1 / /mnt/team\\040nas rw - cifs //nas/share rw\n3 2 8:2 / /mnt/team\\040nas/local rw - ext4 /dev/local rw\n"
        with patch("mycelium.checkpoint.sys.platform", "linux"):
            with patch("mycelium.checkpoint.Path.read_text", return_value=mounts):
                self.assertTrue(_is_linux_cifs(Path("/mnt/team nas/checkpoints")))
                self.assertFalse(_is_linux_cifs(Path("/mnt/team nas/local/checkpoints")))
                self.assertFalse(_is_linux_cifs(Path("/mnt/team nas-other/checkpoints")))
            ambiguous = "1 0 0:1 / /mnt rw - cifs //nas/share rw\n2 1 8:1 / /mnt rw - ext4 /dev/root rw\n"
            with patch("mycelium.checkpoint.Path.read_text", return_value=ambiguous):
                self.assertFalse(_is_linux_cifs(Path("/mnt/checkpoints")))
            with patch("mycelium.checkpoint.Path.read_text", side_effect=OSError("unavailable")):
                self.assertFalse(_is_linux_cifs(Path("/mnt/team nas/checkpoints")))
        with tempfile.TemporaryDirectory() as folder:
            checkpoint = Checkpoint(folder)
            sync = os.fsync
            calls = []
            with patch("mycelium.checkpoint._is_linux_cifs", return_value=False):
                with patch("mycelium.checkpoint.os.fsync", side_effect=lambda fd: (calls.append(fd), sync(fd))):
                    checkpoint.save({"step": 1})
            self.assertEqual(len(calls), 2)

    def test_generation_survives_skew_and_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            checkpoint = Checkpoint(folder)
            old = checkpoint.save({"step": 2}, "z-old.json")
            new = Checkpoint(folder).save({"step": 9}, "a-new.json")
            os.utime(old, ns=(999999999999999999, 999999999999999999))
            os.utime(new, ns=(1, 1))
            self.assertEqual(Checkpoint(folder).load(), {"step": 9})
            self.assertEqual(json.loads(new.read_text())["myce_checkpoint"]["generation"], 2)

    def test_legacy_tie_and_invalid_generation(self):
        with tempfile.TemporaryDirectory() as folder:
            Path(folder, "a.json").write_text('{"step": 9}')
            Path(folder, "z.json").write_text('{"step": 2}')
            os.utime(Path(folder, "a.json"), ns=(999999999999999999, 999999999999999999))
            self.assertEqual(Checkpoint(folder).load(), {"step": 2})
            checkpoint = Checkpoint(folder)
            path = checkpoint.save({"step": 10}, "a.json")
            self.assertEqual(json.loads(path.read_text())["myce_checkpoint"]["generation"], 1)
            self.assertEqual(checkpoint.load(), {"step": 10})
            path.write_text('{"myce_checkpoint":{"generation":-1},"value":0}')
            with self.assertRaises(ValueError):
                checkpoint.load()

    def test_legacy_metadata_name_without_sequence(self):
        with tempfile.TemporaryDirectory() as folder:
            value = {"myce_checkpoint": {"description": "legacy"}, "step": 9}
            Path(folder, "checkpoint.json").write_text(json.dumps(value))
            self.assertEqual(Checkpoint(folder).load(), value)

    def test_environment_and_signals(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.dict(os.environ, {"MYCE_CHECKPOINT_DIR": folder}):
                self.assertEqual(Checkpoint().load(0), 0)
        previous = signal.getsignal(signal.SIGTERM)
        with StopSignal() as stop:
            os.kill(os.getpid(), signal.SIGTERM)
            self.assertTrue(stop.requested)
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)


class DevTests(unittest.TestCase):
    def test_local_files_stop_and_resume(self):
        source = """import os
import time
from mycelium import Checkpoint, StopSignal
assert 'MYCE_TOKEN' not in os.environ
c = Checkpoint()
assert c.protocol == 'checkpoint-local-files-v1', c.protocol
previous = c.load_files()
if previous:
    assert previous.name == 'generation-2', previous
    assert (previous / 'model.bin').read_bytes() == bytes([2, 255]) * (2 << 20)
    assert (previous / 'optimizer' / 'state.pt').read_bytes() == b'final'
    print('restored final file generation', flush=True)
else:
    def save(step, state):
        with c.save_files(expected_bytes=5 << 20) as path:
            (path / 'model.bin').write_bytes(bytes([step, 255]) * (2 << 20))
            (path / 'optimizer').mkdir()
            (path / 'optimizer' / 'state.pt').write_bytes(state)
    with StopSignal() as stop:
        save(1, b'periodic')
        while not stop.requested:
            time.sleep(0.02)
        save(2, b'final')
    raise SystemExit(1)
"""
        # The sole production-class fixture stays eligible under host memory
        # pressure, so the test's explicit yield supplies the stop.
        spec = self.spec([sys.executable, "-c", source], priority="production",
                         advanced={"resumable": True, "checkpoint": "local_files"})
        spec["run"]["env"] = {"PYTHONPATH": str(ROOT / "clients/python/src"), "PYTHONDONTWRITEBYTECODE": "1"}
        job_id = self.client.submit(spec)["id"]

        def observe(predicate):
            end = time.monotonic() + 40
            while time.monotonic() < end:
                job = self.client.get(job_id)
                if predicate(job):
                    return job
                if job["state"] in {"failed", "succeeded", "cancelled", "lost"}:
                    logs = "".join(chunk["text"] for chunk in self.client.logs(job_id))
                    self.fail(f"unexpected terminal state: {job}\n{logs}")
                time.sleep(0.05)
            self.fail(f"job did not reach expected state: {self.client.get(job_id)}")

        observe(lambda job: job["state"] == "running" and job.get("progress") == 1)
        self.client.pause(job_id, project="test", reason="verify checkpoint stop", yield_=True)
        stopped = observe(lambda job: job["state"] == "paused")
        self.assertEqual(stopped["progress"], 2, stopped)
        self.assertEqual(stopped["resume_files"]["generation"], 2, stopped)
        self.client.resume(job_id)
        resumed = self.client.wait(job_id, timeout=40)
        self.assertEqual(resumed["state"], "succeeded", resumed)
        self.assertEqual(resumed["attempt"], 2, resumed)


    @classmethod
    def setUpClass(cls):
        cli = os.environ.get("MYCE_TEST_CLI")
        if not cli:
            raise unittest.SkipTest("set MYCE_TEST_CLI to a prebuilt v7 myce to run the dev integration tests")
        executable = Path(cli).resolve(strict=True)
        cls.directory = tempfile.TemporaryDirectory(prefix="myce-python-")
        cls.root = Path(cls.directory.name)
        binary = cls.root / "myce"
        binary.symlink_to(executable)
        cls.output = (cls.root / "dev.log").open("w+")
        # Dev exports its private endpoint to its child once every worker is ready.
        authority = cls.root / "authority"
        cls.process = subprocess.Popen(
            [str(binary), "dev", "--workers", "1", "--", "sh", "-c",
             'umask 077; printf "%s\\n%s\\n" "$MYCE_QUEUE" "$MYCE_TOKEN" > "$1.tmp"; '
             'mv "$1.tmp" "$1"; exec cat', "sh", str(authority)],
            stdin=subprocess.PIPE, stdout=cls.output, stderr=cls.output,
        )
        try:
            end = time.monotonic() + 20
            while time.monotonic() < end:
                if authority.exists():
                    queue, token = authority.read_text().splitlines()
                    authority.unlink()
                    cls.client = Client(queue, token, poll_interval=0.05)
                    return
                if cls.process.poll() is not None:
                    cls.output.seek(0)
                    raise RuntimeError(cls.output.read())
                time.sleep(0.05)
            raise TimeoutError("myce dev did not start")
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        cls.process.stdin.close()
        try:
            cls.process.wait(timeout=30)
        finally:
            if cls.process.poll() is None:
                cls.process.kill()
                cls.process.wait()
            cls.output.close()
            cls.directory.cleanup()

    def spec(self, command, **extra):
        return {"name": "python-test", "project": "test", "priority": "experiment", "run": {"command": command}, "needs": {"memory_gb": 1, "platform": ["fake"]}, "resumable": False, **extra}

    def test_start_here_examples(self):
        # The guide's ladder, executed as written in one Git project against the
        # real dev API: one command, files back, myce init, then the entry's whole
        # trip. The YAML block is the entry after adding outputs; the Python
        # example then reruns that entry and adopts the same job.
        guide = (ROOT / "docs/START-HERE.md").read_text()
        guide = guide.split("## 3. Run a first real job", 1)[1].split("## Where to go next", 1)[0]
        blocks = re.findall(r"^```sh\n(.*?)^```$", guide, re.M | re.S)
        self.assertEqual(len(blocks), 4, "consumer guide CLI ladder changed shape")
        entry = re.findall(r"^```yaml\n(project: .*?)^```$", guide, re.M | re.S)
        self.assertEqual(len(entry), 1, "consumer guide must show the edited entry once")
        examples = re.findall(r"^```python\n(.*?)^```$", guide, re.M | re.S)
        self.assertEqual(len(examples), 1, "consumer guide must keep one runnable Python example")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            project = root / "project"
            project.mkdir()
            git = {"GIT_AUTHOR_NAME": "guide", "GIT_AUTHOR_EMAIL": "guide@example.invalid",
                   "GIT_COMMITTER_NAME": "guide", "GIT_COMMITTER_EMAIL": "guide@example.invalid"}
            environment = {**os.environ, **git, "HOME": str(root), "XDG_CACHE_HOME": str(root / ".cache"),
                           "MYCE_QUEUE": self.client.url, "MYCE_TOKEN": self.client.token,
                           "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}"}
            # The guide assumes an existing project repository.
            subprocess.run(["sh", "-ec", "git init -q && git commit -q --allow-empty -m start"],
                           cwd=project, env=environment, check=True)
            for index, block in enumerate(blocks):
                try:
                    result = subprocess.run(["sh", "-ec", block], cwd=project, env=environment,
                                            capture_output=True, text=True, timeout=90)
                except subprocess.TimeoutExpired as error:
                    self.output.seek(0)
                    self.fail(f"guide command timed out: {block}\nstdout={error.stdout!r}\nstderr={error.stderr!r}\n"
                              f"dev status={self.client.status(snapshot=True)!r}\ndev log={self.output.read()}")
                self.assertEqual(result.returncode, 0, block + result.stdout + result.stderr)
                if index == 1:
                    self.assertEqual(result.stdout.splitlines()[-1], "mycelium-ease-audit-ok")
                if index == 2:
                    (project / ".mycelium/adapter.yaml").write_text(entry[0])
            self.assertEqual((project / "accepted/result.txt").read_bytes(),
                             b"mycelium-ease-audit-ok\n")
            (project / "accepted/result.txt").unlink()
            # run_entry drives the real CLI, which can't read this Python-only
            # installed-config fixture, so the example uses environment authority
            # here; installed authority has its own tests above.
            self.assertIn("Client.from_installed()", examples[0])
            example = examples[0].replace("Client.from_installed()", "Client(os.environ['MYCE_QUEUE'])")
            result = subprocess.run([sys.executable, "-c", "import os\n" + example], cwd=project,
                                    env={**environment, "PYTHONPATH": str(ROOT / "clients/python/src")},
                                    capture_output=True, text=True, timeout=90)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_environments_relative_pixi_lock(self):
        # The environments guide's relative Pixi lock example: the CLI uploads the
        # project's lock and manifest, so the queue never reads env/pixi.lock.
        guide = ROOT / "docs/environments.md"
        blocks = [b for b in re.findall(r"^```sh\n(.*?)^```$", guide.read_text(), re.M | re.S)
                  if "lock_file: env/pixi.lock" in b]
        self.assertEqual(len(blocks), 1, "environments guide must keep its relative Pixi lock example")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, text in {"source/README.txt": "fixture\n",
                               "env/pixi.lock": "version: 6\nenvironments: {}\n",
                               "env/pixi.toml": "[workspace]\nname = 'example'\n"}.items():
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_text(text)
            (root / ".mycelium").mkdir()
            environment = {**os.environ, "HOME": str(root), "XDG_CACHE_HOME": str(root / ".cache"),
                           "MYCE_QUEUE": self.client.url,
                           "MYCE_TOKEN": self.client.token,
                           "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}"}
            result = subprocess.run(["sh", "-ec", blocks[0]], cwd=root, env=environment,
                                    capture_output=True, text=True, timeout=90)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            receipt = json.loads(result.stdout)
            job = receipt["job_id"]
            environment = receipt["spec"]["environment"]
            self.assertEqual(environment["backend"], "pixi")
            self.assertEqual(set(environment["files"]), {"pixi.lock", "pixi.toml"})
            for name, encoded in environment["files"].items():
                self.assertEqual(base64.b64decode(encoded), (root / "env" / name).read_bytes())
            self.assertEqual(self.client.get(job)["spec"]["authoring_origin"], "adapter")
            self.client.cancel(job)
            self.client.wait(job, timeout=30)

    def test_detached_entry_uses_the_cli_waiter(self):
        home = self.root / "wake-home"
        project = home / "project"
        for name in ("examples/quickstart.yaml", "examples/quickstart-input/hello.txt"):
            (project / name).parent.mkdir(parents=True, exist_ok=True)
            (project / name).write_bytes((ROOT / name).read_bytes())
        cli = home / "fake-harness-cli"
        cli.write_text('#!/bin/sh\ntouch "$HOME/woken"\n')
        cli.chmod(0o755)
        environment = {**os.environ, "HOME": str(home), "XDG_CACHE_HOME": str(home / ".cache"),
                       "MYCE_QUEUE": self.client.url, "MYCE_TOKEN": self.client.token,
                       "FIXTURE_SECRET": "synthetic-secret-marker",
                       "T3CODE_THREAD_ID": "fixture-thread", "T3CODE_CLI_PATH": str(cli)}
        myce = self.root / "myce"
        run = subprocess.run([myce, "run", "--adapter", "examples/quickstart.yaml", "--entry", "quickstart",
                              "--key", "wake-wait"], cwd=project, env=environment,
                             capture_output=True, text=True, timeout=60)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        cache = home / ("Library/Caches" if sys.platform == "darwin" else ".cache")
        self.assertFalse((cache / "myce" / "observers").exists(), "detached entry created an observer cache")
        job = json.loads(run.stdout)["job_id"]
        wake_lines = [line for line in run.stderr.splitlines() if line.startswith("wake:")]
        self.assertEqual(wake_lines, [f"wake: myce wait {job}"])
        waited = subprocess.run([myce, *wake_lines[0].split()[2:]], cwd=project, env=environment,
                                capture_output=True, text=True, timeout=60)
        self.assertEqual(waited.returncode, 0, waited.stdout + waited.stderr)
        self.assertEqual(self.client.get(job)["state"], "succeeded")
        self.assertFalse((home / "woken").exists())

    def test_run_command_qualifies_once_and_recovers_from_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            project = home / "portable-sdk"
            project.mkdir()
            (project / "measure.sh").write_text('read n < number\nprintf "%s %d\\n" "$1" "$((n*n))" > result\n')
            (home / "number").write_text("7\n")
            (home / "expected").write_text("a b 49\n")
            with patch.dict(os.environ, {"HOME": directory, "XDG_CACHE_HOME": str(home / ".cache"),
                                         "MYCE_QUEUE": self.client.url, "MYCE_TOKEN": self.client.token}):
                subprocess.run(["git", "init", "-q"], cwd=project, check=True)
                # Work from a temporary folder goes by its remote, not its folder's name.
                subprocess.run(["git", "remote", "add", "origin", f"https://example.invalid/{project.name}.git"],
                               cwd=project, check=True)
                subprocess.run(["git", "add", "measure.sh"], cwd=project, check=True)
                subprocess.run(["git", "-c", "user.name=fixture", "-c", "user.email=test@example.invalid",
                                "commit", "-qm", "measure"], cwd=project, check=True)
                client = Client(poll_interval=0.05)
                cli = self.root / "myce"
                args = ["sh", "measure.sh", "a b"]
                options = dict(root=project, myce=cli, inputs={"number": "../number"},
                               references={"result": "../expected"}, needs={"platform": "cpu", "cpu_cores": 1})
                report = client.run_command(args, mode="resolve", **options)
                self.assertTrue(report["reference_checked"])
                self.assertEqual(report["discovery"]["observed"]["inputs"], ["number"])
                preview = client.run_command(args, mode="resolve", summary=True, **options)
                self.assertNotIn("discovery", preview)
                self.assertTrue(any(t["eligible"] and t["machines"] and t["comparison"] == "unverified"
                                    for t in preview["targets"]))
                with self.assertRaises(EntryPreparationError) as blocked:
                    client.run_command(args, mode="resolve", summary=True,
                                       **{**options, "needs": {"host_memory_gb": 500}})
                self.assertTrue(any("RAM" in t["reason"] for t in blocked.exception.receipt["targets"]))
                with self.assertRaises(ValueError):
                    client.run_command(args, mode="qualify", summary=True, **options)
                for mode in ("resolve", "qualify"):
                    with self.assertRaises(EntryPreparationError) as unsafe:
                        client.run_command(args, mode=mode, priority="low", wait=False, **options)
                    refusal = unsafe.exception.receipt
                    self.assertFalse(refusal["targets"])
                    self.assertIn("--preemptible", refusal["findings"][0]["problem"])
                self.assertEqual(client.list(project=project.name), [])
                options.update(priority="low", preemptible=True)
                outcome = client.run_command(args, mode="qualify", key="example", timeout=60, out=home / "out", **options)
                self.assertTrue(outcome.ok)
                self.assertEqual(outcome.job["spec"]["job_priority"], "low")
                self.assertTrue(outcome.job["spec"]["preemptible"])
                self.assertEqual(outcome.files["result"].read_bytes(), (home / "expected").read_bytes())
                self.assertNotIn(directory, json.dumps(outcome.job["spec"]))
                again = client.run_command(args, mode="qualify", key="example", wait=False, **options)
                self.assertEqual(again["job_id"], outcome.job["id"])
                cli_run = subprocess.run([str(cli), "run", "--portable", "--verified", "--key", "example",
                                          "--priority", "low", "--preemptible",
                                          "--needs", "{platform: cpu, cpu_cores: 1}", "--input", "number=../number",
                                          "--reference", "result=../expected", "--", *args],
                                         cwd=project, check=True, capture_output=True, text=True, timeout=60)
                self.assertEqual(json.loads(cli_run.stdout)["job_id"], again["job_id"])
                self.assertEqual(len(client.list(project=project.name)), 2)  # one trial and one verified job
                (home / "expected").write_text("wrong\n")
                with self.assertRaises(EntryPreparationError) as failed:
                    client.run_command(args, mode="qualify", key="wrong", out=home / "wrong", **options)
                self.assertEqual(failed.exception.receipt["mismatched"], 1)
                failure, = failed.exception.receipt["failures"].values()
                self.assertEqual(failure["target"]["platform"], "cpu")
                self.assertTrue(failure["machine"] and failure["reason"] and failure["next"])
                self.assertFalse((home / "wrong").exists())
                self.assertEqual(len(client.list(project=project.name)), 3)  # rejected after one trial
                plain = client.run_command(["sh", "-c", "exit 0"], root=project, myce=cli, timeout=60)
                self.assertTrue(plain.ok)
                self.assertEqual(plain.files, {})
                self.assertEqual(len(client.list(project=project.name)), 4)

    def test_run_entry_matches_cli_trip(self):
        # #1341: run_entry submits through myce run --entry (same source, key and
        # receipt), then waits, downloads, verifies and detaches on signals.
        project = self.root / "entry-project"
        (project / "source").mkdir(parents=True)
        (project / ".mycelium").mkdir()
        (project / "source/README.txt").write_text("fixture\n")
        targets = "[{os: darwin, arch: arm64, platform: cpu}, {os: darwin, arch: amd64, platform: cpu}, " \
                  "{os: linux, arch: amd64, platform: cpu}, {os: linux, arch: arm64, platform: cpu}]"
        recipe = f"source: {{directory: source}}\n    needs: {{platform: cpu, cpu_cores: 1, memory_gb: 0.125}}\n    targets: {targets}\n"
        (project / ".mycelium/adapter.yaml").write_text(f"""schema: 1
project: python-entry
default: write
entries:
  write:
    {recipe}    run: {{command: [sh, -c, 'mkdir -p out && printf "$0\\n" > out/result.txt']}}
    outputs: {{out/result.txt: results}}
  fail:
    {recipe}    run: {{command: [sh, -c, 'exit 7']}}
  sleep:
    {recipe}    run: {{command: [sh, -c, 'sleep 60']}}
""")
        home = self.root / "entry-home"
        home.mkdir(exist_ok=True)
        # No installed authority in HOME: the CLI uses the environment token only.
        with patch.dict(os.environ, {"MYCE_TOKEN": self.client.token, "HOME": str(home),
                                     "XDG_CACHE_HOME": str(home / ".cache")}):
            client = Client(self.client.url, poll_interval=0.05)
            myce = self.root / "myce"
            opts = dict(root=project, myce=myce, args=["hello"], inputs={"sample": project / "source/README.txt"})
            with self.assertRaises(EntryPreparationError) as unsafe:
                client.run_entry(mode="resolve", summary=True, priority="low", **opts)
            self.assertEqual(unsafe.exception.receipt["findings"][0]["field"], "job_priority")
            report = client.run_entry(mode="resolve", **opts)
            self.assertTrue(any(t["eligible"] for t in report["targets"]))
            summary = client.run_entry("write", mode="resolve", summary=True, **opts)
            self.assertTrue(any(t["eligible"] and t["machines"] for t in summary["targets"]))
            with self.assertRaisesRegex(ValueError, "mode"):
                client.run_entry("write", mode="qualify", wait=False, **opts)
            self.assertEqual(client.list(project="python-entry"), [])
            self.assertFalse((project / ".mycelium/receipts").exists())
            deadline = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            entry = dict(root=project, args=["hello"], key="entry-ok", myce=myce, class_="deadline", deadline=deadline)
            outcome = client.run_entry(out=project / "accepted", timeout=60, **entry)
            self.assertTrue(outcome.ok)
            self.assertEqual(outcome.job["spec"]["deadline"], deadline)
            self.assertEqual(outcome.files["out/result.txt"].read_bytes(), b"hello\n")
            self.assertEqual(outcome.job["spec"]["authoring_origin"], "adapter")
            # The same key is the same job, whether through Python or the CLI.
            again = client.run_entry(out=project / "again", wait=False, **entry)
            self.assertEqual(again["job_id"], outcome.job["id"])
            cli = subprocess.run([str(myce), "run", "--queue", client.url, "--entry", "write", "--key", "entry-ok",
                                  "--class", "deadline", "--deadline", deadline, "--", "hello"],
                                 cwd=project, capture_output=True, text=True, timeout=60)
            self.assertEqual(cli.returncode, 0, cli.stdout + cli.stderr)
            self.assertEqual(json.loads(cli.stdout.splitlines()[-1])["job_id"], outcome.job["id"])
            self.assertEqual(client.download_results(outcome.job["id"], project / "fetched"),
                             {"out/result.txt": (project / "fetched/out/result.txt").absolute()})

            with self.assertRaises(EntryFailedError) as failed:
                client.run_entry("fail", out=project / "failed", root=project, key="entry-fail", timeout=60, myce=myce)
            self.assertEqual((failed.exception.exit_code, failed.exception.outcome.job["state"]), (7, "failed"))
            unchecked = client.run_entry("fail", out=project / "failed", root=project, key="entry-fail",
                                         check=False, myce=myce)
            self.assertEqual((unchecked.exit_code, unchecked.files), (7, {}))

            # Noninteractive launchers can inherit SIGINT ignored. Model a
            # foreground Python caller while exercising the real signal.
            previous_int = signal.signal(signal.SIGINT, signal.default_int_handler)
            self.addCleanup(signal.signal, signal.SIGINT, previous_int)
            for signum in (signal.SIGTERM, signal.SIGINT):
                with self.subTest(signal=signum):
                    previous = signal.getsignal(signum)
                    def interrupted_wait(job_id, **kwargs):
                        os.kill(os.getpid(), signum)
                        self.fail("signal did not interrupt wait")
                    with patch.object(client, "wait", side_effect=interrupted_wait):
                        with self.assertRaises(EntryInterrupted) as interrupted:
                            client.run_entry("sleep", out=project / "slept", root=project,
                                             key=f"entry-sleep-{signum}", myce=myce)
                    detached = interrupted.exception
                    self.assertFalse(detached.cancelled)
                    self.assertEqual(detached.exit_code, 126)
                    self.assertIn(detached.job_id, str(detached))
                    self.assertIn("same key=", str(detached))
                    self.assertIn("myce cancel", str(detached))
                    self.assertEqual(signal.getsignal(signum), previous)
                    job = client.get(detached.job_id)
                    self.assertIn(job["state"], ("queued", "running"))
                    self.assertIsNone(job.get("cancelled_at"))
                    # A second waiter's death must also leave the same job alive.
                    with patch.object(client, "wait", side_effect=interrupted_wait):
                        with self.assertRaises(EntryInterrupted) as again:
                            client.run_entry("sleep", out=project / "slept", root=project,
                                             key=detached.key, myce=myce)
                    self.assertEqual(again.exception.job_id, detached.job_id)
                    self.assertNotEqual(client.get(detached.job_id)["state"], "cancelled")
                    client.cancel(detached.job_id)
                    self.assertEqual(client.wait(detached.job_id, timeout=30)["state"], "cancelled")

            with self.assertRaises(EntryPreparationError) as refused:
                client.run_entry("absent", out=project / "x", root=project, myce=myce)
            self.assertEqual(refused.exception.exit_code, 64)
        with self.assertRaisesRegex(ValueError, "installed authority"):
            self.client.run_entry(out=project / "x", root=project, myce=myce)

    def test_cancel_running_by_key(self):
        spec = self.spec([sys.executable, "-u", "-c",
                          "import time; print('cancel-ready', flush=True); time.sleep(60)"],
                         submission_key="python-running-cancel")
        job = self.client.submit(spec)
        end = time.monotonic() + 15
        while "cancel-ready" not in "".join(chunk["text"] for chunk in self.client.logs(job["id"])):
            if time.monotonic() >= end:
                self.fail("running job did not report ready")
            time.sleep(0.05)
        ack = self.client.cancel_submission("test", spec["submission_key"])
        self.assertEqual(ack["job_id"], job["id"])
        self.assertTrue(ack["will_not_run"])
        self.assertEqual(ack["release"], "pending")
        self.assertEqual(self.client.wait(job["id"], timeout=15)["state"], "cancelled")
        ack = self.client.cancel_submission("test", spec["submission_key"])
        self.assertEqual(ack["release"], "confirmed")
        self.assertEqual(self.client.submit(spec)["id"], job["id"])
        self.assertEqual(self.client.get(job["id"])["attempt"], 1)

    def test_keyed_submission_repeat_and_conflict(self):
        spec = self.spec([sys.executable, "-c", "print('keyed')"], submission_key="Exact.Key_182:Python-01")
        first = self.client.submit(spec)
        final = self.client.wait(first["id"], timeout=10)
        self.assertEqual(final["state"], "succeeded")
        replay = self.client.submit(spec)
        for job in (first, self.client.get(first["id"]), final, replay):
            self.assertEqual(job["spec"]["project"], spec["project"])
            self.assertEqual(job["spec"].get("submission_key"), spec["submission_key"])
        self.assertEqual(replay["id"], first["id"])
        spec["name"] = "changed"
        with self.assertRaises(APIError) as caught:
            self.client.submit(spec)
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(caught.exception.code, "submission_key_conflict")

    def hold_dev_worker(self):
        # Keep a compatible target registered while placement waits.
        machine, = self.client.status()["hyphas"]
        path = "/api/hosts/" + machine["id"] + "/maintenance"
        self.client._call("POST", path, {"off": True})
        self.addCleanup(self.client._call, "POST", path, {"off": False})

    def test_production_start_deadline(self):
        self.hold_dev_worker()
        start_by = (datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat(
            timespec="seconds").replace("+00:00", "Z")
        job = self.client.submit(self.spec(
            [sys.executable, "-c", "raise SystemExit('must not run')"],
            priority="production", start_by=start_by))
        failed = self.client.wait(job["id"], timeout=10)
        self.assertEqual(failed["state"], "failed")
        # Public status strips internal placement blockers from this diagnostic.
        self.assertEqual(failed["reason"], "production start deadline exceeded")
        self.assertEqual(failed["spec"]["start_by"], start_by)
        self.assertEqual(failed["attempt"], 0)
        self.assertIsNone(failed.get("started_at"))
        self.assertIsNotNone(failed.get("finished_at"))

    def test_submit_wait_logs_and_failure(self):
        original = self.spec([sys.executable, "-c", "print('first', flush=True); print('last', flush=True)"])
        job = self.client.submit(original)
        chunks = list(self.client.logs(job["id"], follow=True))
        self.assertIn("first", "".join(c["text"] for c in chunks))
        self.assertIn("last", "".join(c["text"] for c in chunks))
        self.assertEqual(self.client.wait(job["id"], timeout=10)["state"], "succeeded")
        self.assertEqual(self.client.get(job["id"])["spec"]["authoring_origin"], "python")
        self.assertEqual(list(self.client.logs(job["id"], after=chunks[-1]["seq"])), [])
        self.assertEqual(original["needs"]["platform"], ["fake"])
        failed = self.client.submit(self.spec([sys.executable, "-c", "raise SystemExit(7)"]))
        self.assertEqual(self.client.wait(failed["id"], timeout=10)["state"], "failed")
        with self.assertRaises(APIError) as caught:
            self.client.get("missing")
        self.assertEqual((caught.exception.status, caught.exception.code), (404, "job_unknown"))

    def test_status_cancel_timeout_auth(self):
        self.hold_dev_worker()
        job = self.client.submit(self.spec([sys.executable, "-c", "print('never')"]))
        self.assertIn(job["id"], [j["id"] for j in self.client.list()])
        self.assertTrue(self.client.status()["hyphas"])
        self.assertTrue(self.client.status(sections="machines")["machines"])
        with self.assertRaises(TimeoutError):
            self.client.wait(job["id"], timeout=0.1)
        self.client.cancel(job["id"])
        self.assertEqual(self.client.wait(job["id"], timeout=2)["state"], "cancelled")
        with self.assertRaises(APIError) as caught:
            Client(self.client.url, "wrong").status()
        self.assertEqual(caught.exception.status, 401)

    def test_yaml(self):
        try:
            import yaml
        except ImportError:
            self.skipTest("install yaml extra")
        text = yaml.safe_dump(self.spec([sys.executable, "-c", "print('yaml')"]))
        path = self.root / "job.yaml"
        path.write_text(text)
        for source in (text, path):
            job = self.client.submit(source)
            self.assertEqual(self.client.wait(job["id"], timeout=10)["state"], "succeeded")
        with self.assertRaises(ValueError):
            self.client.submit_yaml("- not-a-job")

    def test_00_resumable_command_preempted_and_reloaded(self):
        # This job occupies the only fake accelerator: it states its card memory
        # and its RAM, so the planner has nothing left to guess.
        # Real runner, cooperative SIGTERM, attempt-specific checkpoint copy.
        script = self.root / "resumable.py"
        script.write_text('''import time, os
from mycelium import Checkpoint, StopSignal
checkpoint = Checkpoint()
n = checkpoint.load(0)
attempt = os.environ["MYCE_ATTEMPT"]
with StopSignal() as stop:
    print(f"loaded {n}; attempt {attempt}", flush=True)
    if n == 0:
        # A startup log says nothing about saved progress. Tell the test to
        # preempt only after this attempt has a positive checkpoint to reload.
        n += 1
        checkpoint.save(n)
        print(f"checkpoint ready for preemption; attempt {attempt}", flush=True)
        while not stop.requested:
            time.sleep(.01)
    while n < 40 and not stop.requested:
        time.sleep(.1)
        n += 1
        checkpoint.save(n)
    checkpoint.save(n)
print(f"saved {n}; attempt {attempt}; stop_requested={stop.requested}", flush=True)
''')
        spec = self.spec([sys.executable, str(script)], advanced={"resumable": True, "checkpoint": "local_files"})
        spec["needs"].update(memory_gb=8, host_memory_gb=1)
        spec["run"]["env"] = {"PYTHONPATH": str(ROOT / "clients/python/src")}
        job = self.client.submit(spec)
        production = None
        try:
            end = time.monotonic() + 10
            while True:
                logs = "".join(c["text"] for c in self.client.logs(job["id"]))
                ready = re.search(r"^checkpoint ready for preemption; attempt ([1-9][0-9]*)$", logs, re.M)
                if ready:
                    break
                if time.monotonic() > end:
                    self.fail("resumable job did not announce a positive checkpoint")
                time.sleep(.05)
            urgent = self.spec([sys.executable, "-c", "print('production')"], priority="production")
            urgent["needs"]["memory_gb"] = 8
            production = self.client.submit(urgent)
            self.assertEqual(self.client.wait(production["id"], timeout=20)["state"], "succeeded")
            result = self.client.wait(job["id"], timeout=20)
            self.assertEqual(result["state"], "succeeded")
            stopped_attempt = int(ready[1])
            resumed_attempt = stopped_attempt + 1
            self.assertEqual(result["attempt"], resumed_attempt)
            logs = "".join(c["text"] for c in self.client.logs(job["id"]))
            self.assertRegex(logs, rf"(?m)^saved [1-9][0-9]*; attempt {stopped_attempt}; stop_requested=True$")
            self.assertRegex(logs, rf"(?m)^loaded [1-9][0-9]*; attempt {resumed_attempt}$")
            ledger = self.client.ledger(job["id"])["entries"]
            self.assertTrue(any(event["attempt"] == stopped_attempt and event["release"] == "confirmed"
                                for event in ledger), ledger)
        except (AssertionError, TimeoutError, APIError) as error:
            # Read the durable history before the dev fixture tears down.
            evidence = Client(self.client.url, self.client.token, timeout=2)
            for label, submitted in (("resumable", job), ("production", production)):
                if submitted is None:
                    continue
                try:
                    current = evidence.get(submitted["id"])
                    summary = {key: current[key] for key in (
                        "state", "attempt", "losses", "reason", "copies", "attempt_history"
                    ) if key in current}
                    ledger = evidence.ledger(submitted["id"], limit=64)
                    for entry in ledger["entries"]:
                        entry.pop("placement", None)
                    for outcome in summary.get("attempt_history", []):
                        outcome.pop("placement", None)
                    chunks = list(evidence.logs(submitted["id"]))
                    error.add_note(f"{label} {submitted['id']}: {summary}\n"
                                   f"ledger: {ledger}\n"
                                   f"fixture log tail: {''.join(c['text'] for c in chunks)[-4000:]}")
                except (APIError, OSError) as read_error:
                    error.add_note(f"{label} evidence read failed: {read_error}")
            raise




class StatusPagingTests(unittest.TestCase):
    def test_list_keeps_paused_jobs_across_pages(self):
        client = Client("http://queue.example", "fixture")
        paused = {"id": "held", "state": "paused"}
        old = {"id": "old", "state": "succeeded"}
        with patch.object(client, "_call", side_effect=[
                {"jobs": None, "paused": [paused], "jobs_page": {"next_before": "held"}},
                {"jobs": [old], "paused": None, "jobs_page": {}},
        ]) as call:
            self.assertEqual(client.list(project="example"), [paused, old])
            call.assert_called_with("GET", "/api/status?jobs=all&project=example&before=held")

    def test_list_rejects_a_repeated_status_cursor(self):
        client = Client("http://queue.example", "fixture")
        pages = [{"jobs": [{"id": cursor}], "jobs_page": {"next_before": cursor}}
                 for cursor in ("first", "second", "first")]
        with patch.object(client, "_call", side_effect=pages) as call:
            with self.assertRaises(APIError) as refused:
                client.list(project="example")
        self.assertEqual(refused.exception.code, "status_reply_invalid")
        self.assertEqual(call.call_count, 3)

    def test_list_rejects_malformed_status_page_fields(self):
        client = Client("http://queue.example", "fixture")
        for invalid in (
            {"jobs": {"id": "not-a-row-list"}},
            {"paused": "paused-job"},
            {"jobs": [{"id": "valid"}, None]},
            {"paused": [{}]},
            {"jobs_page": ["next"]},
            {"jobs_page": False},
        ):
            with self.subTest(invalid=invalid), patch.object(client, "_call", side_effect=[
                    {"jobs": [{"id": "first"}], "jobs_page": {"next_before": "first"}},
                    invalid,
            ]):
                with self.assertRaises(APIError) as refused:
                    client.list()
                self.assertEqual(refused.exception.code, "status_reply_invalid")

    def test_status_default_full_and_paged_list(self):
        client = Client("http://queue.example", "fixture")
        with patch.object(client, "_call", return_value={}) as call:
            client.status()
            call.assert_called_with("GET", "/api/status")
            client.status(full=True)
            call.assert_called_with("GET", "/api/status?detail=full")
            client.status(snapshot=True)
            call.assert_called_with("GET", "/api/status?view=snapshot")
        with patch.object(client, "_call", return_value={}) as call:
            client.status(sections="work,storage")
            call.assert_called_with("GET", "/api/status?sections=work%2Cstorage")
        with patch.object(client, "_call", side_effect=[
                {"jobs": [{"id": "new"}], "jobs_page": {"next_before": "new"}},
                {"jobs": [{"id": "old"}], "jobs_page": {}},
        ]) as call:
            self.assertEqual([j["id"] for j in client.list(project="example")], ["new", "old"])
            self.assertEqual([c.args[1] for c in call.call_args_list], [
                "/api/status?jobs=all&project=example",
                "/api/status?jobs=all&project=example&before=new",
            ])
        # Older queues ignore the filter but return their complete legacy list.
        with patch.object(client, "_call", return_value={"jobs": [{"id": "old-queue"}]}):
            self.assertEqual(client.list(), [{"id": "old-queue"}])

    def test_status_rejects_non_object_replies(self):
        client = Client("http://queue.example", "fixture")
        for body in (b"null", b"[]", b"42"):
            with self.subTest(body=body), patch.object(client, "_open_request", return_value=Reply(body)):
                with self.assertRaises(APIError) as refused:
                    client.status()
                self.assertEqual(refused.exception.code, "status_reply_invalid")


if __name__ == "__main__":
    unittest.main()


class ClientIdentityTests(unittest.TestCase):
    def test_replica_admission_never_falls_back_to_queued_submission(self):
        first, second = "https://first.invalid", "https://second.invalid"
        client = Client(first + "," + second, "fixture", timeout=4)
        requests = []

        def respond(request, **kwargs):
            requests.append(request)
            if request.full_url.startswith(first):
                raise HTTPError(request.full_url, 503, "fixture", {}, Reply(b"{}"))
            body = b'{"code":"model_not_loaded","error":"production holds the device"}'
            raise HTTPError(request.full_url, 409, "fixture", {}, Reply(body))

        client._urlopen = respond
        job = {"submission_key": "pool", "class": "interactive", "preemptible": True}
        with self.assertRaises(ModelNotLoadedError) as refused:
            client.submit(job, replicas=2)
        self.assertEqual(refused.exception.reason, "production holds the device")
        self.assertEqual([r.full_url for r in requests], [url + "/api/jobs/replicas" for url in (first, second)])
        self.assertEqual(requests[0].data, requests[1].data)
        self.assertEqual(json.loads(requests[0].data)["fan_out"]["pieces"], [{"key": "0"}, {"key": "1"}])
        self.assertNotIn("fan_out", job)
        conflict = APIError(409, '{"code":"submission_key_conflict","error":"key already bound"}')
        with patch.object(client, "_call", side_effect=conflict) as call:
            with self.assertRaises(APIError) as raised:
                client.submit(job, replicas=1)
            self.assertIs(raised.exception, conflict)
            call.assert_called_once()
        for n in [0, True, 257]:
            with self.assertRaises(ValueError):
                client.submit(job, replicas=n)
        with patch.object(client, "_call", return_value={"id": "queued"}) as call:
            client.submit(job, replicas=2, queue_replicas=True)
            self.assertEqual(call.call_args.args[:2], ("POST", "/api/jobs/replicas/queue"))
            self.assertEqual(call.call_args.args[2], json.loads(requests[0].data))
        with self.assertRaises(ValueError):
            client.submit(job, queue_replicas=True)

    def test_keyed_notify_submission_preserves_binding_across_endpoints(self):
        first, second = "https://first.invalid", "https://second.invalid"
        client = Client(first + "," + second, "fixture", timeout=4)
        spec = {"extension": "sample@1", "extension_digest": "a" * 64, "submission_key": "exact-wake"}
        requests = []

        def respond(request, **kwargs):
            requests.append(request)
            if request.full_url.startswith(first):
                raise HTTPError(request.full_url, 503, "fixture", {}, Reply(b"{}"))
            return Reply(b'{"id":"job"}')

        client._urlopen = respond
        self.assertEqual(client.submit(spec, notify="orch"), {"id": "job"})
        self.assertEqual([r.full_url for r in requests], [first + "/api/jobs/notify", second + "/api/jobs/notify"])
        for request in requests:
            self.assertEqual(request.get_header("X-myce-completion-target"), "orch")
            self.assertEqual(json.loads(request.data), {**spec, "authoring_origin": "python"})

    def test_endpoint_failover_preserves_replay_and_identity_rules(self):
        from urllib.error import URLError
        from mycelium.transfer import EndpointConnectError

        first, second = "https://first.invalid", "https://second.invalid"
        for method, path, body, failure, replayed in (
                ("GET", "/api/jobs/job", None, 503, True),
                ("POST", "/api/jobs", {"submission_key": "same-intent"}, 503, True),
                ("POST", "/api/jobs", {}, 503, False),
                ("POST", "/api/jobs/job/cancel", {}, None, True),
                ("POST", "/api/jobs/job/cancel", {}, 503, False),
                ("GET", "/api/jobs/job", None, 401, False),
                ("GET", "/api/jobs/job", None, 302, False)):
            with self.subTest(method=method, path=path, failure=failure, replayed=replayed):
                client = Client(first + "," + second, "fixture", timeout=4)
                requests = []

                def respond(request, **kwargs):
                    requests.append(request)
                    if request.full_url == first + path:
                        self.assertLessEqual(request._mycelium_connect_timeout, 2)
                        if failure is None:
                            raise URLError(EndpointConnectError("fixture"))
                        raise HTTPError(request.full_url, failure, "fixture",
                                        {"Location": second + path}, Reply(b"{}"))
                    return Reply(b"{}")

                client._urlopen = respond
                if replayed:
                    self.assertEqual(client._call(method, path, body, retry=False), {})
                else:
                    with self.assertRaises(APIError) as error:
                        client._call(method, path, body, retry=False)
                    self.assertEqual(error.exception.status, failure)
                self.assertEqual([r.full_url for r in requests],
                                 [first + path, second + path] if replayed else [first + path])
                for request in requests:
                    self.assertEqual(request.get_header("Authorization"), "Bearer fixture")

    def test_installed_fleet_environment_lists_members(self):
        from urllib.error import URLError
        from mycelium.transfer import EndpointConnectError

        first, second = "http://first.invalid:7331", "http://second.invalid:7331"
        with tempfile.TemporaryDirectory() as directory, patch("ssl.OPENSSL_VERSION", "OpenSSL 3.5.0"):
            environment = Path(directory) / "fleet.env"
            environment.write_text(f"MYCE_QUEUE={first},{second}\nMYCE_TOKEN=fixture\n")
            environment.chmod(0o600)
            config = Path(directory) / "config.json"
            config.write_text(json.dumps({"queue": "http://unused.invalid", "environment_file": str(environment)}))
            client = Client.from_installed(config)
            requests = []

            def respond(request, **kwargs):
                requests.append(request.full_url)
                if request.full_url.startswith(first):
                    raise URLError(EndpointConnectError("fixture"))
                return Reply(b"{}")

            client._urlopen = respond
            self.assertEqual(client._call("GET", "/api/jobs/job", None, retry=False), {})
            self.assertEqual(requests, [first + "/api/jobs/job", second + "/api/jobs/job"])
            # A pinned joining authority names one verified address.
            invitation = Path(directory) / "invitation.json"
            invitation.write_text(json.dumps({"version": 1, "fingerprint": "0" * 64, "token": "fixture",
                                              "address": "https://first.invalid,https://second.invalid"}))
            invitation.chmod(0o600)
            config.write_text(json.dumps({"joining_file": str(invitation)}))
            with self.assertRaises(ValueError):
                Client.from_installed(config)

    def test_job_reads_send_package_identity(self):
        from mycelium.client import USER_AGENT
        from importlib.metadata import version, PackageNotFoundError
        try:
            expected = version("mycelium-client")
        except PackageNotFoundError:
            expected = "development"
        self.assertEqual(USER_AGENT, "mycelium-python/" + expected)
        client = Client("http://queue.invalid", "fixture")
        requests = []
        def respond(request, **kwargs):
            requests.append(request)
            if request.selector == "/api/wait":
                return Reply(b'{"jobs":[{"id":"job","state":"succeeded","revision":1}]}')
            return Reply(b'{"id":"job","state":"succeeded"}')
        client._urlopen = respond
        client.get("job")
        client.wait("job")
        self.assertEqual(len(requests), 3)
        self.assertEqual(requests[1].selector, "/api/wait")
        self.assertEqual(requests[2].selector, "/api/jobs/job?view=wait")
        for request in requests:
            self.assertEqual(request.get_header("User-agent"), USER_AGENT)


class LogFollowWaitViewTests(unittest.TestCase):
    def test_pending_wait_reads_and_final_log_drain(self):
        client = Client("http://queue.invalid", "fixture", poll_interval=0.001)
        requests = []
        replies = [b'[{"seq":1,"text":"first"}]',
                   b'{"id":"job","state":"running"}', b'[]',
                   b'{"id":"job","state":"succeeded"}',
                   b'[{"seq":2,"text":"final"}]']
        def respond(request, **kwargs):
            requests.append(request.selector)
            return Reply(replies.pop(0))
        client._urlopen = respond
        chunks = list(client.logs("job", follow=True))
        self.assertEqual([chunk["text"] for chunk in chunks], ["first", "final"])
        self.assertEqual(requests, ["/api/jobs/job/logs?after=0",
                                   "/api/jobs/job?view=wait", "/api/jobs/job/logs?after=1",
                                   "/api/jobs/job?view=wait", "/api/jobs/job/logs?after=1"])
