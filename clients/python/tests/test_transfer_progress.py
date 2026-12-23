import hashlib
import http.client
import io
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import select
import shutil
import ssl
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.error import URLError

from mycelium import APIError, Client
from mycelium.transfer import _ProgressSocket


class PartialUploadTests(unittest.TestCase):
    def test_tls_encrypted_progress_and_true_stall(self):
        """Both directions refresh the idle window before a TLS record is complete."""
        fixtures = Path(__file__).with_name("fixtures")
        server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_context.load_cert_chain(fixtures / "transfer-cert.pem", fixtures / "transfer-key.pem")
        client_context = ssl.create_default_context(cafile=fixtures / "transfer-cert.pem")
        for stall in (False, True):
            with self.subTest(stall=stall):
                sender, relay_in = socket.socketpair()
                relay_out, receiver = socket.socketpair()
                sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
                idle = 0.6  # Shorter than the time to forward one full 16 KiB record.
                sender.settimeout(3)
                body = b"TLS progress" * 4096
                reply = b"x" * 16384
                received = bytearray()
                stop, throttle, ready = threading.Event(), threading.Event(), threading.Event()

                def relay():
                    try:
                        while not stop.is_set():
                            for source in select.select([relay_in, relay_out], [], [], 0.05)[0]:
                                if source is relay_in and throttle.is_set() and stall:
                                    stop.wait()
                                    return
                                data = source.recv(1024)
                                if not data:
                                    return
                                (relay_out if source is relay_in else relay_in).sendall(data)
                                if throttle.is_set():
                                    stop.wait(0.05)
                    except (OSError, ValueError):
                        pass

                def consume():
                    try:
                        with server_context.wrap_socket(receiver, server_side=True) as connection:
                            ready.set()
                            while len(received) < len(body):
                                chunk = connection.recv(8192)
                                if not chunk:
                                    return
                                received.extend(chunk)
                            connection.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 16384\r\n\r\n")
                            connection.sendall(reply)
                    except OSError:
                        pass

                threads = [threading.Thread(target=relay, daemon=True), threading.Thread(target=consume, daemon=True)]
                for thread in threads:
                    thread.start()
                try:
                    connection = _ProgressSocket(client_context.wrap_socket(sender, server_hostname="localhost"), idle=idle)
                    self.addCleanup(connection.close)
                    self.assertTrue(ready.wait(3))
                    throttle.set()
                    start = time.monotonic()
                    if stall:
                        with self.assertRaises(TimeoutError):
                            connection.sendall(body)
                    else:
                        connection.sendall(body)
                        self.assertGreater(time.monotonic() - start, idle)
                        response = http.client.HTTPResponse(connection)
                        response.begin()
                        connection.close()  # HTTPResponse's file must keep TLS alive.
                        with response:
                            self.assertEqual(response.read(), reply)
                        self.assertEqual(hashlib.sha256(received).digest(), hashlib.sha256(body).digest())
                finally:
                    stop.set()
                    for connection in (sender, receiver, relay_in, relay_out):
                        connection.close()
                    for thread in threads:
                        thread.join()

    def test_installed_tls_pin_preserves_authority(self):
        fixtures = Path(__file__).with_name("fixtures")
        self._pinned_download(fixtures / "transfer-cert.pem", fixtures / "transfer-key.pem",
                              fixtures / "transfer-cert.pem")

    @unittest.skipUnless(shutil.which("openssl"), "requires OpenSSL to sign a temporary chain")
    def test_installed_pin_trusts_only_the_named_leaf_in_a_chain(self):
        from test_serving import certificates
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self._pinned_download(certificates(root), root / "localhost.key", root / "localhost.pem",
                                  wrong_cert=root / "intermediate.pem")

    def _pinned_download(self, chain, key, leaf, wrong_cert=None):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(chain, key)
        requests = []
        body = b"artifact" * 4096
        ref = {"sha256": hashlib.sha256(body).hexdigest(), "size_bytes": len(body)}
        prefix = 8192

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                range_header = self.headers.get("Range")
                requests.append((self.headers.get("Authorization"), self.path, range_header))
                if self.path == "/api/jobs/job":
                    self.reply(200, json.dumps({"id": "job", "state": "succeeded",
                                                "output_refs": {"result": ref}}).encode())
                elif range_header is None:
                    self.reply(200, body[:prefix], length=len(body))
                else:
                    self.reply(206, body[prefix:], content_range=f"bytes {prefix}-{len(body) - 1}/{len(body)}")

            def reply(self, status, payload, *, length=None, content_range=None):
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload) if length is None else length))
                if content_range:
                    self.send_header("Content-Range", content_range)
                self.end_headers()
                self.wfile.write(payload)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with tempfile.TemporaryDirectory() as directory:
            authority = Path(directory) / "joining.json"
            config = Path(directory) / "config.json"
            output = Path(directory) / "output"
            config.write_text(json.dumps({"joining_file": str(authority)}))

            def fingerprint(path):
                return hashlib.sha256(ssl.PEM_cert_to_DER_cert(path.read_text())).hexdigest()

            wrong = fingerprint(wrong_cert) if wrong_cert else "0" * 64
            for pin in (fingerprint(leaf), wrong):
                authority.write_text(json.dumps({"version": 1, "address": f"https://127.0.0.1:{server.server_port}", "token": "fixture", "fingerprint": pin}))
                authority.chmod(0o600)
                client = Client.from_installed(config, transfer_timeout=15)
                client._jitter = lambda: 0
                if pin == wrong:
                    with self.assertRaises(URLError):
                        client.get("job")
                    with self.assertRaises(URLError):
                        client._file_request("PATCH", "/upload", b"must remain private")
                else:
                    self.assertEqual(client.download_result("job", "result", output).read_bytes(), body)
            path = "/api/files/blobs/" + ref["sha256"]
            self.assertEqual(requests, [("Bearer fixture", "/api/jobs/job", None),
                                        ("Bearer fixture", path, None),
                                        ("Bearer fixture", path, f"bytes={prefix}-")])

    def test_installed_fleet_fails_over_to_verified_https(self):
        fixtures = Path(__file__).with_name("fixtures")
        cert = fixtures / "transfer-cert.pem"
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, fixtures / "transfer-key.pem")
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                requests.append(self.headers.get("Authorization"))
                self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        with socket.socket() as unavailable, tempfile.TemporaryDirectory() as directory:
            unavailable.bind(("127.0.0.1", 0))
            port = unavailable.getsockname()[1]
            credentials = Path(directory, "credentials")
            credentials.write_text(f"MYCE_QUEUE=http://127.0.0.1:{port},https://localhost:{server.server_port}\n"
                                   "MYCE_TOKEN=fixture\n")
            credentials.chmod(0o600)
            config = Path(directory, "config.json")
            config.write_text(json.dumps({"environment_file": str(credentials)}))
            with patch.dict("os.environ", {"SSL_CERT_FILE": str(cert), "NO_PROXY": "*"}):
                client = Client.from_installed(config, timeout=4)
                self.assertEqual(client._call("POST", "/cancel", {}, retry=False), {})
                with self.assertRaises(URLError):
                    Client(f"https://127.0.0.1:{server.server_port}", "fixture")._file_request("PATCH", "/upload", b"private")
        self.assertEqual(requests, ["Bearer fixture"])

    def test_installed_credentials_preserve_partial_sends_and_redirect_policy(self):
        """Installed credentials use progress sends before disclosing authority."""
        for scheme, credential_key in (("http", "environment_file"), ("https", "credentials")):
            with self.subTest(scheme=scheme), tempfile.TemporaryDirectory() as directory:
                sent = bytearray()

                class Socket:
                    def send(self, data, flags=0):
                        count = min(7, len(data))
                        sent.extend(data[:count])
                        return count

                    def sendall(self, data):
                        raise AssertionError("installed file upload used cumulative sendall")

                    def makefile(self, mode, *, buffering):
                        return io.BytesIO(b"HTTP/1.1 302 Found\r\nLocation: https://elsewhere.invalid/\r\nContent-Length: 0\r\n\r\n")

                    def setblocking(self, blocking):
                        assert not blocking

                    def close(self):
                        pass

                credentials = Path(directory) / "authority"
                credentials.write_text(f"MYCE_QUEUE={scheme}://queue.invalid\nMYCE_TOKEN=fixture\n")
                credentials.chmod(0o600)
                config = Path(directory) / "config.json"
                config.write_text(json.dumps({"queue": f"{scheme}://queue.invalid", credential_key: str(credentials)}))
                client = Client.from_installed(config)
                connection = http.client.HTTPConnection if scheme == "http" else http.client.HTTPSConnection
                with patch.object(connection, "connect", lambda connection: setattr(connection, "sock", Socket())):
                    with self.assertRaises(APIError) as caught:
                        client._file_request("PATCH", "/upload", b"complete payload")
                self.assertEqual(caught.exception.status, 302)
                self.assertIn(b"Authorization: Bearer fixture\r\n", sent)
                self.assertTrue(sent.endswith(b"complete payload"))
                self.assertEqual(sent.count(b"PATCH /upload"), 1)
