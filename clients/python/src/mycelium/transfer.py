"""Queue HTTP connections with progress-based transfer timeouts."""
import functools
import hashlib
import http.client
import io
import selectors
import socket
import ssl
import time
from urllib.request import HTTPHandler, HTTPSHandler, HTTPRedirectHandler, build_opener

from .adaptive import MAX_RETRANSMISSION_PERIOD, Progress, RECOVERY_PERIOD

_Poll = getattr(selectors, "PollSelector", selectors.SelectSelector)


class UploadTiming:
    """Evidence shared by one tus upload, never unrelated requests.

    RFC 6298 2.1/2.4 gives TCP a one-second initial/minimum retransmission
    timer. Faster buffered copies cannot prove a dead peer before retransmit.
    Four measured service periods retain Progress's jitter allowance; a server
    Retry-After may raise the window. An owner's deadline still wins.

    Only answered requests measure service. An abandoned request says only
    that the server took longer (Karn's algorithm): like RFC 6298 5.5, each
    consecutive abandonment doubles the window until a request is answered,
    stopping at RFC 6298's 60-second maximum without new evidence, so a
    silent server is given up within a bounded time per request (#2165).
    """
    def __init__(self):
        self.service = self.pressure = 0
        self.timeouts = 0
        self.progress = None  # Monotonic time the server last accepted bytes.

    def observe(self, service, pressure=0):
        self.service = max(self.service, service)
        self.pressure = max(self.pressure, pressure)
        self.timeouts = 0

    def abandoned(self):
        self.timeouts += 1

    def accepted(self, now):
        self.progress = now

    def window(self):
        window = max(RECOVERY_PERIOD, 4 * self.service, self.pressure)
        backoff = window
        for _ in range(self.timeouts):
            if backoff >= MAX_RETRANSMISSION_PERIOD:
                break
            backoff *= 2
        return max(window, min(backoff, MAX_RETRANSMISSION_PERIOD))


class _ProgressReader(io.RawIOBase):
    def __init__(self, transfer, source):
        self.transfer = transfer
        self.source = source

    def readable(self):
        return True

    def readinto(self, buffer):
        return self.transfer.read(self.source.readinto, buffer)

    def close(self):
        self.source.close()
        super().close()


class _ProgressSocket:
    def __init__(self, sock, idle=None, deadline=None, timing=None):
        self.sock = sock
        self.sock.setblocking(False)
        self.idle = idle
        self.deadline = deadline
        self.timing = timing
        self.read_progress, self.write_progress = Progress(), Progress()

    def _budget(self, progress, size):
        budget = self.idle
        if budget is None:
            budget = progress.window(size)
            if self.timing is not None:
                budget = max(budget or 0, self.timing.window())
            if budget is None:
                budget = MAX_RETRANSMISSION_PERIOD
        if self.deadline is not None:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("file transfer owner timeout")
            budget = min(budget, remaining)
        return budget

    def _operation(self, operation, data, progress, *, writing):
        started = time.monotonic()
        waited = False
        while True:
            budget = self._budget(progress, len(data))
            write = writing
            try:
                count = operation(data)
                if count is not None:
                    now = time.monotonic()
                    progress.record(now, now - started, count, waited)
                    return count
            except ssl.SSLWantReadError:
                write = False
            except ssl.SSLWantWriteError:
                write = True
            except BlockingIOError:
                pass
            # OpenSSL may need several readiness events to finish a TLS record.
            # Renew the idle window on readiness, keeping the owner deadline.
            if not self._ready(write, budget):
                raise TimeoutError("file transfer made no network progress")
            waited = True

    def _ready(self, write, budget):
        with _Poll() as selector:
            selector.register(self.sock, selectors.EVENT_WRITE if write else selectors.EVENT_READ)
            return bool(selector.select(budget))

    def read(self, readinto, buffer):
        return self._operation(readinto, buffer, self.read_progress, writing=False)

    def sendall(self, data):
        remaining = memoryview(data)
        while remaining:
            sent = self._operation(self.sock.send, remaining[:16384], self.write_progress, writing=True)
            if not sent:
                raise ConnectionError("file transfer connection closed during upload")
            remaining = remaining[sent:]

    def makefile(self, mode):
        # SocketIO keeps the descriptor alive after urllib closes the connection.
        return io.BufferedReader(_ProgressReader(self, self.sock.makefile(mode, buffering=0)))

    def close(self):
        self.sock.close()


class _UploadResponse(http.client.HTTPResponse):
    def __init__(self, *args, send_body=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._send_body = send_body

    def _read_status(self):
        # The store can answer before reading a byte when another sender
        # won. Only 100 (never a 102 progress update) requests our body.
        while True:
            status = super()._read_status()
            if status[1] not in (http.client.CONTINUE, http.client.PROCESSING):
                return status
            http.client.parse_headers(self.fp)
            if status[1] == http.client.CONTINUE and self._send_body:
                send, self._send_body = self._send_body, None
                send()


class _HTTPConnection(http.client.HTTPConnection):
    def __init__(self, *args, request, **kwargs):
        self._file = getattr(request, "_mycelium_file_transfer", False)
        self._timing = getattr(request, "_mycelium_upload_timing", None)
        self._expect = self._timing is not None and request.get_header("Expect") == "100-continue"
        if self._file and kwargs["timeout"] is None:
            kwargs["timeout"] = self._timing.window() if self._timing else MAX_RETRANSMISSION_PERIOD
        super().__init__(*args, **kwargs)
        self._body_deadline = getattr(request, "_mycelium_transfer_deadline", None)
        header_deadline = getattr(request, "_mycelium_header_deadline", None)
        self._header_deadline = min((d for d in (self._body_deadline, header_deadline)
                                     if d is not None), default=None)
        self._idle = getattr(request, "_mycelium_transfer_idle", None)
        self._connect_timeout = getattr(request, "_mycelium_connect_timeout", None)
        if self._timing is not None:
            self.response_class = _UploadResponse
        if self._connect_timeout is not None or self._header_deadline is not None:
            self._create_connection = self._dial

    def endheaders(self, message_body=None, *, encode_chunked=False):
        if self._expect:
            # urllib sends the fixed-length body immediately even with
            # Expect. Defer its first read until the store owns the offset.
            body = functools.partial(self.send, message_body)
            self.response_class = functools.partial(_UploadResponse, send_body=body)
            message_body = None
        super().endheaders(message_body, encode_chunked=encode_chunked)

    def _header_budget(self, timeout):
        if self._header_deadline is None:
            return timeout
        remaining = self._header_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("file transfer owner timeout")
        return remaining if timeout is None else min(timeout, remaining)

    def _dial(self, address, timeout, source):
        bound = min((limit for limit in (self._header_budget(timeout), self._connect_timeout)
                     if limit is not None), default=None)
        try:
            sock = socket.create_connection(address, bound, source)
        except OSError as error:
            if self._connect_timeout is not None:
                raise EndpointConnectError(str(error)) from error
            raise
        try:
            sock.settimeout(self._header_budget(timeout))
        except OSError:
            sock.close()
            raise
        return sock

    def _connect(self):
        super().connect()

    def connect(self):
        self._connect()
        if self._file:
            self.sock = _ProgressSocket(self.sock, self._idle, self._header_deadline, self._timing)

    def getresponse(self):
        sock = self.sock
        response = super().getresponse()
        if self._file and 200 <= response.status < 300:
            sock.deadline = self._body_deadline
        return response


class _HTTPSConnection(_HTTPConnection, http.client.HTTPSConnection):
    def __init__(self, *args, pin, others=None, last=None, **kwargs):
        self._pin = pin
        self._others = others
        self._last = last  # where the queue answered last, shared by its connections
        super().__init__(*args, **kwargs)
        self._dial_one = self._create_connection

    def _connect(self):
        # The queue can move to another machine, and a process that hangs still
        # takes connections. The one that shakes hands is the queue.
        if self._others is None:
            return self._connect_seat()
        seats = list(dict.fromkeys([*self._last, (self.host, self.port), *self._others()]))
        first = None
        for seat in seats:
            wait = None if seat == seats[-1] else 3 if self.timeout is None else min(3, self.timeout)

            def dial(_, timeout, source=None):
                return self._dial_one(seat, timeout if wait is None else wait, source)
            self._create_connection = dial
            try:
                self._connect_seat()
            except OSError as error:
                if self.sock is not None:
                    self.sock.close()
                    self.sock = None  # Keep HTTPConnection's in-flight request state.
                first = first or error
                continue
            self.sock.settimeout(self._header_budget(self.timeout))
            self._last[:] = [seat]
            return
        raise first

    def _connect_seat(self):
        if self._pin is not None:
            # Learn the leaf without sending HTTP, then recheck the pin on
            # a second handshake that verifies certificate validity.
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
            self._context = context
            super()._connect()
            try:
                cert = self._verified_pin()
            finally:
                self.sock.close()
                self.sock = None  # Keep HTTPConnection's in-flight request state.
            self._context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            self._context.check_hostname = False
            self._context.load_verify_locations(cadata=ssl.DER_cert_to_PEM_cert(cert))
            # The exact leaf is the trust anchor even when it was issued
            # by an intermediate. Still check validity and pin both handshakes.
            self._context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
        super()._connect()
        if self._pin is not None:
            self._verified_pin()

    def _verified_pin(self):
        cert = self.sock.getpeercert(binary_form=True)
        if hashlib.sha256(cert).hexdigest() != self._pin:
            raise ssl.SSLError("queue identity does not match installed authority")
        return cert


class _HTTPHandler(HTTPHandler):
    def http_open(self, req):
        return self.do_open(functools.partial(_HTTPConnection, request=req), req)


class _HTTPSHandler(HTTPSHandler):
    def __init__(self, pin, others=None):
        super().__init__()
        self._pin = pin
        self._others = others
        self._last = []

    def https_open(self, req):
        return self.do_open(functools.partial(_HTTPSConnection, request=req, pin=self._pin, others=self._others, last=self._last), req)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class EndpointConnectError(ConnectionError):
    """The connection failed before any HTTP request could be sent."""


def queue_opener(pin=None, others=None):
    """Open requests to the queue. others() lists every (host, port) it may run at."""
    return build_opener(_HTTPHandler(), _HTTPSHandler(pin, others), _NoRedirect()).open
