"""Synchronous, standard-library client for the Mycelium HTTP API."""
from __future__ import annotations

import base64
import hashlib
import http.client
from collections import deque
from importlib.metadata import PackageNotFoundError, version
import tempfile
import re
import copy
import datetime as dt
import json
import math
import os
import random
import ssl
import shutil
import signal
import sys
from contextlib import contextmanager
import socket
import shlex
import subprocess
import threading
from dataclasses import dataclass, field
from pathlib import Path
import time
from typing import Any, Callable, Iterator, Literal, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen

from . import quiet
from .adaptive import RECOVERY_PERIOD, Backoff, Pace, retry_after
from .transfer import EndpointConnectError, UploadTiming, queue_opener

try:
    CLIENT_VERSION = version("mycelium-client")
except PackageNotFoundError:
    CLIENT_VERSION = "development"
USER_AGENT = "mycelium-python/" + CLIENT_VERSION
_WAIT_BATCH_SIZE = 256  # batch-v1 wire width

TERMINAL = {"succeeded", "failed", "cancelled"}
# Labels the client's own readers send; any other mapping is labelled python.
_READER_ORIGINS = {"job_spec", "extension"}
_NOTIFY_SUBMIT_PATH = "/api/jobs/notify"
_REPLICA_SUBMIT_PATH = "/api/jobs/replicas"
_REPLICA_QUEUE_PATH = "/api/jobs/replicas/queue"
QUEUE_RETRY_WINDOW = 120.0


class _QueueRecovery:
    """Back off across consecutive failures, bounded by the caller for waits."""

    def __init__(self, clock, jitter):
        self.clock = clock
        self.jitter = jitter or random.random
        self.deadline = None
        self.delay = RECOVERY_PERIOD
        self.last_error = None
        self.pressure = Pace(jitter=jitter)

    def expired(self, owner_end):
        return (self.deadline is not None
                and (owner_end is None or self.deadline < owner_end)
                and self.clock.monotonic() >= self.deadline)

    def error(self):
        return TimeoutError(f"queue still unavailable after {QUEUE_RETRY_WINDOW:g}s of retries")

    def end(self, owner_end):
        if self.deadline is None:
            return owner_end
        return self.deadline if owner_end is None else min(self.deadline, owner_end)

    def pause(self, error, owner_end, started, *, waiting=False, verbose=True):
        now = self.clock.monotonic()
        if isinstance(error, APIError) and error.status == 429:
            self.pressure.observe(now - started)
            delay = self.pressure.next(now, error=error)
        else:
            if self.last_error is None:
                if waiting:
                    if verbose:
                        print("myce: queue stalled or unreachable, still waiting for job status", file=sys.stderr)
                else:
                    self.deadline = now + QUEUE_RETRY_WINDOW
                    print("myce: queue appears to be restarting; retrying", file=sys.stderr)
            self.last_error = error
            factor = 1 + self.jitter()
            delay = max(min(10.0, self.delay * factor), getattr(error, "retry_after", 0) * factor)
            self.delay = min(10.0, 2 * self.delay)
        end = self.end(owner_end)
        self.clock.sleep(delay if end is None else min(delay, max(0, end - now)))


class UnsupportedTLSRuntimeError(RuntimeError):
    """The Python TLS runtime cannot use installed queue authority."""


class IncompleteReplyError(ConnectionError):
    """A Job reply ended early, as during a queue restart; the read may be retried."""


class TransferStalledError(TimeoutError):
    """A file transfer received no data within its progress budget.

    code is "result_download_failed" for download_result, None otherwise.
    """

    def __init__(self, message: str, code: str | None = None):
        super().__init__(f"{code}: {message}" if code else message)
        self.code = code


class _UploadBody:
    """A bounded-memory HTTP body whose reads also verify the upload source."""

    def __init__(self, read: Callable[[int], bytes], length: int, progress: Callable[[], None]):
        self._read = read
        self._progress = progress
        self.remaining = length
        self._waited = 0.0

    def read(self, count: int) -> bytes:
        if self.remaining == 0:
            return b""
        count, waited, notice = quiet.take_turn(min(count, self.remaining))
        self._waited += waited
        if notice and self._waited >= 1:
            quiet.say(notice)
        value = self._read(count)
        if not value:
            raise ValueError("upload source size or SHA-256 mismatch")
        self.remaining -= len(value)
        self._progress()
        return value


class QueueStalledError(TimeoutError):
    """The queue stopped making progress while this call waited.

    The queue may still complete the request. Read-only calls and keyed
    submissions are safe to repeat. code is "queue_stalled".
    """
    code = "queue_stalled"

    def __init__(self, method: str, path: str, waited: float, window: float, cause: Exception | None = None):
        reason = (f"the queue did not answer progress checks ({cause})" if cause is not None
                  else "the queue held its lock with callers waiting")
        super().__init__(
            f"queue_stalled: {method} {path} waited {waited:.3f}s; {reason} for {window:.3f}s; "
            "the request may still complete. Check the queue with "
            "`myce status` or its service log; read-only calls and keyed submissions are safe to repeat")
        self.method, self.path, self.waited, self.window, self.cause = method, path, waited, window, cause


class _UploadPendingError(ConnectionError):
    """A missing session whose blob is not published yet; retry only uploads."""


class APIError(RuntimeError):
    """The queue rejected a request; status and response body are retained."""

    def __init__(self, status: int, body: str, retry_after: float = 0):
        self.retry_after = retry_after
        self.status = status
        self.body = body
        self.code = None
        self.job_id = None
        self.current_revision = None
        message = f"Mycelium HTTP {status}: {body}"
        try:
            response = json.loads(body)
            if isinstance(response, dict):
                self.code = response.get("code")
                self.job_id = response.get("job_id")
                self.current_revision = response.get("current_revision")
                if self.code in {"job_failed", "job_cancelled", "job_spec_invalid", "queue_upgrade_required"}:
                    message = f"{self.code}: {response.get('error', body)}"
        except (ValueError, TypeError):
            pass
        super().__init__(message)


class ModelNotLoadedError(APIError):
    """The model could not load immediately."""

    def __init__(self, error: APIError, reason: str):
        super().__init__(error.status, error.body, error.retry_after)
        self.reason = reason


@dataclass
class EntryOutcome:
    """The finished trip of Client.run_entry or Client.run_command.

    exit_code matches the CLI: 0 when the job succeeded and its outputs were
    downloaded and verified, the command's own exit status when it failed with
    one, otherwise 1. files maps each accepted output name to its local path.
    """
    job: dict[str, Any]
    receipt: dict[str, Any]
    exit_code: int
    files: dict[str, Path] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.exit_code == 0


class EntryPreparationError(RuntimeError):
    """myce run refused or could not confirm the submission.

    exit_code and reason are the CLI's (64 invalid entry or input, 65 changed
    intent or rejected, 69 queue unavailable, 75 busy). receipt holds the
    printed receipt or the full resolve or qualification report, if available.
    """

    def __init__(self, exit_code: int, reason: str, receipt: dict[str, Any] | None):
        super().__init__(f"myce run exited {exit_code}: {reason}")
        self.exit_code, self.reason, self.receipt = exit_code, reason, receipt


class EntryFailedError(RuntimeError):
    """A project job failed or was cancelled. outcome keeps job and exit_code."""

    def __init__(self, outcome: EntryOutcome):
        super().__init__(_failure_message(outcome.job))
        self.outcome, self.exit_code = outcome, outcome.exit_code


class EntryInterrupted(KeyboardInterrupt):
    """The waiter detached; the job continues. exit_code matches CLI code 126."""

    exit_code = 126

    def __init__(self, job_id: str, project: str, key: str):
        super().__init__(f"detached; job {job_id} continues; re-attach: repeat the call with "
                         f"the same key={key!r} (project {project!r}); cancel explicitly: "
                         f"myce cancel {shlex.quote(job_id)} --project {shlex.quote(project)}")
        self.job_id, self.project, self.key = job_id, project, key
        self.cancelled = False


@contextmanager
def _entry_signals():
    # Python only permits signal handlers on the main thread. Other threads
    # retain their owner's signal policy; neither path cancels the job.
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    def interrupt(signum, frame):
        raise KeyboardInterrupt
    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _exit_code(job: Mapping[str, Any]) -> int:
    if job["state"] == "succeeded":
        return 0
    cause = job.get("execution_cause") or {}
    code = cause.get("exit_code")
    if job["state"] == "failed" and cause.get("class") == "command_exit" and isinstance(code, int) and 0 < code <= 255:
        return code
    return 1


# Transport failures and typed HTTP refusals handled by the shared request policy.
REQUEST_ERRORS = (APIError, URLError, TimeoutError, ConnectionError, ssl.SSLError)


def _json_default(value: Any) -> str:
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            raise ValueError("job timestamps must include a timezone")
        return value.isoformat()
    raise TypeError(f"cannot encode {type(value).__name__} as JSON")


def _queue_timestamp(text: str) -> float:
    # Go writes up to nine fractional digits. Python 3.10 accepts six.
    text = re.sub(r"\.(\d+)", lambda match: "." + match[1][:6].ljust(6, "0"), text)
    return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


class WaitIntervention(RuntimeError):
    """The wait ended early so its caller can act. The jobs remain queued or paused."""

    def __init__(self, jobs: list[dict[str, Any]], job_ids: list[str]):
        self.jobs = jobs
        self.job_ids = job_ids
        details = "\n".join(f"{job['id']} {_wait_notice(job, actionable_only=True)}" for job in jobs)
        super().__init__(f"Action needed. After addressing the hold, repeat the wait with the same IDs.\n{details}")


def _wait_notice(job: Mapping[str, Any], *, actionable_only: bool = False) -> str:
    terminal = job["state"] in TERMINAL
    if terminal and actionable_only:
        return ""

    def show(hold):
        return hold.get("code") and (not actionable_only or
            hold.get("owner") == "consumer" and hold["code"] in {"needs_you", "cant_run_anywhere", "parity_required"})

    def describe(hold):
        text = f"{hold['code']} (owner {hold['owner']})"
        if hold.get("scope"):
            text += f" on {hold['scope']}"
        text += f": {hold['detail']}"
        if not terminal and hold["code"] == "machine_off" and hold.get("deadline"):
            text += f" (scheduled return {hold['deadline']})"
        return text if terminal else f"{text}; next: {hold['next']}"

    parts = []
    if (hold := job.get("hold")) and show(hold):
        parts.append(describe(hold))
    for group in job.get("piece_holds", []):
        if show(group["hold"]):
            noun = "piece" if group["count"] == 1 else "pieces"
            parts.append(f"{group['count']} {noun}: {describe(group['hold'])}")
    notice = ". ".join(parts)
    if notice and terminal:
        recovery = job.get("next") or f"check myce status {job['id']} for recovery"
        return f"Last wait: {notice}; next: {recovery}"
    return notice


def _failure_message(job):
    short = job["id"][:8]
    advice = _wait_notice(job) or job.get("next")
    if not advice:
        advice = f"run myce logs {short} for the traceback" if job.get("attempt") else f"check myce status {short} for recovery"
    reason = job.get("reason") or ""
    if (job["state"] == "failed" and job.get("starts") == 0
            and job.get("started_at") is None and job.get("exit_code") is None
            and not (job.get("fan_out") or job.get("pipeline") or job.get("pipeline_tasks"))):
        reason = ". ".join(filter(None, (reason, "No command start recorded")))
    return f"job {short} {job['state']}: {reason}; {advice}"


def _report_wait(job, previous):
    notice = _wait_notice(job)
    if notice and notice != previous:
        print(f"{job['id']} {job['state']}. {notice}", file=sys.stderr)
    return notice


def _job_reply(reply: Any) -> dict[str, Any]:
    if not isinstance(reply, dict) or any(
            not isinstance(reply.get(field), str) or not reply[field]
            for field in ("id", "state")):
        raise APIError(502, json.dumps({
            "code": "job_reply_invalid",
            "error": "queue returned an invalid Job reply: nonempty id and state are required",
        }))
    return reply


def _cancellation_reply(reply: Any) -> dict[str, Any]:
    if not isinstance(reply, dict) or reply.get("will_not_run") is not True:
        raise APIError(502, json.dumps({
            "code": "cancel_reply_invalid",
            "error": "queue did not acknowledge cancellation; retry the same cancellation",
        }))
    return reply


def _read_reply(response: Any) -> bytes:
    try:
        body = response.read()
    except http.client.IncompleteRead:
        raise IncompleteReplyError("queue reply ended early") from None
    length = response.headers.get("Content-Length")
    if length is not None and length.isdigit() and len(body) < int(length):
        raise IncompleteReplyError("queue reply ended early")
    return body


_SUBMIT_UNCERTAIN = "submission may have been accepted; check myce status before submitting again"


def _explain_uncertain_submission(error: Exception) -> None:
    # Preserve the original exception type, errno, and API response fields.
    message = f"{error}: {_SUBMIT_UNCERTAIN}"
    if isinstance(error, OSError) and error.strerror is not None:
        error.strerror += f": {_SUBMIT_UNCERTAIN}"
    else:
        if isinstance(error, json.JSONDecodeError):
            error.msg += f": {_SUBMIT_UNCERTAIN}"
        error.args = (message,)


def _local_name(name: str) -> bool:
    return bool(name) and not name.startswith("/") and "\\" not in name and ":" not in name and all(
        part not in {"", ".", ".."} for part in name.split("/"))


def environment_files(environment, directory):
    """Freeze only the lock and its known companions beside a local job file."""
    if not isinstance(environment, dict) or not environment.get("lock_file") or "files" in environment:
        return
    if not isinstance(environment["lock_file"], str):
        raise ValueError("environment.lock_file must be a relative path")
    lock = Path(os.path.normpath(environment["lock_file"]))
    names = {
        "requirements.txt": ("requirements.txt",),
        "pylock.toml": ("pylock.toml",),
        "uv.lock": ("uv.lock", "pyproject.toml"),
        "pyproject.toml": ("uv.lock", "pyproject.toml"),
        "pixi.lock": ("pixi.lock", "pixi.toml"),
        "package-lock.json": ("package-lock.json", "package.json"),
    }.get(lock.name)
    if not names or lock.anchor or ".." in lock.parts:
        raise ValueError("environment.lock_file must name a supported lock inside the job directory")
    root = directory.resolve(strict=True)
    folder = (root / lock.parent).resolve(strict=True)
    if not folder.is_relative_to(root):
        raise ValueError("environment.lock_file must stay inside the job directory")
    if lock.name == "package-lock.json" and any((folder / n).exists() for n in ("pixi.lock", "pixi.toml")):
        names += ("pixi.lock", "pixi.toml")
    files = {}
    for name in names:
        path = (folder / name).resolve(strict=True)
        if not path.is_relative_to(root) or not path.is_file():
            raise ValueError(f"environment.lock_file requires a regular {name} inside the job directory")
        with path.open("rb") as f:
            data = f.read((1 << 20) + 1)
        if len(data) > 1 << 20:
            raise ValueError(f"environment.lock_file {name} exceeds 1 MiB")
        files[name] = base64.b64encode(data).decode("ascii")
    environment["files"] = files


def _submission_spec(job, *, replicas=None, queue_replicas=False, notify=None):
    spec = _normalize(job)
    if type(queue_replicas) is not bool or (queue_replicas and replicas is None):
        raise ValueError("queue_replicas requires a boolean and a replica count")
    if replicas is not None:
        if type(replicas) is not int or not 1 <= replicas <= 256 or not spec.get("submission_key"):
            raise ValueError("replicas requires an integer from 1 to 256 and a submission_key")
        if notify is not None or "fan_out" in spec:
            raise ValueError("replicas cannot be combined with notify or fan_out")
        spec["fan_out"] = {"pieces": [{"key": str(i)} for i in range(replicas)]}
    # A mapping built here is labelled python; the client's own YAML and
    # extension readers keep theirs. A label copied from a Job reply is replaced.
    if spec.get("authoring_origin") not in _READER_ORIGINS:
        spec["authoring_origin"] = "python"
    return spec


def _normalize(spec: Mapping[str, Any]) -> dict[str, Any]:
    result = copy.deepcopy(dict(spec))
    needs = result.get("needs", {})
    if needs is not None and not isinstance(needs, Mapping):
        raise ValueError("needs must be a mapping")
    platform = needs.get("platform") if needs is not None else None
    if isinstance(platform, list):
        needs["platform"] = {"required": platform}
    elif platform == "any":
        needs["platform"] = {"any": True}
    if isinstance(result.get("environment"), str):
        result["environment"] = {"name": result["environment"]}
    _lower_pin(result)
    pipeline = result.get("pipeline")
    if isinstance(pipeline, dict):
        if result.get("inputs"):
            raise ValueError("pipeline inputs need uploaded file references on tasks or stage files")
        for stage in _pipeline_stages(pipeline):
            if isinstance(stage, dict) and isinstance(job := stage.get("job"), Mapping):
                if job.get("inputs"):
                    raise ValueError("stage inputs need uploaded file references on tasks or stage files")
                if job.get("pipeline") is not None:
                    raise ValueError("a pipeline stage cannot contain a pipeline")
                if job.get("job_priority"):
                    raise ValueError("set job_priority on the pipeline")
                stage["job"] = _normalize(job)
    return result


def _pipeline_stages(pipeline):
    stages = pipeline.get("stages")
    if stages is None:
        return ()
    if not isinstance(stages, (list, tuple)):
        raise ValueError("pipeline.stages must be a list")
    return stages


_PIN_LEGACY = {"host": "allowed_machines, excluded_machines", "device": "needs.gpu.devices", "target": "targets"}


def _lower_pin(spec: dict[str, Any]) -> None:
    """Send advanced.pin in the form every queue release reads, as the CLI does.

    The pin becomes the host list, device selector or target it names plus its
    reason, which is exactly the hard pin a previous-release queue enforces.
    The checks and messages mirror the queue's pinRule; a refused pin raises
    ValueError("job_placement_invalid: ...") before anything is sent.
    """
    advanced = spec.get("advanced")
    pin = advanced.get("pin") if isinstance(advanced, dict) else None
    if not isinstance(pin, Mapping):
        return

    def refuse(message: str) -> None:
        raise ValueError("job_placement_invalid: " + message)

    named = [key for key in ("host", "device", "target") if pin.get(key)]
    if len(named) != 1:
        refuse("advanced.pin names exactly one of host, device or target")
    reason = str(pin.get("reason") or "")
    category, colon, detail = reason.strip().partition(":")
    if not colon or not detail.strip() or category not in ("architecture", "data_residency"):
        refuse('advanced.pin.reason starts with "architecture:" or "data_residency:" and says why')
    key, value = named[0], str(pin[named[0]])
    gpu = (spec.get("needs") or {}).get("gpu") or {}
    holders = [place for place in (advanced, spec) if isinstance(place.get("requirement_reasons"), Mapping)]
    listed = {"host": any(place.get(field) for place in (advanced, spec) for field in ("allowed_machines", "excluded_machines")),
              "device": bool(gpu.get("devices")), "target": bool(spec.get("targets"))}[key]
    if listed or any(key in place["requirement_reasons"] for place in holders):
        refuse(f"advanced.pin.{key} cannot be combined with {_PIN_LEGACY[key]} or requirement_reasons.{key}; keep only the pin")
    target = value.split("/")
    if key == "target" and (len(target) > 3 or not target[0]):
        refuse("advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
    del advanced["pin"]
    # requirement_reasons may sit at top level, under advanced, or both.
    for place in holders or [advanced]:
        place["requirement_reasons"] = {**place.get("requirement_reasons", {}), key: reason}
    if key == "host":
        advanced["allowed_machines"] = [value]
    elif key == "device":
        spec.setdefault("needs", {})["gpu"] = {**gpu, "devices": [value]}
    else:
        os_name, arch, platform = (target + ["", ""])[:3]
        spec["targets"] = [{"os": os_name, "arch": arch, "platform": platform}]
    if not advanced:
        del spec["advanced"]


class Client:
    """Connect using explicit settings or MYCE_QUEUE and MYCE_TOKEN."""

    def __init__(self, url: str | None = None, token: str | None = None,
                 *, timeout: float | None = None, poll_interval: float | None = None,
                 transfer_timeout: float | None = None):
        address = url or os.environ.get("MYCE_QUEUE", "http://127.0.0.1:7331")
        self._origins = ([part.strip().rstrip("/") for part in address.split(",")]
                         if "," in address else [address.rstrip("/")])
        self.url = self._origins[0]
        self._preferred = 0
        for origin in self._origins:
            parsed = urlsplit(origin)
            if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
                raise ValueError("queue URL must be an HTTP(S) URL without credentials, query or fragment")
            if len(self._origins) > 1:
                _ = parsed.port  # Reject malformed ports before any request.
                if parsed.username is not None or parsed.path or "?" in origin or "#" in origin:
                    raise ValueError("queue endpoints must be HTTP(S) origins without credentials, paths or queries")
        if len(self._origins) > 1 and os.environ.get("MYCE_DEV_SESSION_ROOT"):
            raise ValueError("a queue endpoint list requires explicit fleet credentials outside dev authority")
        self.token = os.environ.get("MYCE_TOKEN", "") if token is None else token
        # Project commands use the same authority without putting tokens in argv:
        # "environment" (MYCE_TOKEN), ("installed", config) or None (explicit).
        self._authority: Any = "environment" if token is None else None
        if not self.token:
            raise ValueError("set MYCE_TOKEN or pass token explicitly")
        if (timeout is not None and timeout <= 0) or (poll_interval is not None and poll_interval <= 0):
            raise ValueError("timeout and poll_interval must be positive")
        if transfer_timeout is not None and transfer_timeout <= 0:
            raise ValueError("transfer_timeout must be positive")
        self.transfer_timeout = transfer_timeout
        self.timeout = timeout
        self.poll_interval = poll_interval
        self._clock = time
        self._jitter = None
        self._urlopen = urlopen
        # Waits for an in-flight call; tests substitute their clock.
        self._await = lambda event, seconds: event.wait(seconds)
        self._pin_uploads: dict[tuple[str, str], threading.Event] = {}
        # Tests shorten the file transfer budgets; None uses the defaults.
        self._transfer_idle: float | None = None

    @classmethod
    def from_installed(cls, config: str | Path | None = None, *,
                       timeout: float | None = None, poll_interval: float | None = None,
                       transfer_timeout: float | None = None) -> Client:
        """Use the installed worker/queue authority without exporting credentials.

        Reads worker config first, then queue config if no worker is installed.
        A joining authority retains its certificate pin and refuses redirects.
        Explicit Client(url, token) construction keeps its existing behavior.
        Inside `myce dev -- COMMAND`, the dev session's queue outranks the
        installed authority, and no installed file or fleet token is read.
        """
        if config is None and os.environ.get("MYCE_DEV_SESSION_ROOT"):
            if not os.environ.get("MYCE_QUEUE") or not os.environ.get("MYCE_TOKEN"):
                raise ValueError("incomplete dev session, run the command inside myce dev")
            return cls(timeout=timeout, poll_interval=poll_interval, transfer_timeout=transfer_timeout)
        if ssl.OPENSSL_VERSION.startswith("LibreSSL"):
            raise UnsupportedTLSRuntimeError(
                "Client.from_installed() requires OpenSSL (3 recommended); "
                "macOS system LibreSSL is unsupported for the queue Ed25519 "
                "joining certificate. Detected "
                f"{ssl.OPENSSL_VERSION}. Use Homebrew or python.org Python.")
        from .installed import installed_authority
        # An installed fleet environment can list the shared queue members.
        address, token, opener = installed_authority(config)
        client = cls(address, token, timeout=timeout, poll_interval=poll_interval, transfer_timeout=transfer_timeout)
        client._urlopen = opener
        client._authority = ("installed", Path(config).absolute() if config is not None else None)
        return client

    @staticmethod
    def _retryable(error: Exception, policy: str) -> bool:
        if isinstance(error, TransferStalledError) and policy != "upload":
            return False
        if isinstance(error, QueueStalledError):
            cause = error.cause
            if cause is None:
                return policy == "wait"
            if isinstance(cause, URLError) and not isinstance(cause.reason, OSError):
                return False
            return Client._retryable(cause, policy)
        cause = error.reason if isinstance(error, URLError) else error
        if isinstance(cause, ssl.SSLError):
            # Only known broken-record/connection failures are recoverable.
            # Unknown TLS failures (including installed pin mismatches) fail closed.
            transient = isinstance(cause, ssl.SSLEOFError) or getattr(cause, "reason", None) in {
                "RECORD_LAYER_FAILURE", "UNEXPECTED_EOF_WHILE_READING"}
            if not transient:
                return False
        if policy == "none":
            return False
        if isinstance(error, APIError):
            if policy == "upload":
                if error.status == 409:
                    return error.code == "file_upload_offset_mismatch"
                if error.status == 408 and error.code == "file_upload_interrupted":
                    return True
                return error.status in {408, 429, 500, 502, 503, 504} and error.code in {
                    None, "", "request_failed", "queue_stopping", "client_rate_limited",
                    "observation_shed_control_pressure"}
            if policy == "wait":
                return error.code == "queue_stalled" or (
                    error.code != "job_reply_invalid" and error.status in {408, 429, 502, 503, 504})
            return error.status in {429, 502, 503, 504} and error.code not in {
                "job_reply_invalid", "file_blob_unavailable", "custody_pending", "file_store_busy"}
        return policy in {"read", "keyed", "upload", "wait"}

    def _pause(self, pace: Pace, *, end: float | None = None,
               error: Exception | None = None) -> None:
        delay = pace.next(self._clock.monotonic(), error=error)
        # An explicit polling floor applies only to observations. Fresh pressure
        # must follow the current Retry-After rather than an older local floor.
        if error is None:
            delay = max(self.poll_interval or 0, delay)
        if end is not None:
            delay = min(delay, max(0, end - self._clock.monotonic()))
        self._clock.sleep(delay)

    def _request(self, operation: Callable[[float | None], Any], *,
                 policy: str = "none", end: float | None = None,
                 expired: Callable[[], Exception] = lambda: TimeoutError("queue request timed out"),
                 progress: Callable[[], float | None] | None = None) -> Any:
        """One retry owner; operations that reconcile writes disable inner retries.

        progress, when given, returns the monotonic time the operation last
        made progress, so a failure costs only the work since then.
        """
        recovery = _QueueRecovery(self._clock, self._jitter) if policy in {"read", "keyed"} else None
        backoff = Backoff(jitter=self._jitter)
        while True:
            started = self._clock.monotonic()
            if recovery is not None and recovery.expired(end):
                raise recovery.error() from recovery.last_error
            attempt_end = recovery.end(end) if recovery is not None else end
            remaining = None if attempt_end is None else attempt_end - started
            if remaining is not None and remaining <= 0:
                raise expired()
            try:
                return operation(remaining)
            except REQUEST_ERRORS as error:
                if recovery is not None and recovery.expired(end):
                    raise recovery.error() from error
                if not self._retryable(error, policy):
                    raise
                if recovery is not None:
                    recovery.pause(error, end, started)
                    continue
                since = started
                last = progress() if progress is not None else None
                if last is not None and last > since:
                    since = last
                    backoff.progress()
                now = self._clock.monotonic()
                delay = backoff.next(error, now - since)
                if end is not None:
                    delay = min(delay, max(0, end - now))
                self._clock.sleep(delay)

    def _open_endpoints(self, request: Request, *, timeout: float | None,
                        replay_safe: bool = False) -> Any:
        opener = self._urlopen
        if opener is urlopen and (len(self._origins) > 1 or getattr(request, "_mycelium_file_transfer", False)):
            opener = queue_opener()
        if len(self._origins) == 1:
            return opener(request, timeout=timeout)
        preferred = self._preferred
        end = None if timeout is None else time.monotonic() + timeout
        for offset in range(len(self._origins)):
            index = (preferred + offset) % len(self._origins)
            attempt = copy.copy(request)
            attempt.headers = request.headers.copy()
            attempt.unredirected_hdrs = request.unredirected_hdrs.copy()
            attempt.remove_header("Host")
            attempt.full_url = self._origins[index] + request.selector
            remaining = None if end is None else max(0, end - time.monotonic())
            attempt._mycelium_connect_timeout = (
                5 if remaining is None else min(5, remaining / (len(self._origins) - offset)))
            try:
                response = opener(attempt, timeout=remaining)
            except (HTTPError, URLError, OSError) as error:
                if isinstance(error, HTTPError):
                    unavailable = error.code in {502, 503, 504}
                    if not unavailable and error.code not in {401, 403}:
                        self._preferred = index
                    failover = unavailable and replay_safe
                else:
                    cause = error.reason if isinstance(error, URLError) else error
                    failover = isinstance(cause, (EndpointConnectError, ConnectionRefusedError, socket.gaierror)) or (
                        replay_safe and isinstance(cause, OSError) and self._retryable(error, "read"))
                if not failover or offset + 1 == len(self._origins) or (end is not None and time.monotonic() >= end):
                    raise
                if isinstance(error, HTTPError):
                    error.close()
            else:
                self._preferred = index
                return response

    def _open_request(self, request: Request, *, timeout: float | None,
                      replay_safe: bool = False) -> Any:
        try:
            return self._open_endpoints(request, timeout=timeout,
                                        replay_safe=replay_safe or request.method in {"GET", "HEAD"})
        except HTTPError as error:
            with error:
                body = error.read(4096).decode("utf-8", errors="replace")
            code = error.headers.get("X-Myce-Error-Code")
            failure = APIError(error.code, body, retry_after(error.headers.get("Retry-After"), self._clock.time()))
            failure.code = failure.code or code
            path = request.selector
            if (error.code == 404 and not failure.code and request.method == "GET"
                    and path.startswith("/api/jobs/") and "/" not in path[len("/api/jobs/"):]):
                failure = APIError(404, json.dumps({
                    "code": "queue_upgrade_required",
                    "error": "queue too old for this client; upgrade the queue first",
                }))
            raise failure from None

    def _call(self, method: str, path: str, body: Any = None,
              *, timeout: float | None = None, raw: bool = False, retry: bool = True,
              headers: Mapping[str, str] | None = None, deadline: float | None = None,
              replay_safe: bool = False) -> Any:
        data = None if body is None else json.dumps(body, default=_json_default, allow_nan=False).encode()
        request = Request(self.url + path, data=data, method=method, headers={
            "Authorization": "Bearer " + self.token, "Content-Type": "application/json",
            "User-Agent": USER_AGENT, **(headers or {})})
        budget = self.timeout if timeout is None else timeout
        end = None if budget is None else self._clock.monotonic() + budget
        retry_read = retry and (replay_safe or method in {"GET", "HEAD"})
        replay_safe = replay_safe or method == "POST" and (
            path in {"/api/wait", "/api/resolve", "/api/files/preflight", "/api/extensions"}
            or path in {"/api/jobs", _NOTIFY_SUBMIT_PATH, _REPLICA_SUBMIT_PATH, _REPLICA_QUEUE_PATH}
            and bool(body and body.get("submission_key")))
        def attempt(remaining: float | None) -> Any:
            def run() -> Any:
                with self._open_request(request, timeout=remaining, replay_safe=replay_safe) as response:
                    reply = _read_reply(response)
                    return reply if raw else json.loads(reply)
            attempt_end = None if remaining is None else self._clock.monotonic() + remaining
            if deadline is not None:
                attempt_end = deadline if attempt_end is None else min(attempt_end, deadline)
            return self._watched(method, path, run, deadline=attempt_end)
        return self._request(attempt, policy="read" if retry_read else "none", end=end)

    def _watched(self, method: str, path: str, run: Callable[[], Any],
                 *, deadline: float | None = None) -> Any:
        """Bound one call by queue progress instead of a fixed timeout.

        A call still waiting after one transport recovery period reads
        GET /api/ping. It keeps waiting while the queue releases its lock or
        nobody waits on it, and raises QueueStalledError once releases have not
        moved, with callers waiting, for four of the queue's own p99 request
        periods (at least four recovery periods), or ping gave no answer for that
        long. A queue without progress evidence leaves the call to the caller's
        timeout. Held batch waits read the wait index and are not watched.
        """
        if deadline is None and path.split("?", 1)[0] in {"/api/ping", "/api/wait"}:
            return run()
        outcome: dict[str, Any] = {}
        done = threading.Event()

        def worker() -> None:
            try:
                outcome["value"] = run()
            except BaseException as error:  # Re-raised in the caller's thread.
                outcome["error"] = error
            finally:
                done.set()

        threading.Thread(target=worker, name="mycelium-call", daemon=True).start()
        if deadline is not None:
            # Socket timeouts bound individual I/O calls. The owner deadline
            # also bounds a reply that keeps arriving in small pieces.
            remaining = max(0, deadline - self._clock.monotonic())
            if not self._await(done, remaining) or self._clock.monotonic() >= deadline:
                raise TimeoutError("queue request timed out")
        elif self._watch_progress(method, path, done):
            done.wait()
        if "error" in outcome:
            raise outcome["error"]
        return outcome["value"]

    def _watch_progress(self, method: str, path: str, done: threading.Event) -> bool:
        """Return True when the call should simply finish; raise on a stall."""
        started = progress_at = self._clock.monotonic()
        window, wait = 4 * RECOVERY_PERIOD, RECOVERY_PERIOD  # fast calls never probe
        releases, seen, cause = None, False, None
        request = Request(self.url + "/api/ping", method="GET", headers={
            "Authorization": "Bearer " + self.token, "User-Agent": USER_AGENT})
        while not self._await(done, wait):
            probe_started = self._clock.monotonic()
            try:
                with self._open_request(request, timeout=window) as response:
                    reply = json.loads(_read_reply(response))
                if not isinstance(reply, dict):
                    raise ValueError("invalid ping reply")
                if "queue_progress" not in reply:
                    return True  # Legacy queue with no progress evidence.
                progress = reply["queue_progress"]
                if not isinstance(progress, dict):
                    raise ValueError("invalid queue progress")
                for field in ("releases", "waiting"):
                    value = progress.get(field)
                    if type(value) is not int or value < 0:
                        raise ValueError("invalid queue progress counter")
                p99 = float(progress.get("p99_ms", 0)) / 1000
                if not math.isfinite(p99) or p99 < 0:
                    raise ValueError("invalid queue latency")
            except APIError as error:
                if error.status == 404:
                    return True  # No evidence from this queue: the caller's timeout applies.
                progress, cause = None, error
            except (ValueError, TypeError, OverflowError):
                progress, cause = None, ConnectionError("queue returned invalid progress evidence")
            except REQUEST_ERRORS as error:
                progress, cause = None, error
            now = self._clock.monotonic()
            if progress is not None:
                cause = None
                window = max(4 * RECOVERY_PERIOD, 4 * (p99 + now - probe_started))
                if not seen or progress.get("releases") != releases or not progress.get("waiting"):
                    progress_at = now
                seen, releases = True, progress.get("releases")
            quiet = now - progress_at
            if quiet >= window:
                if done.is_set():
                    return True
                raise QueueStalledError(method, path, now - started, window, cause)
            # Probe about four times per window, and again just as it would close.
            wait = max(RECOVERY_PERIOD, min(window / 4, window - quiet))
        return True

    def preview_replicas(self, jobs, *, replicas=1, queue_replicas=False, load_ms=(), replaces=()):
        """Compare alternative replica sets on one snapshot, without binding a key.

        "best" in the reply is the index of the set to submit, given how long each
        takes to load. It is None while the replicas in replaces, which would be
        withdrawn for it, stand as well.
        """
        if type(replicas) is not int or not 1 <= replicas <= 256:
            raise ValueError("replicas requires an integer from 1 to 256")
        pieces = [{"key": str(i)} for i in range(replicas)]
        sets = [dict(_normalize(job), submission_key="preview", fan_out={"pieces": pieces}) for job in jobs]
        request = dict(sets=sets, queued=queue_replicas)
        if load_ms:
            request["load_ms"] = list(load_ms)
        if replaces:
            request["replaces"] = list(replaces)
        return self._call("POST", "/api/resolve?replica_preview=1", request, replay_safe=True)

    def submit(self, job: Mapping[str, Any] | str | Path, *, timeout: float | None = None,
               notify: str | None = None, replicas: int | None = None,
               queue_replicas: bool = False) -> dict[str, Any]:
        """Submit a mapping, YAML text, or a pathlib.Path to a YAML file.

        An identical project, submission_key and spec return the retained job,
        even if it has ended. Use a fresh key for new work; reuse it after an
        uncertain submit. A different spec under the same key raises APIError.
        notify names a registered completion receiver for the job's project.
        replicas requests immediate, all-or-nothing admission of that many
        copies of a keyed preemptible interactive job. With queue_replicas=True
        the copies wait in rank order and can start independently.

        after={"job": parent_id, "outputs": {local: "KEY/OUTPUT_NAME"}}
        waits for the whole fan-out parent. Set after.piece for early single-piece
        readiness on an ordinary job. fan_out may accompany the whole-parent form.

        A keyed pipeline contains stages and input tasks. The response maps
        keys to ordinary job IDs in pipeline_tasks[task_key][stage_name].
        """
        if not isinstance(job, Mapping):
            return self.submit_yaml(job, timeout=timeout, notify=notify, replicas=replicas,
                                    queue_replicas=queue_replicas)
        spec = _submission_spec(job, replicas=replicas, queue_replicas=queue_replicas, notify=notify)
        budget = self.timeout if timeout is None else timeout
        end = None if budget is None else self._clock.monotonic() + budget
        started = False

        def attempt(remaining):
            nonlocal started
            started = True
            if queue_replicas:
                return self._call("POST", _REPLICA_QUEUE_PATH, spec, timeout=remaining, retry=False)
            if replicas is not None:
                try:
                    return self._call("POST", _REPLICA_SUBMIT_PATH, spec, timeout=remaining, retry=False)
                except APIError as error:
                    if error.status == 409 and error.code == "model_not_loaded":
                        body = json.loads(error.body)
                        reason = body.get("error")
                        if isinstance(reason, str):
                            raise ModelNotLoadedError(error, reason) from error
                    raise
            if notify is not None:
                return self._call("POST", _NOTIFY_SUBMIT_PATH, spec, timeout=remaining, retry=False,
                                  headers={"X-Myce-Completion-Target": notify})
            try:
                return self._call("POST", "/api/jobs", spec, timeout=remaining, retry=False)
            except APIError as error:
                # The previous queue may reject the label before creating work.
                if (spec.get("authoring_origin") != "python" or error.code != "job_execution_invalid"
                        or "authoring_origin" not in error.body):
                    raise
                del spec["authoring_origin"]
                remaining = None if end is None else max(0, end - self._clock.monotonic())
                return self._call("POST", "/api/jobs", spec, timeout=remaining, retry=False)
        keyed = bool(spec.get("submission_key"))
        try:
            reply = self._request(attempt, policy="keyed" if keyed else "none", end=end,
                                  expired=lambda: TimeoutError("timed out submitting keyed job; retry the same key"
                                                               if keyed else "timed out before submitting job"))
        except (APIError, ConnectionResetError, BrokenPipeError, http.client.RemoteDisconnected,
                IncompleteReplyError, TimeoutError, json.JSONDecodeError) as error:
            gateway = (isinstance(error, APIError) and error.code is None
                       and error.status in {502, 503, 504})
            if not keyed and started and (gateway or not isinstance(error, (APIError, QueueStalledError))):
                _explain_uncertain_submission(error)
            raise
        if not isinstance(reply, dict) or not isinstance(reply.get("id"), str) or not reply["id"]:
            error = APIError(502, '{"code":"job_reply_invalid","error":"submission acknowledgement is missing a job ID"}')
            if not keyed:
                _explain_uncertain_submission(error)
            raise error
        return reply

    def submit_yaml(self, source: str | Path, *, timeout: float | None = None,
                    notify: str | None = None, replicas: int | None = None,
                    queue_replicas: bool = False) -> dict[str, Any]:
        """Pass Path to freeze locks next to the job file, or str for self-contained YAML text."""
        try:
            import yaml
        except ImportError:
            raise ImportError("YAML submission requires mycelium-client[yaml]") from None
        text = source.read_text(encoding="utf-8") if isinstance(source, Path) else source
        job = yaml.safe_load(text)
        if not isinstance(job, Mapping):
            raise ValueError("job YAML must contain one mapping")
        if isinstance(source, Path):
            if isinstance(pipeline := job.get("pipeline"), dict):
                for stage in _pipeline_stages(pipeline):
                    if isinstance(stage, dict) and isinstance(stage.get("job"), dict):
                        environment_files(stage["job"].get("environment"), source.parent)
            else:
                environment_files(job.get("environment"), source.parent)
        return self.submit({**job, "authoring_origin": "job_spec"}, timeout=timeout, notify=notify,
                           replicas=replicas, queue_replicas=queue_replicas)

    def submit_and_wait(self, job: Mapping[str, Any], *, timeout: float | None = None,
                        notify: str | None = None) -> dict[str, Any]:
        """Retry this call with the same spec/key after an uncertain response.

        Transport/overload retries reuse the identical key/spec until the owner timeout.
        No automatic replay of unkeyed work or application side effects.
        Returns all terminal states; inspect state before consuming results.
        """
        if not job.get("submission_key"):
            raise ValueError("submit_and_wait requires submission_key")
        spec = _normalize(job)
        end = None if timeout is None else self._clock.monotonic() + timeout
        submitted = self.submit(spec, timeout=timeout, notify=notify)
        remaining = None if end is None else max(0, end - self._clock.monotonic())
        return self.wait(submitted["id"], timeout=remaining)

    def run(self, extension: str, *, inputs: Mapping[str, str | Path],
            outputs: str | Path, key: str, project: str, class_: str = "",
            after: Mapping[str, Any] | None = None,
            timeout: float | None = None, notify: str | None = None) -> dict[str, Any]:
        """Upload, submit/wait by key, and download the extension's declared outputs.

        Retry identical inputs/extension/project/class/key after a lost response.
        Returns the accepted job; failures include recovery guidance.
        """
        if not extension or not key or not project or not str(outputs):
            raise ValueError("run requires extension, outputs directory, key and project")
        if not all(_local_name(name) for name in inputs):
            raise ValueError("input names must be clean relative paths")
        files = {name: self.upload_file(source, project=project, class_=class_) for name, source in inputs.items()}
        job = self.submit_and_wait({"name": extension, "project": project, "class": class_,
                                    "extension": extension, "submission_key": key, "authoring_origin": "extension",
                                    "files": files, **({"after": copy.deepcopy(dict(after))} if after is not None else {})},
                                   timeout=timeout, notify=notify)
        if job.get("files_expired"):
            raise APIError(410, json.dumps({"code": "result_expired", "error": "stored job files expired after the retention window"}))
        if job["state"] != "succeeded":
            raise APIError(409, json.dumps({"code": "job_" + job["state"], "job_id": job["id"],
                "error": _failure_message(job)}))
        self.download_results(job, outputs)
        return job

    def run_command(self, args: Sequence[str], *,
                    mode: Literal["run", "resolve", "verified", "qualify"] = "run",
                    summary: bool = False, resumable: bool = False, lock: str | None = None,
                    needs: Mapping[str, Any] | None = None,
                    inputs: Mapping[str, str | Path] | None = None, outputs: Sequence[str] = (),
                    references: Mapping[str, str | Path] | None = None,
                    root: str | Path | None = None, key: str | None = None,
                    class_: str | None = None, deadline: str | None = None,
                    priority: Literal["urgent", "normal", "low"] | None = None, preemptible: bool = False,
                    wait: bool = True, out: str | Path | None = None,
                    timeout: float | None = None, check: bool = True,
                    myce: str | Path | None = None) -> EntryOutcome | dict[str, Any]:
        """Run an argv from a Git root with the files as they are on disk.

        'resolve' returns discovery and placement without uploading files or
        submitting. With summary=True, 'resolve' groups equivalent targets
        and omits file lists and trial keys. 'run' submits once. 'verified'
        requires prior reference matches. Only 'qualify' permits repeating a safe fixture on untested
        routes before submitting the verified job. references maps output
        names to local files and implies those outputs. A failed preview or
        comparison keeps the report in EntryPreparationError.receipt.

        Set resumable=True only for commands that save and restore local
        file checkpoints. Reference comparisons need fresh runs. For low
        priority, allow restart with preemptible=True or use checkpoints.
        deadline is an RFC3339 job deadline, distinct from the wait timeout.

        The CLI detects the project's lock. Set lock to a lock file in the
        project root to choose one, or to "none" for the worker's own tools.

        After preparation (including any trials), wait=False returns the job
        receipt. Otherwise wait for the final job with the given timeout and
        verify its outputs in out. Recovery and errors match run_entry.
        """
        if not args or isinstance(args, (str, bytes)) or not args[0] or isinstance(outputs, (str, bytes)):
            raise ValueError("run_command needs a nonempty argv and a sequence of output names")
        if mode not in ("run", "resolve", "verified", "qualify"):
            raise ValueError("mode must be run, resolve, verified or qualify")
        if not isinstance(resumable, bool):
            raise ValueError("resumable needs a boolean")
        if mode != "resolve" and wait and (outputs or references) and out is None:
            raise ValueError("run_command needs out=DIR to download outputs when wait=True")
        flags = ["--portable"]
        if resumable:
            flags += ["--resumable"]
        if lock is not None:
            flags += ["--lock", lock]
        if mode == "qualify":
            flags += ["--qualify"]
        if mode in ("qualify", "verified"):
            flags += ["--verified"]
        if needs is not None:
            flags += ["--needs", json.dumps(dict(needs), allow_nan=False)]
        for name in outputs:
            flags += ["--output", name]
        for dest, local in (references or {}).items():
            flags += ["--reference", f"{dest}={local}"]
        return self._run_project(flags, args, root=root, inputs=inputs, key=key, class_=class_,
                                 deadline=deadline, priority=priority, preemptible=preemptible,
                                 wait=wait, out=out, timeout=timeout, check=check, myce=myce,
                                 resolve=mode == "resolve", summary=summary)

    def run_entry(self, name: str | None = None, *, out: str | Path | None = None,
                  mode: Literal["run", "resolve"] = "run", summary: bool = False,
                  wait: bool = True, args: Sequence[str] = (),
                  inputs: Mapping[str, str | Path] | None = None, key: str | None = None,
                  class_: str | None = None, deadline: str | None = None,
                  priority: Literal["urgent", "normal", "low"] | None = None, preemptible: bool = False,
                  root: str | Path | None = None,
                  adapter: str | Path | None = None, timeout: float | None = None,
                  check: bool = True, myce: str | Path | None = None,
                  notify: str | None = None) -> Any:
        """Run a .mycelium/adapter.yaml entry: submit, wait, download and verify.

        mode="resolve" previews the entry with these inputs and arguments.
        It returns placement advice without uploading or starting a job.
        Add summary=True to group identical placement decisions.
        Use priority to override the entry's level, preemptible=True to
        allow restarting from scratch, and deadline for an RFC3339 job deadline.

        Submission is myce run --entry itself, so source freezing, the key,
        environment locks and the local receipt match the CLI exactly: the same
        entry and key from Python or the CLI reuse a retained job.
        Use a fresh key for a repeat. name defaults to the
        adapter's default entry; args are appended to its command; inputs add
        per-submission files {DEST: PATH}. root is the project directory (default:
        the current directory); adapter overrides root/.mycelium/adapter.yaml.
        notify names a registered completion receiver for the entry's project.

        wait=False returns the receipt (job_id, key, project). Otherwise it waits,
        downloads every accepted output into out and returns an EntryOutcome. A
        failed or cancelled job raises EntryFailedError unless check=False. A
        timeout raises TimeoutError and leaves the job running. Ctrl-C or SIGTERM
        detaches and raises EntryInterrupted (exit_code=126); the job continues.
        The CLI (myce on PATH, or myce=) uses this client's installed or environment authority.
        """
        if mode not in ("run", "resolve"):
            raise ValueError("mode must be run or resolve")
        if isinstance(args, (str, bytes)):
            raise ValueError("args must be a sequence of arguments, such as ['--count=2']")
        if mode == "run" and wait and out is None:
            raise ValueError("run_entry needs out=DIR when wait=True")
        root = Path.cwd() if root is None else Path(root).absolute()
        adapter = root / ".mycelium" / "adapter.yaml" if adapter is None else Path(adapter).absolute()
        flags = ["--adapter", str(adapter)]
        if name:
            flags += ["--entry", name]
        return self._run_project(flags, args, root=root, inputs=inputs, key=key, class_=class_,
                                 deadline=deadline, priority=priority, preemptible=preemptible,
                                 wait=wait, out=out, timeout=timeout, check=check, myce=myce, notify=notify,
                                 resolve=mode == "resolve", summary=summary)

    def _run_project(self, flags, args, *, root, inputs, key, class_, deadline, priority, preemptible,
                     wait, out, timeout, check, myce, notify=None, resolve=False, summary=False):
        if not isinstance(preemptible, bool):
            raise ValueError("preemptible needs a boolean")
        if summary and not resolve:
            raise ValueError("summary is for mode='resolve'")
        if resolve:
            flags += ["--resolve"]
            if summary:
                flags += ["--summary"]
        binary = str(myce) if myce is not None else shutil.which("myce")
        if not binary:
            raise FileNotFoundError("project commands need the installed myce CLI on PATH (or pass myce=)")
        if self._authority is None:
            raise ValueError("project commands use installed authority: construct with Client.from_installed() "
                             "or configure MYCE_TOKEN in the environment")
        command = [binary, "run", *flags]
        environment = dict(os.environ)
        if self._authority == "environment":
            if environment.get("MYCE_TOKEN") != self.token:
                raise ValueError("MYCE_TOKEN changed, construct a new client in the current session")
            command += ["--queue", ",".join(self._origins)]
        else:
            # Let the CLI read the address and its pin together. An explicit
            # queue would override the installed joining authority.
            for variable in ("MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE"):
                environment.pop(variable, None)
            if self._authority[1] is not None:
                command += ["--config", str(self._authority[1])]
        if key:
            command += ["--key", key]
        if class_:
            command += ["--class", class_]
        if deadline is not None:
            command += ["--deadline", deadline]
        if priority is not None:
            command += ["--priority", priority]
        if preemptible:
            command += ["--preemptible"]
        if notify is not None:
            command += ["--notify", notify]
        elif wait or resolve:
            environment.pop("MYCE_NOTIFY", None)
        for dest, local in (inputs or {}).items():
            command += ["--input", f"{dest}={local}"]
        command += ["--", *map(str, args)]
        prepared = subprocess.run(command, cwd=root, env=environment, stdin=subprocess.DEVNULL,
                                  capture_output=True, text=True)
        raw = prepared.stdout.strip()
        try:
            receipt = json.loads(raw if resolve else raw.rsplit("\n", 1)[-1])
        except ValueError:
            receipt = None
        if prepared.returncode != 0 or not isinstance(receipt, dict) or not (resolve or receipt.get("job_id")):
            reason = (prepared.stderr.strip().splitlines() or ["no receipt printed"])[-1]
            raise EntryPreparationError(prepared.returncode, reason, receipt if isinstance(receipt, dict) else None)
        if resolve or not wait:
            return receipt
        with _entry_signals():
            try:
                job = self.wait(receipt["job_id"], timeout=timeout)
                outcome = EntryOutcome(job=job, receipt=receipt, exit_code=_exit_code(job))
                if outcome.ok and out is not None:
                    outcome.files = self.download_results(job, out)
                elif not outcome.ok and check:
                    raise EntryFailedError(outcome)
                return outcome
            except KeyboardInterrupt:
                detached = EntryInterrupted(receipt["job_id"], receipt["project"], receipt["key"])
                print(str(detached), file=sys.stderr)
                raise detached from None

    def _file_request(self, method, path, data=None, headers=None, *,
                      timing=None, deadline=None, headers_timeout=None):
        remaining = None if deadline is None else deadline - self._clock.monotonic()
        if remaining is not None and remaining <= 0:
            raise TransferStalledError("file transfer owner timeout")
        started = self._clock.monotonic()
        try:
            response = self._file_request_once(method, path, data, headers, remaining, timing,
                                               headers_timeout=headers_timeout)
        except TransferStalledError:
            if timing is not None:
                timing.abandoned()  # Not a service sample: it never answered.
            raise
        except APIError as error:
            if timing is not None:
                timing.observe(self._clock.monotonic() - started, error.retry_after)
            raise
        if timing is not None:
            now = self._clock.monotonic()
            timing.observe(now - started, retry_after(response.headers.get("Retry-After"), self._clock.time()))
            if method == "PATCH":
                timing.accepted(now)
        return response

    def _file_request_once(self, method: str, path: str, data: bytes | _UploadBody | None,
                           headers: Mapping[str, str] | None, owner_timeout, timing, *, headers_timeout):
        headers = dict(headers or {})
        if method == "PATCH" and timing is not None:
            headers["X-Myce-Upload-Finalizing"] = "1"
            headers["X-Myce-Upload-Progress"] = f"{timing.window() / 4:.6f}s"
        if isinstance(data, bytes):
            headers["Content-Length"] = str(len(data))
        request = Request(self.url + path, data=data,
                          method=method, headers={"Authorization": "Bearer " + self.token, **headers})
        request._mycelium_file_transfer = True
        request._mycelium_upload_timing = timing if method == "PATCH" else None
        request._mycelium_transfer_idle = self._transfer_idle
        now = time.monotonic()
        if owner_timeout is not None:
            request._mycelium_transfer_deadline = now + owner_timeout
        if headers_timeout is not None:
            request._mycelium_header_deadline = now + headers_timeout
        budget = min((limit for limit in (self._transfer_idle, owner_timeout, headers_timeout)
                      if limit is not None), default=None)
        try:
            return self._open_request(request, timeout=budget)
        except (TimeoutError, URLError) as error:
            cause = error.reason if isinstance(error, URLError) else error
            if isinstance(cause, TimeoutError):
                raise TransferStalledError("file transfer made no network progress") from None
            raise

    def upload_file(self, source: str | Path, *, project: str = "", class_: str = "",
                    expected_sha256: str | None = None) -> dict[str, Any]:
        """Upload a job input. Check a supplied content pin before claiming or sending it."""
        timing = UploadTiming()
        last_body_read = 0.0
        end = None if self.transfer_timeout is None else self._clock.monotonic() + self.transfer_timeout
        def request(*args, **kwargs):
            return self._file_request(*args, **kwargs, timing=timing, deadline=end)
        source = Path(source)
        digest = hashlib.sha256()
        size = 0

        def identity(stream):
            info = os.fstat(stream.fileno())
            return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns

        with source.open("rb") as stream:
            pinned = identity(stream) if expected_sha256 is not None else None
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
                size += len(chunk)
            if pinned and (digest.hexdigest() != expected_sha256 or identity(stream) != pinned):
                raise ValueError("upload source size or SHA-256 mismatch")
        ref = {"sha256": digest.hexdigest(), "size_bytes": size}
        endpoint = "/api/files/uploads/" + ref["sha256"]
        headers = {"Tus-Resumable": "1.0.0"}
        if project:
            claim = self._call("POST", "/api/files/input-claims", {"project": project, "class": class_, "file": ref})
            headers["X-Myce-Input-Claim"] = claim["id"]
        if pinned:
            headers["X-Myce-Join-Upload"] = "1"
        def verified_blob():
            with request("HEAD", "/api/files/blobs/" + ref["sha256"], headers=headers) as response:
                if (response.headers.get("Content-Length") != str(size) or
                        response.headers.get("ETag") != '"' + ref["sha256"] + '"'):
                    raise ValueError("stored file identity mismatch")
            return ref

        def attempt(read):
            try:
                return verified_blob()
            except APIError as error:
                if error.status not in (404, 410):
                    raise
            with request("POST", "/api/files/uploads/", b"", headers={
                    **headers, "Upload-Length": str(size),
                    "Upload-Metadata": "sha256 " + base64.b64encode(ref["sha256"].encode()).decode()
                    + ",purpose " + base64.b64encode(b"job-input").decode()}) as response:
                join = pinned and response.headers.get("X-Myce-Join-Upload") == "1"
                progress = response.headers
            if "Upload-Offset" not in progress or "Upload-Length" not in progress:
                # An older queue or an already published blob. Check for a
                # lost final acknowledgement before asking for the session.
                try:
                    return verified_blob()
                except APIError as error:
                    if error.status not in (404, 410):
                        raise
                with request("HEAD", endpoint, headers=headers) as response:
                    progress = response.headers
            offset = int(progress["Upload-Offset"])
            length = int(progress["Upload-Length"])
            if length != size or not 0 <= offset <= size:
                raise ValueError("invalid upload offset/length")
            prefix = offset
            while prefix:
                chunk = read(min(1024 * 1024, prefix))
                if not chunk:
                    raise ValueError("input changed during upload")
                prefix -= len(chunk)
            # A final offset can still need publication after a lost reply.
            # In that case retry publication with an empty PATCH.
            length = size - offset
            def body_progress():
                nonlocal last_body_read
                last_body_read = self._clock.monotonic()
            body = _UploadBody(read, length, body_progress)
            with request("PATCH", endpoint, body, {
                    **({"Expect": "100-continue"} if join and length else {}),
                    **headers, "Content-Type": "application/offset+octet-stream",
                    "Content-Length": str(length), "Upload-Offset": str(offset)}) as response:
                if body.remaining or int(response.headers["Upload-Offset"]) != size:
                    raise ValueError("invalid upload acknowledgement")
                if response.headers.get("X-Myce-Verified-Upload") == ref["sha256"]:
                    return ref
            return verified_blob()

        def reconciled_attempt():
            # Hash the exact prefix/chunks read by this attempt. Reopening and
            # hashing after a 404 would miss a changed PATCH if the file had
            # already been restored to its original bytes by then.
            digest = hashlib.sha256()
            actual_size = 0
            short_source = False
            with source.open("rb") as stream:
                def read(count):
                    nonlocal actual_size, short_source
                    if end is not None and self._clock.monotonic() >= end:
                        raise TransferStalledError("file transfer owner timeout")
                    chunk = stream.read(count)
                    # A pinned path can be replaced between the initial hash
                    # and a resumed PATCH. Check before handing bytes to HTTP.
                    if pinned and identity(stream) != pinned:
                        raise ValueError("upload source size or SHA-256 mismatch")
                    digest.update(chunk)
                    actual_size += len(chunk)
                    short_source = short_source or (len(chunk) < count and actual_size < size)
                    return chunk

                def verify_source():
                    # A verified HEAD or a competing upload can finish
                    # without us sending a body. The pin checked all bytes.
                    if pinned and actual_size == 0 and not short_source:
                        if identity(stream) != pinned:
                            raise ValueError("upload source size or SHA-256 mismatch")
                        return
                    while read(1024 * 1024):
                        pass
                    if short_source or actual_size != size or digest.hexdigest() != ref["sha256"]:
                        raise ValueError("upload source size or SHA-256 mismatch")

                try:
                    result = attempt(read)
                except REQUEST_ERRORS as error:
                    if not (isinstance(error, APIError) and error.status in (404, 410)) and not self._retryable(error, "upload"):
                        raise
                    verify_source()
                    if not isinstance(error, APIError) or error.status not in (404, 410):
                        raise
                    # A verified blob plus verified source proves completion.
                    try:
                        return verified_blob()
                    except APIError as missing:
                        if missing.status not in (404, 410):
                            raise
                        raise _UploadPendingError(str(error)) from error
                verify_source()
                return result

        def send(remaining):
            if expected_sha256 is None:
                return reconciled_attempt()
            # Coordinate only overlapping transfers by this client. Each
            # caller checks its own file, obtains its own claim and verifies
            # the blob with that claim, even if the first sender failed.
            key = project, expected_sha256
            done = threading.Event()
            while (other := self._pin_uploads.setdefault(key, done)) is not done:
                if not self._await(other, remaining):
                    raise TransferStalledError("file transfer owner timeout")
                remaining = None if end is None else end - self._clock.monotonic()
            try:
                return reconciled_attempt()
            finally:
                del self._pin_uploads[key]
                done.set()

        return self._request(send, policy="upload", end=end,
                             expired=lambda: TransferStalledError("file transfer owner timeout"),
                             progress=lambda: max(timing.progress or 0, last_body_read))

    def download_result(self, job_id: str, artifact: str, destination: str | Path) -> Path:
        """Fetch an accepted artifact.

        artifact is a manifest key; destination is an explicit caller path.
        Queue/worker paths are never interpreted as local paths.
        """
        job = self.get(job_id)
        if job.get("files_expired"):
            raise APIError(410, json.dumps({"code": "result_expired", "error": "stored job files expired after the retention window"}))
        if job["state"] != "succeeded":
            raise APIError(409, json.dumps({"code": "request_stale", "error": "job has no accepted result"}))
        ref = (job.get("output_refs") or {}).get(artifact)
        if ref is None:
            raise APIError(404, json.dumps({"code": "artifact_unknown", "error": "accepted artifact not found"}))
        return self._download_ref(ref, destination)

    def download_results(self, job: str | Mapping[str, Any], destination: str | Path) -> dict[str, Path]:
        """Download every accepted output of a succeeded job into a directory.

        job is an ID or a Job reply from get() or wait(). Files land at destination/NAME
        (destination/PIECE/NAME for a fan-out parent) and are checked against their
        recorded size and SHA-256. Returns {name: path}.
        Raises APIError (result_expired, request_stale) when the job has no
        accepted result to fetch.
        """
        if isinstance(job, str):
            job = self.get(job)
        if job.get("files_expired"):
            raise APIError(410, json.dumps({"code": "result_expired", "error": "stored job files expired after the retention window"}))
        if job["state"] != "succeeded":
            raise APIError(409, json.dumps({"code": "request_stale", "error": "job has no accepted result"}))
        refs = dict(job.get("output_refs") or {})
        fan_out = job.get("fan_out") or {}
        pieces = fan_out.get("results") or {}
        if not refs and not pieces:
            # Older queues listed the child IDs without projecting their results.
            for child_id in fan_out.get("children") or ():
                child = self.get(child_id)
                batch = child.get("batch") or {}
                names = batch.get("pieces") or []
                key = names[0].get("key") if len(names) == 1 else None
                if (child["id"] != child_id or batch.get("parent") != job["id"]
                        or not isinstance(key, str) or not _local_name(key)
                        or child["state"] not in TERMINAL or key in pieces):
                    raise APIError(502, json.dumps({
                        "code": "job_reply_invalid", "error": "queue returned an invalid fan-out piece",
                    }))
                if child["state"] == "succeeded":
                    if child.get("files_expired"):
                        raise APIError(410, json.dumps({
                            "code": "result_expired", "error": "stored job files expired after the retention window",
                        }))
                    pieces[key] = child
        for key, piece in pieces.items():
            for name, ref in (piece.get("output_refs") or {}).items():
                if not _local_name(key) or not _local_name(name):
                    raise ValueError("result names must be clean relative paths")
                refs[f"{key}/{name}"] = ref
        if not all(_local_name(name) for name in refs):
            raise ValueError("result names must be clean relative paths")
        root = Path(destination).absolute()
        files = {}
        for name, ref in refs.items():
            target = root / name
            for parent in target.parents:
                if parent == root:
                    break
                if parent.is_symlink():
                    raise ValueError("result parent must be a directory, not a symlink")
            files[name] = self._download_ref(ref, target)
        return files

    def _download_ref(self, ref: Mapping[str, Any], destination: str | Path) -> Path:
        sha, size = ref["sha256"], ref["size_bytes"]
        if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha) or not isinstance(size, int) or size < 0:
            raise ValueError("invalid artifact identity")
        destination = Path(destination)
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as stream:
                temporary = Path(stream.name)
                digest, received = hashlib.sha256(), 0
                end = None if self.transfer_timeout is None else self._clock.monotonic() + self.transfer_timeout

                def attempt(remaining):
                    nonlocal received
                    path = "/api/files/blobs/" + sha
                    headers = {"Range": f"bytes={received}-"} if received else None
                    try:
                        response = self._file_request("GET", path, headers=headers,
                                                      deadline=end, headers_timeout=remaining)
                    except TransferStalledError as error:
                        raise TimeoutError(str(error)) from error
                    with response:
                        if received and (response.status != 206 or
                                         response.headers.get("Content-Range") != f"bytes {received}-{size - 1}/{size}"):
                            raise ValueError("queue returned an invalid download resume range")
                        expected_length = str(size - received)
                        try:
                            for chunk in iter(lambda: response.read1(1024 * 1024), b""):
                                received += len(chunk)
                                if received > size:
                                    raise ValueError("artifact exceeds declared size")
                                stream.write(chunk)
                                digest.update(chunk)
                        except http.client.IncompleteRead:
                            if received != size:
                                raise IncompleteReplyError("download ended early") from None
                            # A peer can close immediately after the final
                            # bytes and before its HTTP framing terminator.
                            # The declared size and digest still verify them.
                        except TimeoutError:
                            raise TransferStalledError("file transfer stalled during download") from None
                        if received < size:
                            if getattr(response, "headers", {}).get("Content-Length") == expected_length:
                                raise IncompleteReplyError("download ended early")
                            raise ValueError("artifact identity mismatch")

                try:
                    self._request(attempt, policy="read", end=end,
                                  expired=lambda: TransferStalledError("file transfer owner timeout"))
                except TimeoutError as error:
                    raise TransferStalledError(str(error), "result_download_failed") from None
                if received != size or digest.hexdigest() != sha:
                    raise ValueError("artifact identity mismatch")
                stream.flush()
                os.fsync(stream.fileno())
            if ref.get("executable"):
                temporary.chmod(0o700)
            os.replace(temporary, destination)
            return destination
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def status(self, *, full: bool = False, jobs: str | None = None,
               project: str | None = None, since: str | None = None,
               limit: int | None = None, before: str | None = None,
               sections: str | None = None, snapshot: bool = False) -> dict[str, Any]:
        """Return the compact status view: counts, alert_groups, hyphas, jobs, paused.

        The default is a few KB: running/waiting jobs with full IDs and reasons,
        paused jobs grouped by project and reason with their ids, one row per
        hypha. snapshot=True returns the summary snapshot shape (full current
        job and machine objects) for callers that need it; any of full, jobs,
        limit, before or sections also returns a snapshot. Job reasons are
        last committed facts; sections="jobs" opts into fresh diagnostic planning.
        sections accepts a comma-separated selection of jobs,machines,storage,
        work,health,usage,diagnostics,idle, with current machine state only.
        full=True restores every existing field and all retained jobs. The queue streams one consistent document;
        this method materializes the returned dict in client memory.
        jobs="recent" adds a capacity-sized terminal
        page; jobs="all" pages history; jobs="active" keeps current/cleanup work.
        For completion, wait() or wait_many() blocks until a job ends.
        project/since (queued-at RFC3339) filter jobs only.
        """
        query = {key: value for key, value in {
            "detail": "full" if full else None, "jobs": jobs, "project": project,
            "since": since, "limit": limit, "before": before, "sections": sections,
            "view": "snapshot" if snapshot else None,
        }.items() if value is not None}
        reply = self._call("GET", "/api/status" + ("?" + urlencode(query) if query else ""))
        if not isinstance(reply, dict):
            raise APIError(502, json.dumps({
                "code": "status_reply_invalid",
                "error": "queue returned an invalid status reply: an object is required",
            }))
        return reply

    def list(self, *, project: str | None = None) -> list[dict[str, Any]]:
        """Return all jobs, including terminal history, using bounded pages."""
        result = []
        before = None
        seen_cursors = set()
        while True:
            snapshot = self.status(jobs="all", project=project, before=before)
            for field in ("jobs", "paused"):
                rows = snapshot.get(field)
                if rows is None:
                    continue
                if not isinstance(rows, list) or any(
                    not isinstance(row, dict) or not isinstance(row.get("id"), str) or not row["id"]
                    for row in rows
                ):
                    raise APIError(502, json.dumps({
                        "code": "status_reply_invalid",
                        "error": f"queue returned invalid {field} in a status page",
                    }))
                result.extend(rows)
            page = snapshot.get("jobs_page")
            if page is not None and not isinstance(page, dict):
                raise APIError(502, json.dumps({
                    "code": "status_reply_invalid",
                    "error": "queue returned invalid jobs_page in a status page",
                }))
            before = page.get("next_before") if page is not None else None
            if before is None or before == "":
                return result
            if not isinstance(before, str) or before in seen_cursors:
                raise APIError(502, json.dumps({
                    "code": "status_reply_invalid",
                    "error": "queue returned an invalid or repeated status page cursor",
                }))
            seen_cursors.add(before)

    def _read_job(self, job_id: str, *, timeout: float | None = None, wait: bool = False,
                  retry: bool = True, deadline: float | None = None) -> dict[str, Any]:
        # A 2xx body cut short in transport is retryable; a complete body that
        # is not a UTF-8 JSON Job is the typed job_reply_invalid.
        query = "?view=wait" if wait else ""
        body = self._call("GET", f"/api/jobs/{quote(job_id, safe='')}{query}", timeout=timeout, raw=True, retry=retry and not wait, deadline=deadline)
        try:
            reply = json.loads(body.decode("utf-8"))
        except ValueError:
            reply = None
        return _job_reply(reply)

    def get(self, job_id: str) -> dict[str, Any]:
        """Return a Job reply with identity and per-attempt memory_attempts.

        spec is a privacy projection. spec_projection.omitted lists stripped
        paths relative to spec, regardless of submitted presence. In particular,
        absent spec.files does not mean that no files were submitted.
        environment_lock, when present, identifies the frozen lock of a
        lock_file environment: {"backend": ..., "sha256": {basename: hex}}
        (for Pixi, pixi.lock and pixi.toml), although spec.environment is
        projected away.

        Each entry contains attempt/machine/session, the observed memory_peak
        (including events and swap_gb when read), and memory_envelope. Missing
        readings are unknown; numeric zero is a measured zero. Constrained
        observations remain available even when excluded from learning.
        Retains the first and latest 31 rows. Peakless prelaunch attempts
        create no row.

        inputs_staged_at, when present, is the current attempt's worker-clock
        input-staging completion time, before launch RAM/checkpoint checks.
        It is diagnostic only; omission means unknown or no staging operation.
        Also includes cancellation acknowledgement, retained fan-out scope and
        ledger (complete/high_water); use ledger() for the paginated entries.
        """
        return self._read_job(job_id)

    def ledger(self, job_id: str, *, after: int = 0,
               high_water: int | None = None, limit: int = 100) -> dict[str, Any]:
        """Read one retained ledger page; reuse high_water and next to finish a snapshot.

        complete describes historical coverage, has_more describes pagination.
        HTTP 410 means the ID is unknown or its ledger has expired. get() includes
        the ledger completeness/high_water summary, without the entries.
        """
        query = f"after={after}&limit={limit}"
        if high_water is not None:
            query += f"&high_water={high_water}"
        return self._call("GET", f"/api/jobs/{quote(job_id, safe='')}/ledger?{query}")

    def pause(self, job_id: str, *, reason: str, project: str | None = None,
              yield_: bool = False, confirm_restart: bool = False,
              until: str | None = None) -> dict[str, Any]:
        """Hold queued work, or checkpoint-stop an owned attempt before holding it.

        A yield reply in ``stopping`` is accepted intent; only ``paused`` proves
        release. Project attribution is checked against the job, not a separate
        authentication boundary. Non-resumable work requires confirm_restart.
        """
        if yield_ and not project:
            raise ValueError("yield requires project")
        if confirm_restart and not yield_:
            raise ValueError("confirm_restart requires yield_")
        body: dict[str, Any] = {"reason": reason, "yield": yield_,
                                "confirm_restart": confirm_restart}
        if project is not None:
            body["project"] = project
        if until is not None:
            body["until"] = until
        if yield_:
            body["if_attempt"] = self.get(job_id)["attempt"]
        return self._call("POST", f"/api/jobs/{quote(job_id, safe='')}/pause", body)

    def resume(self, job_id: str) -> dict[str, Any]:
        """Resume a pause or an eligible infrastructure-failed checkpoint."""
        current = self.get(job_id)
        return self._call("POST", f"/api/jobs/{quote(job_id, safe='')}/resume", {
            "if_revision": current.get("pause_revision", 0),
        })

    def cancel(self, job_id: str, *, project: str | None = None) -> dict[str, Any]:
        """Cancel by ID. Pass project to verify ownership before sending the request."""
        scope = ""
        if project is not None:
            if not project:
                raise ValueError("project must be nonempty")
            job = self.get(job_id)
            owner = job["spec"]["project"]
            if owner != project:
                raise ValueError(f"job {job['id']} belongs to project {owner!r}")
            job_id = job["id"]
            scope = "?" + urlencode({"project": project})
        reply = self._call("POST", f"/api/jobs/{quote(job_id, safe='')}/cancel{scope}", {}, replay_safe=True)
        return _cancellation_reply(reply)

    def withdraw_replica(self, job_id: str) -> dict[str, Any]:
        """Withdraw an exact queued replica only if the queue has never granted it."""
        return self._call("POST", f"/api/jobs/{quote(job_id, safe='')}/withdraw-replica", {}, replay_safe=True)

    def cancel_submission(self, project: str, submission_key: str) -> dict[str, Any]:
        """Cancel a project/key, reserving an unseen key against future execution."""
        reply = self._call("POST", "/api/jobs/cancel", {
            "project": project, "submission_key": submission_key,
        }, replay_safe=True)
        return _cancellation_reply(reply)

    def _wait_batch(self, job_ids, after, seconds, timeout, *, deadline=None):
        try:
            reply = self._call("POST", "/api/wait", {"ids": job_ids, "after": after,
                               "seconds": seconds}, timeout=timeout, retry=False, raw=True, deadline=deadline)
        except APIError as error:
            if error.status == 404 and not error.code or error.status == 405:
                raise APIError(error.status, json.dumps({
                    "code": "queue_upgrade_required",
                    "error": "queue too old for this client; upgrade the queue first",
                })) from None
            raise
        try:
            reply = json.loads(reply.decode("utf-8"))
        except (ValueError, AttributeError):
            raise APIError(502, '{"code":"job_reply_invalid","error":"invalid wait reply"}') from None
        rows = reply.get("jobs") if isinstance(reply, dict) else None
        if (not isinstance(rows, list) or len(rows) != len(job_ids)
                or any(not isinstance(row, dict) or not isinstance(row.get("id"), str)
                       or not (row["id"] == job_id or len(job_id) >= 8 and row["id"].startswith(job_id))
                       or type(row.get("revision")) is not int or row["revision"] <= 0
                       for job_id, row in zip(job_ids, rows))):
            raise APIError(502, '{"code":"job_reply_invalid","error":"invalid wait reply"}')
        try:
            queue_time = _queue_timestamp(reply["queue_time"]) if "queue_time" in reply else self._clock.time()
        except (ValueError, TypeError, OverflowError):
            raise APIError(502, '{"code":"job_reply_invalid","error":"invalid wait reply queue time"}') from None
        return [_job_reply(row) for row in rows], queue_time

    def wait(self, job_id: str | list[str], *, timeout: float | None = None,
             verbose: bool = False, stop_on_intervention: bool = False):
        """Wait for one ID or batch a list of IDs. See wait_many for wait behavior."""
        ids = [job_id] if isinstance(job_id, str) else job_id
        jobs = self.wait_many(ids, timeout=timeout, verbose=verbose,
                              stop_on_intervention=stop_on_intervention)
        return jobs[0] if isinstance(job_id, str) else jobs

    def wait_many(self, job_ids, *, timeout: float | None = None, verbose: bool = False,
                  stop_on_intervention: bool = False) -> list[dict[str, Any]]:
        """Wait for terminal Jobs in input order, including failures and cancellations.

        Pass seconds as timeout or None to wait without a caller deadline.
        Empty input returns []. An interrupted wait or timeout leaves jobs alive.
        Submitter repair holds print a notice. stop_on_intervention=True raises
        WaitIntervention with those rows and the original IDs for reattaching.
        Use verbose=True for state and retry notices.
        """
        if isinstance(job_ids, (str, bytes)):
            raise ValueError("pass an iterable of job IDs, such as [job_id], or call wait(job_id)")
        ids = list(job_ids)
        original_ids = ids
        if any(not isinstance(job_id, str) or not job_id for job_id in ids):
            raise ValueError("job IDs must be nonempty strings")
        pending = dict.fromkeys(ids)
        jobs, results, notices = {}, {}, {}
        job_ends = {}
        owner_end = math.inf if timeout is None else self._clock.monotonic() + timeout
        end = None if owner_end == math.inf else owner_end
        recovery = _QueueRecovery(self._clock, self._jitter)

        def timed_out():
            job_id = next(iter(pending))
            job = jobs.get(job_id)
            if job is None:
                return TimeoutError(f"timed out waiting for job {job_id}; status unavailable; job was not cancelled")
            fallback = "waiting for a hypha to take this job" if job["state"] == "queued" else "still in progress"
            reason = _wait_notice(job) or job.get("reason") or fallback
            return TimeoutError(f"timed out waiting for job {job['id']}; job is still {job['state']}: {reason}")

        def refresh_deadline():
            nonlocal end
            earliest = min(owner_end, min((at for _, _, at in job_ends.values()), default=math.inf))
            end = None if earliest == math.inf else earliest

        def observe_deadline(job_id, row, queue_time, received_at):
            deadline = (row.get("spec") or {}).get("deadline")
            if not deadline or row["state"] in TERMINAL:
                job_ends.pop(job_id, None)
                return
            sample = queue_time, deadline
            previous = job_ends.get(job_id)
            # A replay of the same clock sample does not replenish its budget.
            if previous is None or previous[:2] != sample:
                job_ends[job_id] = (*sample, received_at + (_queue_timestamp(deadline) - queue_time))

        def remaining_budget():
            remaining = math.inf if end is None else end - self._clock.monotonic()
            if remaining <= 0:
                raise timed_out()
            return remaining

        unvisited = deque()
        while pending:
            if not unvisited:
                unvisited.extend(pending)
            batch = []
            while unvisited and len(batch) < _WAIT_BATCH_SIZE:
                key = unvisited.popleft()
                if key in pending:
                    batch.append(key)
            if not batch:
                continue
            remaining = remaining_budget()
            batches = 1 + (len(pending) - 1) // _WAIT_BATCH_SIZE
            seconds = math.ceil(min(max(1, 20 // batches), remaining))
            started = self._clock.monotonic()
            failure = None
            try:
                after = {key: jobs[key]["revision"] for key in batch if key in jobs}
                # Allow a transport recovery period for transit beyond the hold.
                transport_timeout = max(self.timeout or 0, seconds + RECOVERY_PERIOD)
                observations, queue_time = self._wait_batch(batch, after, seconds, transport_timeout, deadline=end)
                received_at = self._clock.monotonic()
                interventions = {}
                for original, row in zip(batch, observations):
                    if "spec" not in row and "spec" in jobs.get(original, {}):
                        row["spec"] = jobs[original]["spec"]
                    jobs[original] = row
                    observe_deadline(original, row, queue_time, received_at)
                    action = _wait_notice(row, actionable_only=True)
                    if stop_on_intervention and action:
                        interventions[row["id"]] = row
                        continue
                    notice = _wait_notice(row) if verbose else action
                    if notice and notice != notices.get(row["id"]):
                        print(f"{row['id']} {row['state']}. {notice}", file=sys.stderr)
                    if verbose or notice:
                        notices[row["id"]] = notice
                if interventions:
                    raise WaitIntervention(list(interventions.values()), list(original_ids))
                refresh_deadline()
                for original, row in zip(batch, observations):
                    observed = row
                    if row["state"] in TERMINAL:
                        try:
                            if row["id"] in results:
                                observed = results[row["id"]]
                            else:
                                budget = min(self.timeout or math.inf, remaining_budget())
                                observed = self._read_job(row["id"], timeout=budget if math.isfinite(budget) else None,
                                                          wait=True, deadline=end)
                                if observed["id"] != row["id"]:
                                    raise APIError(502, '{"code":"job_reply_invalid","error":"wait fetched a different job"}')
                        except REQUEST_ERRORS as error:
                            if not self._retryable(error, "wait"):
                                raise
                            failure = error
                            continue
                    job_id = observed["id"]
                    terminal = observed["state"] in TERMINAL
                    if terminal or original != job_id:
                        del pending[original]
                    if terminal:
                        results[job_id] = observed
                    else:
                        pending[job_id] = None
                        jobs[job_id] = {**row, **observed, "revision": row["revision"]}
                        if observed is not row:
                            observe_deadline(original, jobs[job_id], queue_time, received_at)
                    if original != job_id:
                        if original in job_ends:
                            job_ends[job_id] = job_ends.pop(original)
                        ids = [job_id if key == original else key for key in ids]
                    if observed is not row:
                        refresh_deadline()
            except REQUEST_ERRORS as error:
                if not self._retryable(error, "wait"):
                    raise
                failure = error
            if failure is not None:
                remaining_budget()
                recovery.pause(failure, end, started, waiting=True, verbose=verbose)
            elif recovery.last_error is not None:
                recovery = _QueueRecovery(self._clock, self._jitter)

        return [results[job_id] for job_id in ids]

    def logs(self, job_id: str, *, follow: bool = False,
             after: int = 0) -> Iterator[dict[str, Any]]:
        """Yield log chunks (seq, attempt, text); follow drains at completion.

        Retain seq and pass it as after to resume without repeating chunks.
        Network errors propagate; cancel a follow by closing its iterator.
        """
        if after < 0:
            raise ValueError("after must be nonnegative")
        path = f"/api/jobs/{quote(job_id, safe='')}/logs"
        notice = None
        pace = Pace(self.poll_interval or 0, self._jitter)
        while True:
            started = self._clock.monotonic()
            chunks = self._call("GET", f"{path}?after={after}") or []
            for chunk in chunks:
                after = chunk["seq"]
                yield chunk
            if len(chunks) >= 256:
                continue
            if not follow:
                return
            job = self._read_job(job_id, wait=True)
            notice = _report_wait(job, notice)
            if job["state"] in TERMINAL:
                follow = False
                continue
            pace.observe(self._clock.monotonic() - started, bool(chunks))
            self._pause(pace)
