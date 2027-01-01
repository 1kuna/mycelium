"""Local checkpoint generations and cooperative stop signals for plain commands."""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import signal
import stat
import sys
import tempfile
import time
from types import FrameType
from collections.abc import Iterator
from typing import Any


def _is_linux_cifs(directory: Path) -> bool:
    # CIFS directory fsync is a no-op in Linux; unknown mounts retain fsync.
    if sys.platform != "linux":
        return False
    try:
        target = directory.resolve()
        mounts = Path("/proc/self/mountinfo").read_text(encoding="utf-8")
        best = (0, "")
        for line in mounts.splitlines():
            fields = line.split()
            separator = fields.index("-")
            mount = fields[4]
            for escaped, literal in ((r"\040", " "), (r"\011", "\t"), (r"\012", "\n"), (r"\134", "\\")):
                mount = mount.replace(escaped, literal)
            path = Path(mount)
            if target == path or path in target.parents:
                if len(mount) > best[0]:
                    best = (len(mount), fields[separator + 1])
                elif len(mount) == best[0] and fields[separator + 1] != best[1]:
                    best = (best[0], "unknown")
        return best[1] == "cifs"
    except (OSError, ValueError, IndexError):
        return False


class CheckpointError(RuntimeError):
    """A typed cooperative checkpoint refusal; unique local bytes are retained."""
    def __init__(self, code: str, message: str):
        self.code = code
        super().__init__(message)


_PROTOCOL = "checkpoint-local-first-v1"
_FILES_PROTOCOL = "checkpoint-local-files-v1"
_TORCH_FILE = "myce-torch.pt"
_DEFAULT_INTERRUPTION_SECONDS = 2 * 60 * 60
# Price durable transfer at a reference rate, independent of a worker's local
# disk. This is an estimate for scheduling, not an upload limit.
_CHECKPOINT_REFERENCE_BYTES_PER_SECOND = 64 * 2**20


def _atomic_local(path: Path, data: bytes) -> None:
    stream = tempfile.NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False)
    temporary = Path(stream.name)
    try:
        with stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class Checkpoint:
    """Use MYCE_CHECKPOINT_DIR, which already contains prior attempt saves.

    With local_files, use due() at a safe work boundary. Save and load JSON,
    portable PyTorch state dictionaries, or a generation of arbitrary files.
    I/O errors propagate and corrupted complete saves fail loudly.
    """

    def __init__(self, directory: str | Path | None = None):
        if directory is None:
            directory = os.environ["MYCE_CHECKPOINT_DIR"]
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self._last_generation: int | None = None
        self._opened_at = time.monotonic()
        self._next_save: float | None = None
        self.protocol = os.environ.get("MYCE_CHECKPOINT_PROTOCOL", "")
        if self.protocol not in {"", _PROTOCOL, _FILES_PROTOCOL}:
            raise CheckpointError("checkpoint_protocol_unsupported", "unknown checkpoint protocol")

    def _save_interval(self, save_seconds: float, size_bytes: int) -> float:
        between_interruptions = float(os.environ.get("MYCE_CHECKPOINT_INTERRUPTION_SECONDS", _DEFAULT_INTERRUPTION_SECONDS))
        if not math.isfinite(between_interruptions) or between_interruptions <= 0:
            raise ValueError("MYCE_CHECKPOINT_INTERRUPTION_SECONDS must be positive and finite")
        # Charge the larger cost in Young's rule. Transfer can run in the
        # background, so don't add it to the measured blocking save time.
        cost = max(save_seconds, size_bytes / _CHECKPOINT_REFERENCE_BYTES_PER_SECOND)
        return max(cost, math.sqrt(2 * cost * between_interruptions))

    def due(self) -> bool:
        """True at the next safe boundary after the scheduled work interval."""
        if self.protocol != _FILES_PROTOCOL:
            raise CheckpointError("checkpoint_protocol_unsupported", "due requires the local_files policy")
        if self._next_save is None:
            saved = self._file_generation()
            metadata = json.loads(saved[1])["myce_checkpoint"] if saved else {}
            seconds = metadata.get("save_seconds", 0)
            if type(seconds) not in {int, float} or not math.isfinite(seconds) or seconds < 0:
                raise CheckpointError("checkpoint_generation_invalid", "invalid measured save duration")
            # The restored manifest already has sizes, even on older saves.
            size_bytes = sum(ref["size_bytes"] for ref in metadata.get("files", {}).values())
            self._next_save = self._opened_at + self._save_interval(seconds, size_bytes)
        return time.monotonic() >= self._next_save

    def _notify(self, name: str, generation: int) -> None:
        target = os.environ.get("MYCE_CHECKPOINT_NOTIFY")
        assigned = os.environ.get("MYCE_CHECKPOINT_DIR")
        # An explicitly different checkpoint directory must not notify the
        # assigned attempt about unrelated bytes. Do not resolve/stat the NAS.
        if target and assigned and os.path.abspath(self.directory) == os.path.abspath(assigned):
            _atomic_local(Path(target), json.dumps({"name": name, "generation": generation}).encode("utf-8"))

    def save(self, value: Any, name: str = "checkpoint.json", *,
             format: str = "json", expected_bytes: int | None = None) -> Path:
        """Save JSON or a portable PyTorch state dictionary with local_files."""
        if format == "torch":
            if name != "checkpoint.json" or expected_bytes is None:
                raise ValueError("torch saves take expected_bytes and use a fixed filename")
            import torch

            with self.save_files(expected_bytes=expected_bytes) as directory:
                torch.save(value, directory / _TORCH_FILE)
            return directory / _TORCH_FILE
        if format != "json" or expected_bytes is not None:
            raise ValueError("use expected_bytes with format='torch'; JSON is sized automatically")
        if Path(name).name != name or name in {"", ".", ".."} or not name.endswith(".json"):
            raise ValueError("checkpoint name must be a plain .json filename")
        if self.protocol == _FILES_PROTOCOL:
            if name != "checkpoint.json":
                raise ValueError("use save_files for named checkpoints")
            data = json.dumps(value, allow_nan=False).encode("utf-8")
            with self.save_files(expected_bytes=len(data)) as directory:
                _atomic_local(directory / name, data)
            return directory / name
        if self.protocol:
            return self._save_local(value, name)
        # Discover restored saves once. A single writer owns this attempt;
        # subsequent saves never enumerate or read the NAS for generation/status.
        if self._last_generation is None:
            self._last_generation = max((g for g, _, _ in self._saves()), default=0)
        generation = self._last_generation + 1
        if generation >= 2**63:
            raise OverflowError("checkpoint generation exhausted")
        data = json.dumps({"myce_checkpoint": {"generation": generation}, "value": value}, allow_nan=False).encode("utf-8")
        path = self.directory / name
        # Failed temporary writes remain ignored and recoverable for inspection.
        with tempfile.NamedTemporaryFile(dir=self.directory, suffix=".tmp", delete=False) as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            temporary = Path(stream.name)
        temporary.replace(path)
        # Retain the published generation even if the following directory sync
        # or local notification fails; a retry must not reuse an existing number.
        self._last_generation = generation
        if not _is_linux_cifs(self.directory):
            fd = os.open(self.directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        self._notify(name, generation)
        return path

    def _generation(self):
        marker = self.directory / "generation.json"
        if not marker.exists():
            return None
        data = marker.read_bytes()
        saved = json.loads(data)
        meta = saved.get("myce_checkpoint", {})
        generation = meta.get("generation")
        files = meta.get("files", {})
        if saved.get("protocol") != _PROTOCOL or type(generation) is not int or not 0 < generation < 2**63 or list(files) != [f"generation-{generation}.json"]:
            raise CheckpointError("checkpoint_generation_invalid", "invalid generation manifest")
        name, ref = next(iter(files.items()))
        payload = self.directory / name
        if payload.is_symlink() or marker.is_symlink():
            raise CheckpointError("checkpoint_generation_invalid", "checkpoint symlink refused")
        content = payload.read_bytes()
        if len(content) != ref["size_bytes"] or hashlib.sha256(content).hexdigest() != ref["sha256"]:
            raise CheckpointError("checkpoint_generation_invalid", "checkpoint content mismatch")
        value = json.loads(content)
        if value.get("myce_checkpoint", {}).get("generation") != generation or "value" not in value:
            raise CheckpointError("checkpoint_generation_invalid", "payload generation mismatch")
        return generation, name, value["value"], data

    def _wait_accepted(self, generation: int, marker: bytes) -> None:
        expected = {"sha256": hashlib.sha256(marker).hexdigest(), "size_bytes": len(marker)}
        while True:
            try:
                ack = json.loads((self.directory / ".myce-accepted.json").read_bytes())
                if ack.get("protocol") == self.protocol and ack.get("generation") == generation and ack.get("marker") == expected:
                    return
            except FileNotFoundError:
                pass
            # Payload-side polling only: a short cooperative wait avoids a busy
            # spin. Worker cancellation/stop grace remains independent.
            time.sleep(0.05)

    @contextmanager
    def _writer(self) -> Iterator[None]:
        import fcntl  # Worker platforms: Linux and macOS; leave other clients importable.
        with (self.directory / ".myce-writer.lock").open("a+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as error:
                raise CheckpointError("checkpoint_protocol_unsupported", "concurrent checkpoint writers are unsupported") from error
            yield

    def _save_local(self, value: Any, name: str) -> Path:
        with self._writer():
            return self._save_local_locked(value, name)

    def _file_generation(self) -> tuple[int, bytes] | None:
        path = self.directory / "generation.json"
        try:
            if path.is_symlink():
                raise CheckpointError("checkpoint_generation_invalid", "checkpoint marker symlink refused")
            with path.open("rb") as stream:
                marker = stream.read((1 << 20) + 1)
        except FileNotFoundError:
            return None
        if len(marker) > 1 << 20:
            raise CheckpointError("checkpoint_generation_invalid", "checkpoint manifest exceeds 1 MiB")
        saved = json.loads(marker)
        generation = saved.get("myce_checkpoint", {}).get("generation")
        if saved.get("protocol") != _FILES_PROTOCOL or type(generation) is not int or not 0 < generation < 2**63:
            raise CheckpointError("checkpoint_generation_invalid", "invalid file checkpoint generation")
        return generation, marker

    def _retire_superseded(self, newest: int) -> None:
        # The worker records the marker it is sending; without that record
        # (it is picking one, or predates the record) every save stays.
        try:
            sending = json.loads((self.directory / ".myce-sending.json").read_bytes())["myce_checkpoint"]["generation"]
        except FileNotFoundError:
            return
        keep = {newest, sending}
        try:
            ack = json.loads((self.directory / ".myce-accepted.json").read_bytes())
            if ack.get("protocol") == self.protocol:
                keep.add(ack.get("generation"))
        except FileNotFoundError:
            pass
        for entry in self.directory.iterdir():
            number = entry.name.removeprefix("generation-")
            if number == entry.name or not (number.isascii() and number.isdigit()) or entry.name != f"generation-{int(number)}":
                continue
            if int(number) < newest and int(number) not in keep and entry.is_dir() and not entry.is_symlink():
                try:
                    shutil.rmtree(entry)
                except FileNotFoundError:
                    pass  # The worker retired it after an acceptance.

    def _file_capacity(self, needed: int) -> None:
        fs = os.statvfs(self.directory)
        total = fs.f_blocks * fs.f_frsize
        free = fs.f_bavail * fs.f_frsize
        # Match the worker cache floor, including small volumes.
        reserve = 50 * 10**9
        floor = max(reserve if sys.platform == "darwin" else min(reserve, total // 4), total // 100, 256 << 20)
        needed += 4 * fs.f_frsize
        if free < floor + needed:
            raise CheckpointError("checkpoint_local_capacity", f"checkpoint needs {needed} bytes above the worker disk floor; {max(0, free-floor)} available")

    def load_files(self) -> Path | None:
        """Return the current file generation directory, or None on a fresh job."""
        if self.protocol != _FILES_PROTOCOL:
            raise CheckpointError("checkpoint_protocol_unsupported", "load_files requires the local_files policy")
        saved = self._file_generation()
        return self.directory / f"generation-{saved[0]}" if saved else None

    @contextmanager
    def save_files(self, *, expected_bytes: int) -> Iterator[Path]:
        """Write files in the yielded directory, then publish a local completion marker.

        A save never waits for the queue to accept the one before it: each
        generation has its own folder and the worker publishes the newest, so
        a final save after a stop is published once the process has exited,
        whoever publishes it. Before each save, saves nothing needs go: only
        the newest, the newest the queue accepted and the one the worker is
        sending stay.
        """
        if self.protocol != _FILES_PROTOCOL:
            raise CheckpointError("checkpoint_protocol_unsupported", "save_files requires the local_files policy")
        if type(expected_bytes) is not int or expected_bytes < 0:
            raise ValueError("expected_bytes must be a nonnegative integer")
        with self._writer():
            prior = self._file_generation()
            if prior:
                self._retire_superseded(prior[0])
            started = time.monotonic()
            generation = (prior[0] if prior else 0) + 1
            if generation >= 2**63:
                raise OverflowError("checkpoint generation exhausted")
            self._file_capacity(expected_bytes)
            directory = self.directory / f"generation-{generation}"
            try:
                directory.mkdir(mode=0o700)
            except FileExistsError as error:
                raise CheckpointError("checkpoint_generation_conflict", "unpublished generation exists; preserve it for recovery") from error
            yield directory
            self._publish_files(directory, generation, started)

    def _publish_files(self, directory: Path, generation: int, started: float) -> None:
        files = {}
        hashed = 0
        reported_at = started

        def fail(error: OSError) -> None:
            raise error

        for root, subdirs, names in os.walk(directory, topdown=False, onerror=fail):
            for subdir in subdirs:
                if (Path(root) / subdir).is_symlink():
                    raise CheckpointError("checkpoint_generation_invalid", "checkpoint directory symlink refused")
            for name in names:
                path = Path(root) / name
                ref_name = path.relative_to(self.directory).as_posix()
                if "\\" in ref_name or ":" in ref_name:
                    raise CheckpointError("checkpoint_generation_invalid", "invalid checkpoint path")
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, "rb") as stream:
                    before = os.fstat(stream.fileno())
                    if not stat.S_ISREG(before.st_mode):
                        raise CheckpointError("checkpoint_generation_invalid", "checkpoint payload must be a regular file")
                    digest = hashlib.sha256()
                    size = 0
                    for chunk in iter(lambda: stream.read(1 << 20), b""):
                        digest.update(chunk)
                        size += len(chunk)
                        hashed += len(chunk)
                        now = time.monotonic()
                        if now - reported_at >= 1:
                            data = json.dumps({"generation": generation, "hashed": hashed}).encode("utf-8")
                            _atomic_local(self.directory / ".myce-checkpoint-progress.json", data)
                            reported_at = now
                    os.fsync(stream.fileno())
                    after = os.fstat(stream.fileno())
                    if size != before.st_size or size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
                        raise CheckpointError("checkpoint_generation_invalid", "checkpoint file changed during save")
                files[ref_name] = {"sha256": digest.hexdigest(), "size_bytes": size}
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        if not files:
            raise CheckpointError("checkpoint_generation_invalid", "file generation is empty")
        save_seconds = time.monotonic() - started
        interval = self._save_interval(save_seconds, hashed)
        marker = json.dumps({
            "protocol": _FILES_PROTOCOL,
            "myce_checkpoint": {"generation": generation, "files": files, "save_seconds": save_seconds},
        }, sort_keys=True).encode("utf-8")
        if len(marker) > 1 << 20:
            raise CheckpointError("checkpoint_generation_invalid", "checkpoint manifest exceeds 1 MiB")
        self._file_capacity(len(marker))
        _atomic_local(self.directory / "generation.json", marker)
        self._next_save = time.monotonic() + interval

    def _save_local_locked(self, value: Any, name: str) -> Path:
        if name != "checkpoint.json":
            raise CheckpointError("checkpoint_protocol_unsupported", "local_first v1 supports the default self-contained JSON save only")
        prior = self._generation()
        if prior:
            self._wait_accepted(prior[0], prior[3])
        generation = (prior[0] if prior else 0) + 1
        if generation >= 2**63:
            raise OverflowError("checkpoint generation exhausted")
        data = json.dumps({"myce_checkpoint": {"generation": generation}, "value": value}, allow_nan=False).encode("utf-8")
        if len(data) > 1 << 20:
            raise CheckpointError("checkpoint_protocol_unsupported", "local_first v1 JSON saves are at most 1 MiB")
        stat = os.statvfs(self.directory)
        free = stat.f_bavail * stat.f_frsize
        # Existing disk headroom floor: 1% of the actual volume, at least
        # 256 MiB. Charge payload, immutable transfer copy and metadata blocks.
        floor = max(stat.f_blocks * stat.f_frsize // 100, 256 << 20)
        needed = 2 * len(data) + 4 * stat.f_frsize
        if free < floor + needed:
            raise CheckpointError("checkpoint_local_capacity", f"checkpoint needs {needed} bytes above measured reserve; {max(0, free-floor)} available")
        path = self.directory / f"generation-{generation}.json"
        if path.exists():
            raise CheckpointError("checkpoint_generation_conflict", "unpublished generation exists; preserve it for recovery")
        _atomic_local(path, data)
        marker = json.dumps({"protocol": _PROTOCOL, "myce_checkpoint": {"generation": generation, "files": {path.name: {"sha256": hashlib.sha256(data).hexdigest(), "size_bytes": len(data)}}}}, sort_keys=True).encode("utf-8")
        _atomic_local(self.directory / "generation.json", marker)
        self._wait_accepted(generation, marker)
        # Previous bytes are queue-accepted and no publisher can still need
        # them once this generation's exact ack exists. Preserve other files.
        if prior:
            (self.directory / prior[1]).unlink()
        return path

    def _saves(self):
        for path in self.directory.glob("*.json"):
            if path.is_file():
                value = json.loads(path.read_text(encoding="utf-8"))
                generation = 0
                metadata = value.get("myce_checkpoint") if isinstance(value, dict) else None
                if isinstance(metadata, dict) and "generation" in metadata:
                    generation = metadata["generation"]
                    if type(generation) is not int or not 1 <= generation < 2**63:
                        raise ValueError("invalid checkpoint generation")
                    value = value["value"]
                yield generation, path.name, value

    def load(self, default: Any = None, *, format: str = "json", map_location: Any = None) -> Any:
        """Highest generation wins; legacy/tied saves use greatest filename."""
        if format == "torch":
            directory = self.load_files()
            if directory is None:
                return default
            import torch

            if map_location is None:
                map_location = os.environ.get("MYCE_DEVICE", "cpu")
            return torch.load(directory / _TORCH_FILE, map_location=map_location, weights_only=True)
        if format != "json" or map_location is not None:
            raise ValueError("use map_location with format='torch'")
        if self.protocol == _FILES_PROTOCOL:
            directory = self.load_files()
            return json.loads((directory / "checkpoint.json").read_bytes()) if directory else default
        if self.protocol:
            saved = self._generation()
            return saved[2] if saved else default
        saves = list(self._saves())
        if not saves:
            return default
        latest = max(saves, key=lambda save: save[:2])
        self._last_generation = max(self._last_generation or 0, latest[0])
        return latest[2]


class StopSignal:
    """Context manager setting requested on SIGTERM/SIGINT, restoring handlers.

    Use on the main thread. Check requested between work units, save explicitly,
    then exit. Saving inside a signal handler is unsafe; this only sets a flag.
    """

    def __init__(self) -> None:
        self.requested = False
        self._previous: dict[int, Any] = {}

    def _handle(self, signum: int, frame: FrameType | None) -> None:
        self.requested = True

    def __enter__(self) -> StopSignal:
        if self._previous:
            raise RuntimeError("StopSignal context is already active")
        for signum in (signal.SIGTERM, signal.SIGINT):
            self._previous[signum] = signal.signal(signum, self._handle)
        return self

    def __exit__(self, *exc: Any) -> None:
        for signum, previous in self._previous.items():
            signal.signal(signum, previous)
        self._previous.clear()
