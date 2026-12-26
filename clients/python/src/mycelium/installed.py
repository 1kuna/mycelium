"""Read the installation's private authority, with pinned HTTPS transport."""
import json
from pathlib import Path
import re
import shlex
import stat
from urllib.parse import urlsplit

from .transfer import queue_opener


def _private(path):
    path = Path(path)
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
        raise ValueError("installed authority must be a private regular file (chmod 600)")
    return path.read_text(encoding="utf-8")


def installed_authority(config=None):
    paths = [Path(config)] if config is not None else [
        Path.home() / ".local/share/mycelium" / role / "config.json"
        for role in ("worker", "queue")]
    for index, path in enumerate(paths):
        try:
            saved = json.loads(path.read_text(encoding="utf-8"))
            break
        except FileNotFoundError:
            if index == len(paths) - 1:
                raise ValueError("cannot read installed config") from None
    address = saved.get("queue")
    pin = others = None
    if saved.get("joining_file"):
        invitation = json.loads(_private(saved["joining_file"]))
        pin = invitation.get("fingerprint", "")
        token = invitation.get("token")
        address = address or invitation.get("address")
        if invitation.get("version") != 1 or not re.fullmatch(r"[0-9a-f]{64}", pin) or not token:
            raise ValueError("invalid installed joining authority")
        parsed = urlsplit(address or "")
        if "," in (address or "") or parsed.scheme != "https" or parsed.path not in {"", "/"}:
            raise ValueError("installed joining authority requires an HTTPS queue origin")

        def others():
            """Where else the queue may run now. The worker here keeps the list."""
            try:
                listed = json.loads(_private(saved["joining_file"]))
            except (OSError, ValueError):
                listed = invitation
            seats = [listed.get("address"), *(listed.get("others") or [])]
            return [(seat.hostname, seat.port or 443) for seat in map(urlsplit, filter(None, seats))
                    if seat.scheme == "https" and seat.hostname]
    else:
        values = {}
        for line in _private(saved.get("environment_file") or saved.get("credentials", "")).splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            key, separator, value = line.partition("=")
            key = key.strip()
            words = shlex.split(value, comments=False)
            if not separator or key not in {"MYCE_QUEUE", "MYCE_TOKEN"} or len(words) != 1 or not words[0]:
                raise ValueError("invalid installed fleet environment")
            values[key] = words[0]
        token = values.get("MYCE_TOKEN")
        address = values.get("MYCE_QUEUE") if saved.get("environment_file") else address
        if not token or not address:
            raise ValueError("installed queue credentials are missing")
    return address, token, queue_opener(pin, others)
