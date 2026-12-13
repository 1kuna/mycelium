"""Upgrade and verify every registered agent interpreter before gateway cutover."""

import argparse
import json
from pathlib import Path
import re
import subprocess


def check_clients(inventory: Path, upgrade: str | None = None):
    try:
        clients = json.loads(inventory.read_bytes())
    except (OSError, ValueError) as exc:
        raise ValueError("cannot read agent client inventory") from exc
    if not isinstance(clients, list) or not all(isinstance(p, str) and Path(p).is_absolute() for p in clients):
        raise ValueError("expected a JSON array of absolute agent interpreter paths")
    if upgrade is not None and not re.fullmatch("[0-9a-f]{40}", upgrade):
        raise ValueError("use the full gateway release commit")

    for index, python in enumerate(clients, 1):
        # Isolate the installed agent from the gateway's own PYTHONPATH.
        try:
            if upgrade:
                source = f"git+https://github.com/1kuna/mycelium.git@{upgrade}#subdirectory=clients/python"
                subprocess.run([python, "-I", "-m", "pip", "install", "--no-deps", "--force-reinstall", source],
                               check=True, timeout=300, capture_output=True)
            probe = subprocess.run([python, "-I", "-m", "mycelium.agent", "--check-model-status"],
                                   check=True, timeout=15, capture_output=True)
        except (OSError, subprocess.SubprocessError) as exc:
            raise ValueError(f"agent client {index} failed, upgrade and verify before gateway startup") from exc
        if probe.stdout.strip() != b"model-status-v1":
            raise ValueError(f"agent client {index} needs a model status upgrade")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("--upgrade", metavar="COMMIT")
    args = parser.parse_args()
    try:
        check_clients(args.inventory, args.upgrade)
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
