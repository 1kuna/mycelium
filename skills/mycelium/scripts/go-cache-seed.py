#!/usr/bin/env python3
"""Pack a trusted Go build cache seed, or start a job from a private copy of one.

  go-cache-seed.py pack OUT.tar.gz -- COMMAND ...   # on a trusted build
  go-cache-seed.py exec --tree SHA256 [--seed DIR] -- COMMAND ...  # in an attempt

The seed reaches jobs as a digest-pinned shared input. `exec` clones it into
the attempt's MYCE_SCRATCH_DIR and checks the copy against the tree digest
`pack` printed, so the job's writes never reach the seed or another job, a
changed seed never reaches the build, and the copy goes with the attempt.
Copy this file into the project. Usage: the Mycelium skill's references/go-cache.md.
"""
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tarfile
import tempfile
import time

META = "myce-go-seed.json"
CACHE = "go-build"
SEED_ENV = "MYCE_INPUT_GOCACHE"


def go_env():
    names = ["GOVERSION", "GOOS", "GOARCH"]
    out = subprocess.check_output(["go", "env", *names], text=True).split("\n")
    return dict(zip(("go", "goos", "goarch"), out))


def with_flags(flags, *extra):
    """GOFLAGS plus each extra flag not already present."""
    words = flags.split()
    return " ".join(words + [f for f in extra if f not in words])


def tree_digest(meta, cache):
    """SHA-256 over the metadata bytes and every cache file's name, size and
    content. Anything but folders and regular files fails the check."""
    h = hashlib.sha256(b"myce-go-seed-v1\0" + hashlib.sha256(meta).digest())
    files = []
    for top, dirs, names in os.walk(cache):
        for name in dirs + names:
            path = Path(top) / name
            mode = path.lstat().st_mode
            if stat.S_ISLNK(mode) or not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError(f"seed holds a non-regular entry: {path}")
            if stat.S_ISREG(mode) and path != cache / "trim.txt":
                files.append(path)
    for path in sorted(files, key=lambda p: p.relative_to(cache).as_posix()):
        sha = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                sha.update(chunk)
        h.update(f"{path.relative_to(cache).as_posix()}\0{path.stat().st_size}\0{sha.hexdigest()}\n".encode())
    return h.hexdigest(), files


def pack(out, command):
    shown, out = out, Path(out).absolute()
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="go-cache-seed-") as tmp:
        cache = Path(tmp) / CACHE
        env = dict(os.environ, GOCACHE=str(cache), GOTMPDIR=tmp,
                   # -trimpath keys main-module and module-cache packages by
                   # module path and version instead of the directory, so
                   # entries match in any checkout. -count=1 keeps test
                   # results out of the seed: a job always runs its tests.
                   GOFLAGS=with_flags(os.environ.get("GOFLAGS", ""), "-trimpath", "-count=1"))
        status = subprocess.run(command, env=env).returncode
        if status:
            return status
        if not cache.is_dir():
            print("go-cache-seed: the command wrote no Go build cache", file=sys.stderr)
            return 1
        meta = go_env()
        raw_meta = (json.dumps(meta, sort_keys=True) + "\n").encode()
        tree, files = tree_digest(raw_meta, cache)
        unpacked = len(raw_meta)
        part = out.with_name(out.name + ".part")
        with open(part, "wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz, \
                tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
            info = tarfile.TarInfo(META)
            info.size, info.mode = len(raw_meta), 0o644
            tar.addfile(info, io.BytesIO(raw_meta))
            for path in sorted(files):
                info = tarfile.TarInfo(f"{CACHE}/{path.relative_to(cache).as_posix()}")
                info.size, info.mode = path.stat().st_size, 0o644
                unpacked += info.size
                with open(path, "rb") as f:
                    tar.addfile(info, f)
        os.replace(part, out)
    digest = hashlib.sha256()
    with open(out, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    print(f"# {meta['go']} {meta['goos']}/{meta['goarch']}, {len(files)} cache files")
    print("shared_inputs:")
    print(f"  gocache: {{local: {shown}, sha256: {digest.hexdigest()},")
    print(f"            size_bytes: {out.stat().st_size}, archive: tar.gz, unpacked_bytes: {unpacked}}}")
    print(f"# run: python3 scripts/go-cache-seed.py exec --tree {tree} -- COMMAND ...")
    return 0


def run(tree, seed, command):
    scratch = Path(os.environ.get("MYCE_SCRATCH_DIR", ""))
    if not scratch.is_absolute() or not scratch.is_dir():
        print("go-cache-seed: exec needs the attempt's absolute MYCE_SCRATCH_DIR", file=sys.stderr)
        return 2
    seed = Path(seed or os.environ.get(SEED_ENV, ""))
    if not seed.is_absolute() or not (seed / META).is_file() or not (seed / CACHE).is_dir():
        print(f"go-cache-seed: no seed at {str(seed) or '$' + SEED_ENV}; declare "
              "shared_inputs.gocache from `go-cache-seed.py pack`", file=sys.stderr)
        return 2
    cache = scratch / CACHE
    if cache.exists():
        print(f"go-cache-seed: {cache} already exists", file=sys.stderr)
        return 2
    raw_meta = (seed / META).read_bytes()
    want = json.loads(raw_meta)
    have = go_env()
    started = time.monotonic()
    if want == have:
        # Clone (APFS clonefile, Linux reflink) where the filesystem can;
        # cp copies otherwise. Never write through to the shared seed.
        clone = ["-c"] if sys.platform == "darwin" else ["--reflink=auto"]
        subprocess.run(["cp", "-R", *clone, str(seed / CACHE), str(cache)], check=True)
        # Verify the private copy, not the shared tree, against the digest
        # the job's own spec pins: other processes can't change it after.
        try:
            got, _ = tree_digest(raw_meta, cache)
        except ValueError as e:
            got = str(e)
        if got != tree:
            print(f"go-cache-seed: seed copy does not match --tree {tree} ({got})", file=sys.stderr)
            return 3
        subprocess.run(["chmod", "-R", "u+w", str(cache)], check=True)
        note = f"seeded from {want['go']} in {time.monotonic() - started:.2f}s"
    else:
        cache.mkdir()
        note = (f"seed is {want.get('go')} {want.get('goos')}/{want.get('goarch')}, this is "
                f"{have['go']} {have['goos']}/{have['goarch']}; empty cache")
    # Go trims entries by mtime when trim.txt is missing or a day old; the
    # copies carry the seed's unpack time. Mark the private copy as trimmed.
    (cache / "trim.txt").write_text(f"{int(time.time())}\n")
    print(f"go-cache-seed: {note}", file=sys.stderr)
    os.environ.update(GOCACHE=str(cache), GOTMPDIR=str(scratch),
                      GOFLAGS=with_flags(os.environ.get("GOFLAGS", ""), "-trimpath"))
    os.execvp(command[0], command)


def main(argv):
    if "--" not in argv or argv.index("--") == len(argv) - 1:
        raise SystemExit(__doc__)
    split = argv.index("--")
    head, command = argv[:split], argv[split + 1:]
    if head[:1] == ["pack"] and len(head) == 2:
        return pack(head[1], command)
    if head[:2] == ["exec", "--tree"] and len(head) == 3:
        return run(head[2], None, command)
    if head[:2] == ["exec", "--tree"] and len(head) == 5 and head[3] == "--seed":
        return run(head[2], head[4], command)
    raise SystemExit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
