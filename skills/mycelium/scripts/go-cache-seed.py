#!/usr/bin/env python3
"""Pack a trusted Go build cache seed, or start a job from a private copy of one.

  go-cache-seed.py pack OUT.tar.gz -- COMMAND ...   # on a trusted build
  go-cache-seed.py exec --tree SHA256 --bytes N [--seed DIR] -- COMMAND ...

The seed reaches jobs as a digest-pinned shared input. `exec` clones it into
the attempt's MYCE_SCRATCH_DIR and checks the copy against the tree digest
`pack` printed, so the job's writes never reach the seed or another job, a
changed seed never reaches the build, and the copy goes with the attempt.
Copy this file into the project. Usage: the Mycelium skill's references/go-cache.md.
"""
import argparse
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


def with_flags(*extra):
    """Append to effective Go flags, including defaults from go env -w."""
    flags = subprocess.check_output(["go", "env", "GOFLAGS"], text=True).strip()
    return " ".join((flags, *extra)).strip()


def cache_files(cache):
    files = []
    if cache.is_symlink():
        raise ValueError("symlinked cache root")
    for top, dirs, names in os.walk(cache):
        for name in dirs + names:
            path = Path(top) / name
            mode = path.lstat().st_mode
            if stat.S_ISLNK(mode) or not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError(f"seed holds a non-regular entry: {path}")
            if stat.S_ISREG(mode) and path != cache / "trim.txt":
                files.append(path)
    return sorted(files, key=lambda p: p.relative_to(cache).as_posix())


def tree_digest(meta, cache):
    """Digest metadata, names, sizes and contents in portable path order."""
    h = hashlib.sha256(b"myce-go-seed-v1\0" + hashlib.sha256(meta).digest())
    files = cache_files(cache)
    for path in files:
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
                   GOFLAGS=with_flags("-trimpath", "-count=1"))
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
        with tempfile.TemporaryDirectory(dir=out.parent) as staging:
            part = Path(staging) / "seed.tar.gz"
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
    print(f"  gocache: {{local: {json.dumps(shown)}, sha256: {digest.hexdigest()},")
    print(f"            size_bytes: {out.stat().st_size}, archive: tar.gz, unpacked_bytes: {unpacked}}}")
    print(f"advanced: {{disk: {{min_scratch_bytes: {unpacked}}}}}")
    print(f"# run: python3 scripts/go-cache-seed.py exec --tree {tree} --bytes {unpacked} -- COMMAND ...")
    return 0


def run(tree, size, seed, command):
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
    if cache.exists() or cache.is_symlink():
        print(f"go-cache-seed: {cache} already exists", file=sys.stderr)
        return 2
    if (seed / CACHE).is_symlink() or (seed / META).is_symlink():
        print("go-cache-seed: seed contains a symlinked root or metadata", file=sys.stderr)
        return 3
    raw_meta = (seed / META).read_bytes()
    want = json.loads(raw_meta)
    have = go_env()
    started = time.monotonic()
    if want == have:
        try:
            files = cache_files(seed / CACHE)
            if len(raw_meta) + sum(p.stat().st_size for p in files) != size or (seed / CACHE / "trim.txt").exists():
                raise ValueError("unexpected unpacked size or trim marker")
        except ValueError as error:
            print(f"go-cache-seed: seed does not match --tree {tree} ({error})", file=sys.stderr)
            return 3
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
                      GOFLAGS=with_flags("-trimpath"))
    os.execvp(command[0], command)


def main(argv):
    if "--" not in argv or argv.index("--") == len(argv) - 1:
        raise SystemExit(__doc__)
    split = argv.index("--")
    head, command = argv[:split], argv[split + 1:]
    if head[:1] == ["pack"] and len(head) == 2:
        return pack(head[1], command)
    if head[:1] == ["exec"]:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--tree", required=True)
        parser.add_argument("--bytes", type=int, required=True)
        parser.add_argument("--seed")
        args = parser.parse_args(head[1:])
        return run(args.tree, args.bytes, args.seed, command)
    raise SystemExit(__doc__)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
