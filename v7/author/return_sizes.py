"""Select project files before tar reads them. Invoked with isolated Python 3."""
import fnmatch
import os
import shlex
import sys

repo, code, limit, *outputs = sys.argv[1:]
limit = int(limit)


def paths(file):
    with open(os.path.join(repo, file), "rb") as src:
        return src.read().split(b"\0")[:-1]


def declared(name):
    parts = name.split("/")
    for pattern in outputs:
        if pattern.endswith("/"):
            if name.startswith(pattern):
                return True
            continue
        # Match components separately. A glob can select a whole directory.
        pattern = pattern.replace("[^", "[!").split("/")
        if len(pattern) <= len(parts) and all(
            fnmatch.fnmatchcase(part, pat) for part, pat in zip(parts, pattern)
        ):
            return True
    return False


def notice(text):
    # Git's ignored paths are relative, so this tag cannot be a path.
    print("/myce/" + text)
    print("myce: " + text, file=sys.stderr)


files = paths("list")
before = set(paths("before"))
extras = []
for file in files:
    name = file[2:]  # find starts at ./...
    if outputs and (name in before or declared(os.fsdecode(name))):
        continue
    extras.append((os.lstat(file).st_size, file))

total = sum(size for size, _ in extras)
if total > limit and not outputs:
    notice(f"Returning {total} bytes of project files (over {limit >> 20} MiB). Name outputs with --output PATH to limit extra files.")
elif total > limit:
    if code != "0":
        job, attempt = os.getenv("MYCE_JOB_ID"), os.getenv("MYCE_ATTEMPT")
        where = f"attempts/{job}-{attempt}/work/" if job and attempt else "the failed attempt's work directory"
        notice(f"On the worker, check {where} if retained. Disk pressure or private storage can remove it early.")
    omit = set()
    for size, file in sorted(extras, reverse=True):
        if total <= limit:
            break
        omit.add(file)
        total -= size
        path = shlex.quote(os.fsdecode(file[2:]))
        notice(f"Left out {path} ({size} bytes). To get it, rerun with --output {path}")
    with open(os.path.join(repo, "list"), "wb") as dst:
        for file in files:
            if file not in omit:
                dst.write(file + b"\0")
