"""Select project files before tar reads them. Invoked with isolated Python 3."""
import fnmatch
import os
import shlex
import sys

repo, code, limit, show, *outputs = sys.argv[1:]
limit, show = int(limit), int(show)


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
    folders = {}
    remaining = remaining_bytes = 0
    extras.sort(reverse=True)
    for size, file in extras:
        if total <= limit:
            break
        omit.add(file)
        total -= size
        name = os.fsdecode(file[2:])
        if len(omit) <= show:
            path = shlex.quote(name)
            notice(f"Left out {path} ({size} bytes). To get it, rerun with --output {path}")
            continue
        # Bound the archive even if each file has its own directory.
        folder, slash, _ = name.partition("/")
        if slash and (folder in folders or len(folders) < show):
            count, size_sum = folders.get(folder, (0, 0))
            folders[folder] = count + 1, size_sum + size
        else:
            remaining += 1
            remaining_bytes += size
    for folder, (count, size_sum) in folders.items():
        path = shlex.quote(folder + "/")
        notice(f"Left out {count} more files in {path} ({size_sum} bytes). Rerun with --output {path}")
    if remaining:
        notice(f"Left out {remaining} other files ({remaining_bytes} bytes). Rerun without --output to return all.")
    with open(os.path.join(repo, "list"), "wb") as dst:
        for file in files:
            if file not in omit:
                dst.write(file + b"\0")
