"""Worker-side launcher that sizes a llama.cpp server's shared KV pool.

All concurrent turns share one unified KV pool. The pool always holds one
full request window, and the remaining memory holds realistic agent turns
alongside it. The relay admits turns against the published pool, so the
pool never overflows mid-generation.

    python3 engine_pool.py --window TOKENS -- SERVER [server arguments]

ENGINE_MEMORY_GB is the device memory the queue granted the engine. Omit
--ctx-size and the unified-KV flags: this launcher sets them. Give a starting
--parallel to this launcher, not the server, or leave it out to fill the grant.

ENGINE_SETTINGS holds what tuning measured to be faster, as steps away from
the command's own settings for each machine and device.
"""
import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess

GIB = 1 << 30
MIB = 1 << 20
# A typical agent turn: prompt plus output. It sets how many turns decode
# together beside one full window. Admission uses each turn's real size.
ACTIVE_TOKENS = 32768
MAX_PARALLEL = 16
# Driver, workspace and draft buffers stay outside the pool.
DEVICE_HEADROOM = 1024 * MIB
SIZED = {"-np", "--parallel", "-c", "--ctx-size", "-kvu", "--kv-unified", "--kv-unified-per-slot", "--fit"}
# Arguments that change the memory projection. Others are server-only.
PROJECTED = {"-m", "--model", "-ngl", "--n-gpu-layers", "--gpu-layers", "-ctk", "--cache-type-k",
             "-ctv", "--cache-type-v", "-fa", "--flash-attn", "-b", "--batch-size", "-ub",
             "--ubatch-size", "--load-mode"}
DRAFT = {"-md", "--model-draft"}
POOL_FILE = "engine.json"
SETTINGS_FILE = "settings.json"
# What tuning may change, most promising first. None of these alters the
# weights, their precision or the window.
KNOBS = ("parallel", "ubatch", "batch", "draft")
FLAGS = {"ubatch": ("--ubatch-size", "-ub", 512), "batch": ("--batch-size", "-b", 2048),
         "draft": ("--spec-draft-n-max", "--spec-draft-n-max", 3)}  # llama.cpp's own defaults


def option(args, names):
    for index, arg in enumerate(args[:-1]):
        if arg in names:
            return args[index + 1]
    return None


def device_key():
    return os.environ.get("MYCE_MACHINE", "") + "/" + os.environ.get("MYCE_DEVICES", "")


def tuned_steps():
    return json.loads(os.environ.get("ENGINE_SETTINGS", "{}")).get(device_key(), {})


def scaled(value, step):
    """Each step doubles or halves, so a few trials cover a wide range."""
    return max(1, value << step if step >= 0 else value >> -step)


def tune(args, steps):
    """Apply measured steps to the server's flags. Return the values in effect."""
    args = list(args)
    values = {}
    for name, (long, short, default) in FLAGS.items():
        if name == "draft" and not option(args, DRAFT):
            continue
        base = int(option(args, {long, short}) or default)
        step = steps.get(name, 0)
        values[name] = max(1, base + step) if name == "draft" else scaled(base, step)
    values["batch"] = max(values["batch"], values["ubatch"])
    if steps:
        for name, value in values.items():
            long, short, _ = FLAGS[name]
            at = next((i for i, arg in enumerate(args[:-1]) if arg in (long, short)), None)
            if at is None:
                args += [long, str(value)]
            else:
                args[at + 1] = str(value)
    return args, values


def record_settings(values, window, pool, parallel):
    Path(SETTINGS_FILE).write_text(json.dumps({"settings": values, "window": window, "pool": pool,
                                               "parallel": parallel}))


def projected_args(args):
    kept = []
    for index, arg in enumerate(args[:-1]):
        if arg in PROJECTED:
            kept += [arg, args[index + 1]]
    return kept


def project(fit, args, parallel, pool):
    """Device bytes the loader would allocate, from llama.cpp's own estimate."""
    # The projection tool refuses --kv-unified. Split or unified, the pool
    # has the same cells and one recurrent state per sequence.
    command = [str(fit), "--fit-print", "on", *args, "--parallel", str(parallel), "--ctx-size", str(pool)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError("memory projection failed: " + result.stderr[-2000:])
    rows = [line.split() for line in result.stdout.splitlines() if line.strip()]
    if len(rows) != 2 or rows[1][0] != "Host" or any(len(row) != 4 for row in rows):
        raise ValueError("expected a single-device memory projection")
    return sum(map(int, rows[0][1:])) * MIB


def free_device(server):
    """The one visible device's free memory, as the server's backend reports it."""
    result = subprocess.run([server, "--list-devices"], capture_output=True, text=True, timeout=120)
    found = [row for row in re.findall(r"^\s*\S+: .*\((\d+) MiB, (\d+) MiB free\)\s*$", result.stdout, re.M)
             if int(row[0])]  # CPU-side entries such as BLAS report no memory
    if result.returncode or len(found) != 1:
        raise RuntimeError("expected one visible device: " + (result.stdout + result.stderr)[-2000:])
    return int(found[0][1]) * MIB


def parallel_for(pool, window):
    return max(1, min(MAX_PARALLEL, 1 + (pool - window) // ACTIVE_TOKENS))


def size(measure, budget, window, parallel=None):
    """Fill the budget with pool, never below one full window.

    A given parallel is kept, and the pool stops at a full window for each.

    Device use is linear in pool tokens and sequences, so three projections
    fix the slopes and a fourth checks the chosen point.
    """
    base = measure(1, window)
    if base > budget:
        raise RuntimeError(f"one {window}-token window needs {math.ceil(base / MIB)} MiB, granted {budget // MIB}")
    per_token = max(1e-9, (measure(1, 2 * window) - base) / window)
    per_sequence = max(0.0, measure(2, window) - base)

    def pool_for(parallel):
        tokens = window + int((budget - base - per_sequence * (parallel - 1)) / per_token)
        return max(window, tokens // 256 * 256)

    if parallel:
        pool = min(parallel * window, pool_for(parallel))
        while measure(parallel, pool) > budget:
            if pool == window:
                raise RuntimeError(f"{parallel} parallel turns do not fit beside one {window}-token window")
            pool = max(window, pool - ACTIVE_TOKENS // 4)
        return parallel, pool
    parallel = next(n for n in range(MAX_PARALLEL, 0, -1) if parallel_for(pool_for(n), window) >= n)
    pool = pool_for(parallel)
    while measure(parallel, pool) > budget:
        pool = max(window, pool - max(ACTIVE_TOKENS // 4, (pool - window) // 8 // 256 * 256))
        parallel = min(parallel, parallel_for(pool, window))
    return parallel, pool


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--window", type=int, required=True, help="tokens one request may use")
    parser.add_argument("--parallel", type=int, help="turns to decode together before any tuning")
    parser.add_argument("server", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    if args.server[:1] == ["--"]:
        args.server = args.server[1:]
    if args.window <= 0 or len(args.server) < 2 or (args.parallel is not None and args.parallel < 1):
        parser.error("supply a positive window, any positive parallelism and the server command")
    server, flags = args.server[0], args.server[1:]
    if any(flag in SIZED for flag in flags):
        parser.error("the launcher sizes parallelism, context and the KV pool")
    steps = tuned_steps()
    flags, values = tune(flags, steps)
    fit = Path(server).with_name("llama-fit-params")
    projection = projected_args(flags)
    # The loader projection covers the target model. A draft model's
    # weights load on the same device beside it.
    draft = option(flags, DRAFT)
    extra = Path(draft).stat().st_size if draft else 0
    # The grant bounds what the queue reserved; the device may hold less.
    budget = min(int(float(os.environ["ENGINE_MEMORY_GB"]) * GIB), free_device(server)) - DEVICE_HEADROOM

    def measure(parallel, pool):
        return project(fit, projection, parallel, pool) + extra

    parallel, pool = size(measure, budget, args.window, args.parallel)
    if steps.get("parallel"):
        parallel, pool = size(measure, budget, args.window, scaled(parallel, steps["parallel"]))
    projected = measure(parallel, pool)
    Path(POOL_FILE).write_text(json.dumps({"window": args.window, "pool": pool, "parallel": parallel,
                                           "projected_bytes": projected, "budget_bytes": budget}))
    record_settings(dict(values, parallel=parallel), args.window, pool, parallel)
    print(f"engine pool {pool} tokens, {parallel} parallel, {args.window}-token window, "
          f"projected {projected // MIB} of {budget // MIB} MiB", flush=True)
    os.execv(server, [server, *flags, "--fit", "off", "--parallel", str(parallel), "--ctx-size", str(pool),
                      "--kv-unified", "--kv-unified-per-slot", str(args.window)])


if __name__ == "__main__":
    main()
