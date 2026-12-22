"""Private serving records. Only the operator imports evidence and approves recipes.

A manifest enumerates concrete candidates (the expanded grid). An alternative
publisher encoding must pass alongside the pinned reference. All units
are integers. Durations use microseconds, memory and file sizes use bytes.

Passing evidence comes from the operator's runner against a witnessed
sidecar. Job outputs and first-generation single-launch observations are
archival only. Publication requires the complete operator grid.
"""
from collections.abc import Callable
import base64
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
from typing import Any

from .checkpoint import _atomic_local
from .gguf import Refusal, check_shards, pool_room
from .performance import warm_point


# Earlier grids could silently run on the CPU after device initialization failed.
GRID_SCHEMA = 5
PROJECTOR = "processor/vision.gguf"

# A relay heartbeat covers prompt counting and transport per phase.
TRANSPORT_SECONDS = 15

# The relay runs on the awarded worker. Freeze the serving extra from
# clients/python/uv.lock for Python 3.12 independently of the engine bundle.
RELAY_REQUIREMENTS = b"""aiohappyeyeballs==2.7.1
aiohttp==3.14.5
aiosignal==1.4.0
attrs==26.1.0
frozenlist==1.8.0
idna==3.22
multidict==7.2.1
propcache==0.5.4
typing-extensions==4.16.0
yarl==1.25.1
"""


def _unique(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError(f"duplicate field: {name}")
        result[name] = value
    return result


def _parse(data):
    return json.loads(data, object_pairs_hook=_unique)


def _canonical(value):
    # Reject floats (including NaN), implicit key conversions and tuple/list aliases.
    def check(item):
        if type(item) is dict:
            for name, child in item.items():
                if type(name) is not str:
                    raise ValueError("expected string key")
                check(child)
        elif type(item) is list:
            for child in item:
                check(child)
        elif item is not None and type(item) not in (str, bool, int):
            raise ValueError("use integer units")

    check(value)
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def digest(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _fields(row, names):
    if not isinstance(row, dict) or row.keys() != set(names.split()):
        raise ValueError(f"expected fields: {names}")


def _strings(row, names):
    for name in names.split():
        if not isinstance(row[name], str) or not row[name].strip():
            raise ValueError(f"expected nonempty {name}")


def _positive(row, names):
    for name in names.split():
        if type(row.get(name)) is not int or row[name] <= 0:
            raise ValueError(f"expected positive integer {name}")


def _sha(value):
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected SHA-256")
    return value


def _source(source):
    _fields(source, "repo revision quantization files")
    _strings(source, "repo revision quantization")
    if not re.fullmatch("[0-9a-f]{40}", source["revision"]) or not isinstance(source["files"], list):
        raise ValueError("expected pinned source")
    names = []
    for file in source["files"]:
        _fields(file, "name size_bytes sha256")
        _strings(file, "name")
        _positive(file, "size_bytes")
        _sha(file["sha256"])
        names.append(file["name"])
    return check_shards(names, source["quantization"])


def _candidate(candidate, target, drafts, variants):
    _fields(candidate, "target weights provenance engine draft kv_k kv_v batch microbatch "
                       "cores threads offload cards slots window flags")
    if candidate["target"] != digest(target):
        raise ValueError("candidate must use the pinned target")
    if candidate["weights"] != digest(target["reference"]) and (
            _sha(candidate["weights"]) not in variants or candidate["provenance"] != "publisher-gguf"):
        raise ValueError("candidate must use the pinned reference or a verified publisher encoding")
    _strings(candidate, "provenance kv_k kv_v offload")
    _positive(candidate, "batch microbatch cores threads cards slots window")
    if candidate["window"] > target["native_window"] or candidate["microbatch"] > candidate["batch"]:
        raise ValueError("candidate exceeds native window or batch size")
    engine = candidate["engine"]
    _fields(engine, "source revision archive binary environment adapter")
    _strings(engine, "source revision adapter")
    if not re.fullmatch("[0-9a-f]{40}", engine["revision"]):
        raise ValueError("expected pinned engine revision")
    for key in ("archive", "binary", "environment"):
        _sha(engine[key])
    draft = candidate["draft"]
    if draft is not None:
        _fields(draft, "source method verifier depth kv_k kv_v")
        _strings(draft, "method kv_k kv_v")
        _positive(draft, "depth")
        if _sha(draft["source"]) not in drafts or draft["verifier"] != "target":
            raise ValueError("unapproved draft or verifier")
    flags = candidate["flags"]
    if not isinstance(flags, dict) or not flags or any(
            not key or type(value) not in (bool, str, int) for key, value in flags.items()):
        raise ValueError("supply all effective engine flags")


def parse_manifest(data):
    """Read a private operator manifest. No defaults are inferred at load time."""
    manifest = _parse(data)
    _fields(manifest, "schema target draft_sources candidates suite policy workloads"
            + (" weight_sources" if isinstance(manifest, dict) and "weight_sources" in manifest else ""))
    _positive(manifest, "schema")
    if manifest["schema"] != 1:
        raise ValueError("unknown manifest schema")
    target = manifest["target"]
    _fields(target, "model native_window reference tokenizer template adapters processors")
    _strings(target, "model")
    _positive(target, "native_window")
    reference = target["reference"]
    family = _source(reference)
    variants = set()
    if "weight_sources" in manifest:
        if not isinstance(manifest["weight_sources"], list) or not manifest["weight_sources"]:
            raise ValueError("expected alternate publisher encodings")
        quants = {reference["quantization"]}
        for source in manifest["weight_sources"]:
            if (_source(source) != family or source["repo"] != reference["repo"]
                    or source["revision"] != reference["revision"] or source["quantization"] in quants):
                raise ValueError("use a different encoding of the same publisher model and revision")
            variants.add(digest(source))
            quants.add(source["quantization"])
    _sha(target["tokenizer"])
    _sha(target["template"])
    for key in ("adapters", "processors"):
        if not isinstance(target[key], list):
            raise ValueError(f"expected ordered {key}")
        for item in target[key]:
            _sha(item)
    _sha(manifest["suite"])
    _sha(manifest["policy"])
    for key in ("draft_sources", "candidates"):
        if not isinstance(manifest[key], list):
            raise ValueError(f"expected list of {key}")
    drafts = set()
    for source in manifest["draft_sources"]:
        _source(source)
        drafts.add(digest(source))
    workloads = manifest["workloads"]
    if (not isinstance(workloads, (list, dict)) or not workloads
            or any(not isinstance(w, str) or not w for w in workloads)
            or len(set(workloads)) != len(workloads) or not manifest["candidates"]):
        raise ValueError("expected workload grid and candidates")
    # Named observations are sufficient for an archival import. Qualification
    # requires predeclared token counts, checked below for every occupancy.
    if isinstance(workloads, dict):
        for bucket in workloads.values():
            fields = "prompt_tokens output_tokens"
            if isinstance(bucket, dict) and "min_output_tokens" in bucket:
                fields += " min_output_tokens"
            image = isinstance(bucket, dict) and "image_format" in bucket
            if image:
                if bucket["image_format"] not in ("png", "jpeg") or len(target["processors"]) != 1:
                    raise ValueError("expected a pinned vision projector and a supported image format")
                fields += " image_pixels"
            _fields(bucket, fields + (" image_format" if image else ""))
            _positive(bucket, fields)
            if bucket.get("min_output_tokens", 0) >= bucket["output_tokens"]:
                raise ValueError("minimum generation must be below the output limit")
    for candidate in manifest["candidates"]:
        _candidate(candidate, target, drafts, variants)
    if {c["weights"] for c in manifest["candidates"]} != variants | {digest(reference)}:
        raise ValueError("measure the reference and every selected encoding together")
    _canonical(manifest)
    return manifest


def _execution(hardware):
    _fields(hardware, "os arch cpu isa backend device layout ram_bytes device_bytes topology driver runtime")
    _strings(hardware, "os arch cpu isa backend device layout topology runtime")
    _positive(hardware, "ram_bytes")
    if hardware["layout"] == "discrete":
        _positive(hardware, "device_bytes")
    elif hardware["layout"] != "unified" or hardware["device_bytes"] is not None:
        raise ValueError("count unified capacity only once")
    if hardware["driver"] is not None:
        _strings(hardware, "driver")


def _validate_report(report, manifest, hardware):
    _fields(report, "schema manifest candidate execution harness trial disposition cells limits failures")
    _positive(report, "schema")
    _strings(report, "harness trial")
    candidates = {digest(c): c for c in manifest["candidates"]}
    candidate = candidates.get(_sha(report["candidate"]))
    if (report["schema"] != 1 or report["manifest"] != digest(manifest)
            or report["execution"] != digest(hardware) or candidate is None):
        raise ValueError("report does not cover this manifest, candidate and execution class")
    passed = report["disposition"] == "pass"
    if report["disposition"] not in ("pass", "fail", "measured"):
        raise ValueError("unknown disposition")
    failures = report["failures"]
    if not isinstance(failures, list) or any(not isinstance(f, str) or not f for f in failures):
        raise ValueError("expected failure codes")
    if passed and (failures or hardware["driver"] is None):
        raise ValueError("cannot pass with failures or incomplete inventory")
    cells = report["cells"]
    if not isinstance(cells, dict) or not cells.keys() <= set(manifest["workloads"]):
        raise ValueError("unexpected measured cells")
    if not passed and not cells and not failures:
        raise ValueError("expected measurements or failure evidence")
    for name, samples in cells.items():
        if not isinstance(samples, list) or (not passed and not samples):
            raise ValueError(f"expected samples for {name}")
        for sample in samples:
            _metrics(sample)
            _positive(sample, "sequences prompt_tokens output_tokens prefill_us decode_us elapsed_us")
            if (sample["sequences"] > candidate["slots"]
                    or sample["prompt_tokens"] + sample["output_tokens"] > candidate["window"]):
                raise ValueError("sample exceeds candidate capacity")
    if passed:
        _coverage(manifest["workloads"], report, candidate, hardware)
    _metrics(report["limits"])
    return candidate


def _metrics(row):
    if not isinstance(row, dict) or not row or any(type(v) is not int or v < 0 for v in row.values()):
        raise ValueError("expected nonnegative integer measurements")


def _memory_fields(hardware):
    return ("combined_bytes",) if hardware["layout"] == "unified" else ("host_bytes", "device_bytes")


def _design_cells(grid: dict, window: int) -> None:
    """Require six size classes. Every declared size gets its own occupancy sweep."""
    required = {(prompt, output) for prompt in ("short", "intermediate", "near-full")
                for output in ("short", "sustained")}
    full = False
    for bucket in grid.values():
        prompt, output = bucket["prompt_tokens"], bucket["output_tokens"]
        if prompt + output > window:
            raise ValueError("workload exceeds context")
        if "min_output_tokens" in bucket or "image_format" in bucket:
            continue
        full |= prompt + output == window
        if prompt <= min(512, window // 8):
            length = "short"
        elif 1024 <= prompt <= window // 2:
            length = "intermediate"
        elif 8 * prompt >= 7 * window:
            length = "near-full"
        else:
            continue
        if output <= 128:
            required.discard((length, "short"))
        elif output >= 512:
            required.discard((length, "sustained"))
    if required:
        missing = ", ".join(f"{p} prompt × {o} generation" for p, o in sorted(required))
        raise ValueError(f"missing workload cells: {missing}")
    if not full:
        raise ValueError("missing full-window context bucket")


def _coverage(grid, report, candidate, hardware):
    if not isinstance(grid, dict):
        raise ValueError("missing predeclared context buckets")
    if any("min_output_tokens" in bucket for bucket in grid.values()):
        raise ValueError("archival reports require fixed token counts")
    _design_cells(grid, candidate["window"])
    limits = report["limits"]
    if not isinstance(limits, dict):
        raise ValueError("missing resource envelope")
    memory = _memory_fields(hardware)
    _positive(limits, "cores cards " + " ".join(memory))
    if limits["cores"] != candidate["cores"] or limits["cards"] != candidate["cards"]:
        raise ValueError("CPU or device envelope differs from candidate")
    if (limits[memory[0]] > hardware["ram_bytes"]
            or (hardware["layout"] == "discrete" and limits["device_bytes"] > hardware["device_bytes"])):
        raise ValueError("memory envelope exceeds execution class")
    for name, bucket in grid.items():
        trials = {}
        for row in report["cells"].get(name, []):
            occupancy = row["sequences"]
            cell = f"{name} at occupancy {occupancy}"
            if any(row[k] != size for k, size in bucket.items()):
                raise ValueError(f"context mismatch for {cell}")
            for key in ("repeat", "cpu_us", *memory):
                if not row.get(key):
                    raise ValueError(f"missing {key} for {cell}")
            if (any(row[key] > limits[key] for key in memory)
                    or row["cpu_us"] > row["elapsed_us"] * limits["cores"]):
                raise ValueError(f"resource envelope exceeded for {cell}")
            repeats = trials.setdefault(occupancy, set())
            if row["repeat"] in repeats:
                raise ValueError(f"duplicate trial for {cell}")
            repeats.add(row["repeat"])
        for occupancy in range(1, candidate["slots"] + 1):
            count = len(trials.get(occupancy, ()))
            if count < 3:
                raise ValueError(f"insufficient samples for {name} at occupancy {occupancy}: {count}/3")


def _sources(manifest: dict, candidate: dict) -> dict:
    weights = [manifest["target"]["reference"], *manifest.get("weight_sources", [])]
    sources = {"target": next(source for source in weights if digest(source) == candidate["weights"])}
    if candidate["draft"]:
        sources["draft"] = next(source for source in manifest["draft_sources"]
                                if digest(source) == candidate["draft"]["source"])
    return sources


def _artifact_pins(manifest, candidate):
    engine = candidate["engine"]
    pins = {".myce-source.tar": engine["environment"], "engine/archive": engine["archive"]}
    if processors := manifest["target"]["processors"]:
        pins[PROJECTOR], = processors
    for role, source in _sources(manifest, candidate).items():
        for part in source["files"]:
            pins[f"{role}/{part['name']}"] = part["sha256"]
    return pins


def _slot_context(candidate):
    """Physical KV capacity. A speculative decoder may need room beyond the last promised token."""
    return candidate["flags"].get("kv-unified-per-slot", candidate["window"])


def _arguments(manifest: dict, candidate: dict, port: str, backend: str | None = None) -> dict[str, list[str]]:
    """The direct GGUF adapter owns every option spelling and its position."""
    target = manifest["target"]
    if target["adapters"] or len(target["processors"]) > 1:
        raise ValueError("unverified adapters or processors")
    flags = candidate["flags"]
    capacity = _slot_context(candidate)
    if (type(capacity) is not int or not candidate["window"] <= capacity <= target["native_window"]
            or (capacity != candidate["window"] and type(flags.get("kv-unified")) is not bool)):
        raise ValueError("expected an explicit KV layout and slot covering the tested window within native context")
    sources = _sources(manifest, candidate)
    args = {
        "engine.binary": ["engine/binary"],
        "target.path": ["-m", "target/" + sources["target"]["files"][0]["name"]],
        "target.model": ["--alias", target["model"]],
        "host": ["--host", "127.0.0.1"],
        "port": ["--port", port],
        "api-key-file": ["--api-key-file", "relay.key"],
        "slots": ["--parallel", str(candidate["slots"])],
        "window": ["--ctx-size", str(capacity * candidate["slots"])],
        "kv_k": ["-ctk", candidate["kv_k"]],
        "kv_v": ["-ctv", candidate["kv_v"]],
        "batch": ["--batch-size", str(candidate["batch"])],
        "microbatch": ["--ubatch-size", str(candidate["microbatch"])],
        "threads": ["--threads", str(candidate["threads"])],
        "offload": ["-ngl", candidate["offload"]],
        "context-shift": ["--no-context-shift"],
    }
    if target["processors"]:
        args["target.processor"] = ["--mmproj", PROJECTOR]
        for key in ("image-min-tokens", "image-max-tokens"):
            if key in flags:
                _positive(flags, key)
                if flags[key] >= candidate["window"]:
                    raise ValueError("image token limit exceeds the tested context")
        if flags.get("image-min-tokens", 1) > flags.get("image-max-tokens", capacity):
            raise ValueError("image token limits are reversed")
    draft = candidate["draft"]
    if draft:
        args.update({
            "draft.path": ["-md", "draft/" + sources["draft"]["files"][0]["name"]],
            "draft.method": ["--spec-type", draft["method"]],
            "draft.depth": ["--spec-draft-n-max", str(draft["depth"])],
            "draft.kv_k": ["--spec-draft-type-k", draft["kv_k"]],
            "draft.kv_v": ["--spec-draft-type-v", draft["kv_v"]],
        })
    if backend:
        # The worker presents the single granted GPU as ordinal zero. llama.cpp
        # treats -ngl alone as a preference, but rejects an absent named device.
        device = {"metal": "MTL", "xpu": "SYCL"}.get(backend, backend.upper()) + "0"
        args["device"] = ["--device", device]
        if draft:
            args["draft.device"] = ["--spec-draft-device", device]
            args["draft.offload"] = ["--spec-draft-ngl", candidate["offload"]]
    # No free-form aliases that could override a typed option later in argv.
    switches = {"kv-unified", "cont-batching", "jinja", "metrics", "webui", "slots"}
    values = {"fit", "flash-attn", "load-mode", "lazy-mode", "threads-http", "threads-batch",
              "spec-draft-threads", "spec-draft-threads-batch", "cache-ram", "ctx-checkpoints",
              "reasoning-format", "kv-unified-per-slot"}
    if target["processors"]:
        values.update(("image-min-tokens", "image-max-tokens"))
    elif flags.get("mmproj") is False:
        switches.add("mmproj")  # Explicit --no-mmproj on existing text recipes.
    if flags.get("fit") != "off":
        raise ValueError("expected fit off")
    for name, value in sorted(flags.items()):
        if name in switches and type(value) is bool:
            option = [("--" if value else "--no-") + name]
        elif name in values and type(value) in (str, int) and not str(value).startswith("-"):
            option = ["--" + name, str(value)]
        else:
            raise ValueError(f"unsupported or conflicting flags.{name}")
        args["flags." + name] = option
    return args


def sidecar_command(manifest: dict, candidate: dict, *, backend: str | None = None) -> list[str]:
    """Build the frozen eval's argv. The runtime expands its own port."""
    manifest = parse_manifest(_canonical(manifest))
    if candidate not in manifest["candidates"]:
        raise ValueError("unknown intended candidate")
    return [word for words in _arguments(manifest, candidate, "{port}", backend).values() for word in words]


def _allocation(job):
    _positive(job, "attempt")
    if not job.get("machine") or not job.get("session") or not job.get("allocated_devices"):
        raise ValueError("missing queue execution or allocated devices")
    return dict(job=job["id"], project=job["spec"]["project"], attempt=job["attempt"], machine=job["machine"],
                session=job["session"], devices=job["allocated_devices"])


def _match(field: str, actual: Any, expected: Any) -> None:
    if type(actual) is not type(expected) or actual != expected:
        raise ValueError(f"launch mismatch: {field}")


def _custody_launch(directory, custody, allocation):
    """Read the worker's inline launch or the verified header of its pin."""
    launch = custody["launch"]
    ref = dict(id=allocation["job"], attempt=allocation["attempt"])
    _match("custody.ref", custody["ref"], ref)
    _match("custody.session", custody["session"], allocation["session"])
    _match("custody.launch.ref", launch["ref"], ref)
    pin = custody.get("pin")
    if pin is not None:
        _match("pin.ref", pin["ref"], ref)
        # v7/internal/launch hashes the length and header. The worker
        # verifies and merges the file ranges committed by that header.
        if not re.fullmatch("[0-9a-f]{64}", pin["digest"]):
            raise ValueError("invalid launch pin")
        path = Path(directory).parent / "launches" / pin["digest"]
        with path.open("rb") as stream:
            _match("pin.bytes", os.fstat(stream.fileno()).st_size, pin["bytes"])
            prefix = stream.read(4)
            size = int.from_bytes(prefix, "big")
            if len(prefix) != 4 or not 0 < size <= (2 << 20) or size + 4 > pin["bytes"]:
                raise ValueError("invalid launch header")
            data = stream.read(size)
        _match("pin.digest", hashlib.sha256(prefix + data).hexdigest(), pin["digest"])
        header = _parse(data)
        _match("pin.machine", header["Machine"], allocation["machine"])
        _match("pin.session", header["Session"], allocation["session"])
        launch = header["Launch"]
        _match("pin.launch.ref", launch["ref"], ref)
    _match("custody.project", launch["project"], allocation["project"])
    _match("custody.class", launch["class"], "eval")
    _match("custody.devices", launch.get("devices", []), allocation["devices"])
    _match("custody.isolation", launch["variant"].get("isolation"), "sandboxed")
    return launch


def _verify_launch(launch: dict, allocation: dict, hardware: dict, candidate: dict, manifest: dict,
                   *, grid=False) -> None:
    if "sidecar" not in launch:
        raise ValueError("missing independent launcher receipt")
    for field, expected in allocation.items():
        _match(field, launch["allocation"].get(field), expected)
    _match("execution", launch["execution"], digest(hardware))
    sidecar = launch["sidecar"]
    _match("ref.id", sidecar["ref"].get("id"), allocation["job"])
    _match("ref.attempt", sidecar["ref"].get("attempt"), allocation["attempt"])
    for field in ("machine", "devices"):
        _match(field, sidecar[field], allocation[field])
    _match("session", sidecar["session_sha256"], hashlib.sha256(allocation["session"].encode()).hexdigest())
    for field in ("inventory", "device_fingerprints"):
        _match(field, sidecar[field], launch[field])
    _match("cards", len(set(sidecar["devices"])), candidate["cards"])
    _match("devices", len(sidecar["devices"]), candidate["cards"])
    _match("cores", sidecar["cores"], candidate["cores"])
    _match("engine.binary", sidecar.get("binary"), candidate["engine"]["binary"])
    _match("engine.environment", sidecar["source"]["sha256"], candidate["engine"]["environment"])
    files = sidecar["files"]
    _match("engine.archive", files.get("engine/archive", {}).get("sha256"), candidate["engine"]["archive"])
    if not files.get("relay.key", {}).get("size_bytes"):
        raise ValueError("missing staged relay.key")
    # Nothing may overlay a library from the frozen runtime bundle.
    for name in files:
        if (name not in ("engine/archive", "relay.key", PROJECTOR)
                and not re.fullmatch(r"(target|draft)/[\w.-]+\.gguf", name, re.ASCII | re.I)):
            raise ValueError(f"unexpected staged artifact: {name}")
    selected = {"engine/archive", "relay.key"}
    if processors := manifest["target"]["processors"]:
        selected.add(PROJECTOR)
        _match("processor", files.get(PROJECTOR, {}).get("sha256"), processors[0])
        _positive(files[PROJECTOR], "size_bytes")
    elif PROJECTOR in files:
        raise ValueError("unexpected staged processor")
    for role, source in _sources(manifest, candidate).items():
        for part in source["files"]:
            path = role + "/" + part["name"]
            selected.add(path)
            for field in ("size_bytes", "sha256"):
                _match(f"{path}.{field}", files.get(path, {}).get(field), part[field])
    if grid and files.keys() != selected:
        raise ValueError("staged artifacts differ from the selected recipe")
    _positive(sidecar, "port")
    argv = sidecar["argv"]
    offset = 0
    # Single-launch observations predate device binding and are archival only.
    backend = hardware["backend"] if grid or "--device" in argv else None
    for field, words in _arguments(manifest, candidate, str(sidecar["port"]), backend).items():
        _match(field, argv[offset:offset + len(words)], words)
        offset += len(words)
    if len(argv) != offset:
        raise ValueError("launch mismatch: extra serving flags")


def _queue_peaks(job: dict, allocation: dict, hardware: dict, limits: dict) -> dict:
    current = next((row for row in job.get("memory_attempts", [])
                    if all(row.get(k) == allocation[k] for k in ("attempt", "machine", "session"))), {})
    pools = (current.get("memory_peak") or {}).get("pools_gb") or {}
    required = {"ram": _memory_fields(hardware)[0]}
    if hardware["layout"] == "discrete":
        required.update(dict.fromkeys(allocation["devices"], "device_bytes"))
    peaks = {}
    for pool, field in required.items():
        peaks[pool] = math.ceil(pools.get(pool, 0) * (1 << 30))
        if not 0 < peaks[pool] <= limits[field]:
            raise ValueError(f"missing or uncovered queue peak for {pool}")
    return peaks


def _bounded_slots(candidate):
    flags = candidate["flags"]
    return candidate["slots"] == 1 or (type(flags.get("kv-unified")) is bool
                                      and flags.get("cont-batching") is True
                                      and "kv-unified-per-slot" in flags)


def _memory_needs(hardware, limits):
    # Both the initial trial and later service must keep their reservation
    # even if the worker learns a smaller physical footprint on a prior run.
    host = limits[_memory_fields(hardware)[0]] / 2**30
    card = limits["device_bytes"] / 2**30 if hardware["layout"] == "discrete" else 0
    return dict(memory_gb=card, min_device_memory_gb=card, host_memory_gb=host, min_host_memory_gb=host)


def _serving_job(project, manifest, candidate, record, launch):
    hardware, limits = record["execution"], record["report"]["limits"]
    machine, device = launch["allocation"]["machine"], launch["allocation"]["devices"][0]
    cap = record["receipt"]["policy"]["limits"]
    load_us = max(p["load_us"]["high"] + p["preparation_us"]["high"] for p in record["report"]["curves"])
    timeout = max(60, math.ceil(load_us / 10**6))
    reason = "architecture: witnessed engine on this machine and device"
    return {
        "name": "qualified-serving", "class": "interactive", "project": project,
        "preemptible": True, "isolation": "sandboxed", "exclusive_device": True, "logs": "none",
        "prepare_source": True, "allowed_machines": [machine],
        "environment": {"python": "3.12", "lock_file": "requirements.txt",
                        "files": {"requirements.txt": base64.b64encode(RELAY_REQUIREMENTS).decode("ascii")}},
        "requirement_reasons": {"host": reason, "device": reason},
        "targets": [dict(os=hardware["os"], arch=hardware["arch"], platform=hardware["backend"])],
        "needs": dict(platform=[hardware["backend"]], network=True, cpu_cores=limits["cores"],
                      min_cpu_cores=limits["cores"], gpu=dict(devices=[device]),
                      **_memory_needs(hardware, limits)),
        "memory_limit_gb": cap.get("combined_bytes", cap.get("host_bytes")) / 2**30,
        "disk": dict(min_scratch_bytes=limits["scratch_bytes"]),
        "run": {"command": ["python3"], "sidecars": [
            dict(name="engine", port=0, command=sidecar_command(manifest, candidate, backend=hardware["backend"]),
                 readiness=dict(path="/health", timeout=f"{timeout}s"))]},
    }


def _turn_budget(curves):
    # A turn can gain a neighbour during generation. Cover every measured
    # occupancy and host load on the dedicated card, including observed jitter.
    def upper(times):
        return times["high"] + (times["high"] - times["low"])

    warm = [p for p in curves if p["replicas"] == 1 and p["mode"] == "warm"]
    return dict(grace_us=TRANSPORT_SECONDS * 1_000_000,
                first_us=max(upper(p["first_us"]) for p in warm),
                token_us=max(math.ceil(upper(p["decode_us"]) / p["output_tokens"]["low"]) for p in warm))


def _serving_cost(record, context, concurrency, *, competitor=False):
    points = [p for p in record["report"]["curves"] if p["replicas"] == 1 and p["competitor"] == competitor]
    cold = next(p for p in points if p["mode"] == "cold")
    # A later turn can request a different window or join a busy engine.
    # Keep only the measured timing ranges needed at dispatch.
    samples = sorted((p for p in points if p["mode"] == "warm"),
                     key=lambda p: (p["prompt_tokens"]["median"] + p["output_tokens"]["median"], p["workload"]))
    warm = next(p for p in samples if p["occupancy"] == concurrency
                and p["prompt_tokens"]["median"] + p["output_tokens"]["median"] >= context)
    cost = {key: warm[key] for key in ("workload", "features", "occupancy", "prompt_tokens", "output_tokens",
                                       "prefill_us", "decode_us", "first_us", "elapsed_us")}
    cost.update({key: cold[key] for key in ("load_us", "preparation_us", "staging_us", "build_us")})
    cost["estimate_us"] = sum(cost[key]["median"] for key in ("load_us", "preparation_us", "elapsed_us"))
    cost["warm"] = [warm_point(point) for point in samples]
    cost["turn_budget"] = _turn_budget(record["report"]["curves"])
    return cost


def _placement_cost(route, record, turn):
    # Serving holds its card exclusively. Only use another host-holder
    # measurement when the operator also ran the competing compute trial.
    rows = []
    for competitor in (False, True):
        if competitor and not record["receipt"]["policy"]["compute"]:
            continue
        request = route["request"]
        cost = (_serving_cost(record, request["context"], request["concurrency"], competitor=True)
                if competitor else route["cost"])
        timing = turn.timing(cost, request["concurrency"])
        rows.append(dict(machine=route["machine"], inventory=route["inventory"], variant=0,
                         device=route["device"], fingerprint=route["device_fingerprints"][0],
                         host_peers=int(competitor), device_peers=0,
                         low_us=cost["load_us"]["low"] + math.floor(timing["low_us"]),
                         high_us=cost["load_us"]["high"] + math.ceil(timing["high_us"])))
    return dict(version=2, rows=rows)


def _cold_order(choices, turn, concurrency):
    """Rank comparable finish intervals together, then prefer earlier first tokens."""
    estimates = {}
    earliest = {}
    for route in choices:
        cost, availability = route["cost"], route["availability"]
        quote = route.get("forecast", {})
        wait = quote.get("wait_us", 0 if availability["ready"] else None)
        setup = quote.get("setup_us")
        service = quote.get("service")
        # An unmeasured holder count cannot inherit an idle service price.
        # Use the isolated trial only to break ties among unknowns.
        group = (not availability["enabled"], wait is None, bool(quote) and service is None)
        fixed = (wait or 0) + (setup if setup is not None else cost["preparation_us"]["median"])
        first = cost["first_us"]["median"]
        if turn:
            timing = turn.timing(cost, concurrency)
            first = timing["first_us"]
            low = cost["load_us"]["low"] + timing["low_us"]
            high = cost["load_us"]["high"] + timing["high_us"]
        else:
            low = high = cost["load_us"]["median"] + cost["elapsed_us"]["median"]
        if service:
            low, high = service["low_us"], service["high_us"]
            if wait is not None and setup is not None:
                quote["finish"] = dict(low_us=fixed + low, high_us=fixed + high,
                                       first_us=fixed + first + cost["load_us"]["median"])
        estimates[route["recipe"]] = group, fixed + low, fixed + first + cost["load_us"]["median"]
        earliest[group] = min(earliest.get(group, math.inf), fixed + high)

    def rank(route):
        group, low, first = estimates[route["recipe"]]
        return group, max(0, low - earliest[group]), first, not route["availability"]["ready"], -route["slots"], route["recipe"]

    return sorted(choices, key=rank)


def _serving_enabled(worker, device):
    return not (worker.get("disabled") or not worker.get("lending") or (worker.get("devices_off") or {}).get(device))


def _serving_availability(worker, device, limits):
    sample = worker.get("sample") or {}
    room = pool_room(sample)
    enabled = _serving_enabled(worker, device)
    if not enabled:
        reason = "worker or device is off or not lending"
    elif any(device in (attempt.get("Devices") or []) for attempt in worker.get("running") or []):
        reason = "device already holds an attempt"
    elif sample.get("disk_stale") or any(
            volume.get("state_root") and volume.get("room_bytes", 0) < limits["scratch_bytes"]
            for volume in sample.get("disk") or []):
        reason = "worker disk reading is stale or has insufficient scratch room"
    elif sample.get("free_cpus", 0) < limits["cores"]:
        reason = "waiting for measured CPU requirement"
    elif (room.get("ram", 0) < limits.get("combined_bytes", limits.get("host_bytes"))
          or room.get(device, 0) < limits.get("device_bytes", 0)):
        reason = "waiting for fresh memory headroom above worker reserves"
    else:
        reason = None
    return dict(enabled=enabled, ready=reason is None, reason=reason,
                room_bytes=room, free_cores=sample.get("free_cpus", 0))


def _grid_launch(record):
    return record["receipt"]["rounds"][0]["engines"][0]["launch"]


def _grid_device(record):
    device, = _grid_launch(record)["allocation"]["devices"]
    return device


class WorkerReportPending(Refusal):
    """The queue has recovered a worker but has yet to hear from it."""

    def __init__(self):
        super().__init__(503, "attempt_proof_pending", "waiting for the worker's first report to this queue")


class QualificationStore:
    """One local directory per queue. Scope grants are independent of model identity."""

    def __init__(self, directory, client):
        self.root = Path(directory)
        self.client = client
        self.index = self.root / "index.json"
        self.root.mkdir(mode=0o700, exist_ok=True)
        with self._writer():
            if not self.index.exists():
                if any(self.root.glob("*.record")):
                    raise ValueError("missing qualification index")
                self._save(dict(schema=1, queue=client.url, generation=0, targets={},
                                trials={}, active={}, revoked=[]))

    @contextmanager
    def _writer(self):
        # Lock the directory, since each commit replaces the index inode.
        fd = os.open(self.root, os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def _load(self):
        index = _parse(self.index.read_bytes())
        if index["schema"] != 1 or index["queue"] != self.client.url:
            raise ValueError("wrong qualification index or queue")
        return index

    def _save(self, index):
        _atomic_local(self.index, _canonical(index))

    @property
    def generation(self):
        """Fence index writers. A route only depends on its own approval."""
        return self._load()["generation"]

    def approved(self, route):
        """Withdrawal is permanent, so an active recipe was never revoked in between."""
        request = route["request"]
        return route["recipe"] in self._load()["active"].get(request["scope"], {}).get(request["model"], [])

    def _launch_path(self, job):
        return self.root / (digest([self.client.url, job["id"], job["attempt"]]) + ".launch")

    def _execution_class(self, allocation, classes, machines=None):
        if machines is None:
            machines = self.client.status(sections="machines")["machines"]
        inventory = next((m["inventory"] for m in machines
                          if m["id"] == allocation["machine"] and m["fresh"]), None)
        if not inventory:
            raise ValueError("missing current worker inventory")
        devices = {d["id"]: d for d in (inventory.get("devices") or []) if not d.get("fault")}
        assigned = [devices.get(key) for key in allocation["devices"]]
        if not all(assigned):
            raise ValueError("missing allocated device in inventory")
        key = inventory["fingerprint"], tuple(d["fingerprint"] for d in assigned)
        if not key[0] or not all(key[1]) or key not in classes:
            raise ValueError("unverified execution class")
        hardware = classes[key]
        _execution(hardware)
        kind = inventory["kind"]
        if (kind["os"] != hardware["os"] or kind["arch"] != hardware["arch"]
                or kind["memory_layout"] != hardware["layout"] or inventory["ram_bytes"] != hardware["ram_bytes"]
                or any(d["platform"] != hardware["backend"]
                       or bool(d.get("unified")) != (hardware["layout"] == "unified")
                       or (not d.get("unified") and d["memory_bytes"] != hardware["device_bytes"])
                       for d in assigned)):
            raise ValueError("execution class differs from queue inventory")
        return hardware, dict(execution=digest(hardware), inventory=key[0], device_fingerprints=list(key[1]))

    def observe(self, job_id: str, custody_dir: Path, classes: dict, manifest: dict, candidate: dict,
                measure: Callable[[int], dict]) -> None:
        """Run the operator's measurement callback against the witnessed port.

        The operator supplies the protected worker custody directory, classes
        keyed by inventory and device fingerprints, and an independent runner.
        Only that runner supplies the verdict, samples and limits. Its call is
        bracketed by current custody checks. The job supplies no report.
        """
        with self.witness(job_id, custody_dir, classes, manifest, candidate) as (job, observation, _):
            report = _parse(_canonical(measure(observation["sidecar"]["port"])))
            _match("candidate", report["candidate"], digest(candidate))
            key = observation["inventory"], tuple(observation["device_fingerprints"])
            _validate_report(report, manifest, classes[key])
        evidence = dict(launch=observation, report=report)
        path = self._launch_path(job)
        with self._writer():
            self._load()
            if path.exists():
                if _parse(path.read_bytes()) != evidence:
                    raise ValueError("conflicting launch observation")
            else:
                _atomic_local(path, _canonical(evidence))

    @contextmanager
    def witness(self, job_id, custody_dir, classes, manifest, candidate):
        """Bracket a whole measurement round, including concurrent witnesses."""
        manifest = parse_manifest(_canonical(manifest))
        candidate = _parse(_canonical(candidate))
        if candidate not in manifest["candidates"]:
            raise ValueError("unknown intended candidate")
        job = self.client.get(job_id)
        allocation = _allocation(job)
        if (job["id"] != job_id or not re.fullmatch("[A-Za-z0-9_-]+", job_id)
                or job["state"] != "running" or job["spec"]["class"] != "eval"):
            raise ValueError("expected running eval")
        hardware, observation = self._execution_class(allocation, classes)
        custody_path = Path(custody_dir) / f"{job_id}-{job['attempt']}.json"
        custody = _parse(custody_path.read_bytes())
        launch = _custody_launch(custody_dir, custody, allocation)
        ref = dict(id=job_id, attempt=job["attempt"])
        supervisor = custody.get("custody") or {}
        _match("custody.supervisor.ref", supervisor.get("ref"), ref)
        if not custody.get("started_at") or custody.get("released") or custody.get("result"):
            raise ValueError("worker custody is no longer running")
        if supervisor.get("eval") is not True:
            raise ValueError("missing protected eval launcher")
        path = Path(supervisor["dirs"]["Root"]) / ".myce-eval.json"
        try:
            sidecar = _parse(path.read_bytes())
        except FileNotFoundError as exc:
            raise ValueError("missing independent launcher receipt") from exc
        _match("supervisor", sidecar["leader"], supervisor["leader"])
        _match("cores", sidecar["cores"], launch["cores"])
        if custody.get("pin") is not None:
            _match("launcher pin", sidecar.get("launch_sha256"), custody["pin"]["digest"])
        else:
            _match("source", sidecar["source"], launch.get("source"))
            _match("staged artifacts", sidecar["files"], launch.get("inputs"))
        observation.update(allocation=allocation, sidecar=sidecar)
        _verify_launch(observation, allocation, hardware, candidate, manifest)
        yield job, observation, custody
        current = self.client.get(job_id)
        after = _parse(custody_path.read_bytes())
        if (current["state"] != "running" or _allocation(current) != allocation or after.get("ref") != ref
                or after.get("pin") != custody.get("pin") or after.get("launch") != custody["launch"]
                or after.get("custody") != supervisor or after["session"] != allocation["session"]
                or after.get("released") or after.get("result") or _parse(path.read_bytes()) != sidecar):
            raise ValueError("attempt changed during observation")
        _, after_class = self._execution_class(allocation, classes)
        if any(observation[k] != v for k, v in after_class.items()):
            raise ValueError("execution class changed during observation")

    def record(self, manifest, hardware, job_id, data=None, *, measurement=None):
        """Seal an observed trial after release, or archive accepted job bytes."""
        manifest = parse_manifest(_canonical(manifest))
        hardware = _parse(_canonical(hardware))
        _execution(hardware)
        job = self.client.get(job_id)
        if (job["id"] != job_id or job["state"] != "succeeded" or job["exit_code"] != 0
                or not job.get("release_confirmed") or job["spec"]["class"] != "eval"):
            raise ValueError("expected a released, accepted eval result")
        receipt = dict(job=job_id, attempt=job["attempt"], project=job["spec"]["project"],
                       finished_at=job["finished_at"])
        if data is None:
            if measurement is not None:
                raise ValueError("historical evidence needs accepted result bytes")
            try:
                evidence = _parse(self._launch_path(job).read_bytes())
            except FileNotFoundError as exc:
                raise ValueError("missing independent launch observation") from exc
            if "report" not in evidence or "launch" not in evidence:
                raise ValueError("missing independent runner evidence")
            report = evidence["report"]
            data = _canonical(report)
            receipt["launch"] = evidence["launch"]
        else:
            data = bytes(data)
            ref = (job.get("output_refs") or {}).get("report.json")
            if (not ref or ref["size_bytes"] != len(data)
                    or ref["sha256"] != hashlib.sha256(data).hexdigest()):
                raise ValueError("expected a released, accepted eval result")
            report = _parse(data) if measurement is None else _parse(_canonical(measurement))
            if measurement is not None and report["disposition"] != "measured":
                raise ValueError("historical evidence is measurement only")
            if report["disposition"] == "pass":
                raise ValueError("job output cannot supply a pass, expected independent launcher and runner evidence")
        candidate = _validate_report(report, manifest, hardware)
        receipt.update(sha256=hashlib.sha256(data).hexdigest(), size_bytes=len(data))
        _positive(receipt, "attempt")
        _strings(receipt, "job project finished_at")
        if report["disposition"] == "pass":
            allocation = _allocation(job)
            _verify_launch(receipt["launch"], allocation, hardware, candidate, manifest)
            receipt["peak_bytes"] = _queue_peaks(job, allocation, hardware, report["limits"])
        record = dict(manifest=manifest, execution=hardware, report=report, receipt=receipt)
        return self._commit(record)

    def _commit(self, record, *, coverage=None, started=None):
        manifest, report = record["manifest"], record["report"]
        recipe = digest(record)
        trial = digest([report["candidate"], report["execution"], manifest["suite"], report["trial"]])
        target = manifest["target"]
        identity = digest(target)
        with self._writer():
            index = self._load()
            if coverage:
                withdrawals = index.get("withdrawals", {})
                # Old fences covered every card with the fingerprint.
                card = digest([coverage, _grid_device(record)])
                if max(withdrawals.get(coverage, 0), withdrawals.get(card, 0)) > started:
                    raise ValueError("qualification withdrawn during measurement")
                if trial in index.get("rejected", {}):
                    raise ValueError("rejected qualification requires a fresh trial")
            if index["targets"].setdefault(target["model"], identity) != identity:
                raise ValueError("model ID already bound to another target")
            previous = index["trials"].get(trial)
            if previous is not None:
                if previous != recipe:
                    raise ValueError("conflicting qualification trial")
                self.read(recipe)
                return recipe
            path = self.root / (recipe + ".record")
            if path.exists():
                self.read(recipe)
            else:
                _atomic_local(path, _canonical(record))
            if coverage:
                index.setdefault("coverage", {}).setdefault(coverage, []).append(recipe)
            index["trials"][trial] = recipe
            index["generation"] += 1
            self._save(index)
        return recipe

    def _record(self, recipe):
        record = _parse((self.root / (_sha(recipe) + ".record")).read_bytes())
        if digest(record) != recipe:
            raise ValueError("qualification record digest mismatch")
        return record

    def read(self, recipe):
        record = self._record(recipe)
        if record["report"]["schema"] == GRID_SCHEMA:
            from .qualification_run import validate_grid
            paired = record["receipt"].get("reference_recipe")
            validate_grid(record, reference=self._record(paired) if paired else None)
        elif record["report"]["schema"] == 1 and record["report"]["disposition"] == "pass":
            launch = record["receipt"].get("launch", {})
            if "sidecar" not in launch:
                raise ValueError("missing independent launcher receipt")
            hardware, manifest = record["execution"], record["manifest"]
            candidate = _validate_report(record["report"], manifest, hardware)
            _verify_launch(launch, launch["allocation"], hardware, candidate, manifest)
        return record

    def approve(self, scope, recipe, generation):
        self.approve_all(scope, [recipe], generation)

    def approve_all(self, scope, recipes, generation):
        """Cut over a complete set of measured candidates in one generation."""
        if not isinstance(scope, str) or not scope.strip():
            raise ValueError("expected authorization scope")
        with self._writer():
            index = self._load()
            if type(generation) is not int or generation != index["generation"]:
                raise ValueError("stale qualification generation")
            changed = False
            for recipe in recipes:
                if recipe in index["revoked"] or recipe not in index["trials"].values():
                    raise ValueError("revoked or uncommitted recipe")
                record = self.read(recipe)
                target = record["manifest"]["target"]
                if (record["report"]["schema"] != GRID_SCHEMA or record["report"]["disposition"] != "pass"
                        or index["targets"][target["model"]] != digest(target)):
                    raise ValueError("expected passing recipe for bound target")
                active = index["active"].setdefault(scope, {}).setdefault(target["model"], [])
                if recipe not in active:
                    active.append(recipe)
                    changed = True
            if changed:
                index["generation"] += 1
                self._save(index)

    def revoke(self, recipe):
        """Withdrawal wins in either writer order and survives all later approvals."""
        with self._writer():
            index = self._load()
            if _sha(recipe) in index["revoked"]:
                return
            self._withdraw(index, {recipe})

    def _withdraw(self, index, recipes):
        for models in index["active"].values():
            for active in models.values():
                active[:] = [r for r in active if r not in recipes]
        index["revoked"].extend(sorted(recipes))
        index["generation"] += 1
        self._save(index)

    def failed_recheck(self, coverage, device, *, rejection=None):
        """Fence overlapping trials and retire all earlier passes, even dormant ones."""
        with self._writer():
            index = self._load()
            # Identical cards can have the same execution fingerprint. The
            # original launch binds the receipt to the measured device ID.
            recipes = index.get("coverage", {}).pop(coverage, [])
            affected = set(recipes).difference(index["revoked"])
            for recipe in recipes:
                if recipe not in affected:
                    continue
                try:
                    measured = _grid_device(self.read(recipe))
                except (OSError, ValueError, IndexError, KeyError, TypeError):
                    # An unreadable sibling must not prevent withdrawal.
                    continue
                if measured != device:
                    affected.remove(recipe)
                    index["coverage"].setdefault(coverage, []).append(recipe)
            index.setdefault("withdrawals", {})[digest([coverage, device])] = index["generation"] + 1
            if rejection:
                trial, manifest = rejection
                index.setdefault("rejected", {})[trial] = dict(manifest=manifest, coverage=coverage, device=device)
            self._withdraw(index, affected)

    def active(self, scope, model, *, only=None):
        """Read one snapshot. Recheck approval before publishing a route."""
        index = self._load()
        recipes = index["active"].get(scope, {}).get(model, [])
        return index["generation"], {recipe: record for recipe in recipes
                                     if (only is None or only == recipe)
                                     and (record := self.read(recipe))["report"]["schema"] == GRID_SCHEMA}

    def serving_catalog(self, scope, *, allowed_machines=None):
        """Advertise only combinations covered by a single approved recipe."""
        index = self._load()
        models = {}
        for model, recipes in index["active"].get(scope, {}).items():
            windows = {}
            max_turn_us = 0
            for recipe in recipes:
                record = self.read(recipe)
                if record["report"]["schema"] != GRID_SCHEMA:
                    continue
                if allowed_machines is not None and _grid_launch(record)["allocation"]["machine"] not in allowed_machines:
                    continue
                candidate = next(c for c in record["manifest"]["candidates"]
                                 if digest(c) == record["report"]["candidate"])
                if candidate["cards"] == 1 and _bounded_slots(candidate):
                    budget = _turn_budget(record["report"]["curves"])
                    max_turn_us = max(max_turn_us, budget["first_us"] + candidate["window"] * budget["token_us"]
                                      + 2 * budget["grace_us"])
                    for point in record["report"]["curves"]:
                        if point["mode"] == "warm" and point["replicas"] == 1 and not point["competitor"]:
                            key = tuple(point["features"]), point.get("image_pixels", 0)
                            windows[key] = max(windows.get(key, 0), candidate["window"])
            if windows:
                models[model] = dict(target=index["targets"][model], context=max(windows.values()),
                                     max_turn_seconds=math.ceil(max_turn_us / 1e6),
                                     coverage=[dict(features=list(f), context=w,
                                                    **({"max_image_pixels": pixels} if pixels else {}))
                                               for (f, pixels), w in sorted(windows.items())])
        current = self._load()["active"].get(scope, {})
        if any(not set(recipes) <= set(current.get(model, []))
               for model, recipes in index["active"].get(scope, {}).items()):
            raise Refusal(409, "stale_qualification", "qualification changed during discovery")
        return models

    def serving_models(self, scope):
        return {model: info["context"] for model, info in self.serving_catalog(scope).items()}

    def has_alternative(self, scope, model, loaded):
        recipes = self._load()["active"].get(scope, {}).get(model, [])
        return any(recipe not in loaded for recipe in recipes)

    def eligible(self, scope, model, classes):
        """Intersect published receipts with freshly probed machine and device classes."""
        machines = self.client.status(sections="machines")["machines"]
        return self._eligible(scope, model, classes, machines)

    def _current_placement(self, launch, classes, machines):
        try:
            _, current = self._execution_class(launch["allocation"], classes, machines)
        except ValueError:
            return None
        if all(current[key] == launch[key] for key in ("inventory", "device_fingerprints", "execution")):
            return current
        return None

    def _eligible(self, scope, model, classes, machines):
        generation, recipes = self.active(scope, model)
        eligible = {}
        for recipe, record in recipes.items():
            launch = _grid_launch(record)
            if self._current_placement(launch, classes, machines):
                eligible[recipe] = record
        return generation, eligible

    def serving_routes(self, scope, model, context, classes, *, project, concurrency=1,
                       allowed_machines=None, expected=None, machines=None, turn=None, preview=None, occupied=(),
                       finish_by=None):
        """Rank one model recipe per witnessed card. Availability is advisory.

        classes maps (inventory fingerprint, ordered device fingerprints) to a
        freshly probed execution class. Project and scope come from the caller's
        authorization. Pass a previous route as expected to recheck that exact
        approval and placement on a new queue snapshot without substituting.
        """
        request = dict(scope=scope, model=model, context=context, project=project, concurrency=concurrency)
        _strings(request, "scope model project")
        _positive(request, "context concurrency")
        allowed = None if allowed_machines is None else set(allowed_machines)
        generation, recipes = self.active(scope, model, only=expected["recipe"] if expected is not None else None)
        stale = "qualification changed, select an approved route again"
        if expected is not None:
            if expected["request"] != request or expected["recipe"] not in recipes:
                raise Refusal(409, "stale_qualification", stale)
        if not recipes:
            raise Refusal(404, "model_not_found", "no approved recipe for this model in this scope")

        if machines is None:
            machines = self.client.status(sections="machines")["machines"]
        workers = {worker["id"]: worker for worker in machines}
        choices = []
        awaiting_report = False
        max_context = 0
        max_slots = 0
        for recipe, record in recipes.items():
            manifest, report = record["manifest"], record["report"]
            candidate = next(c for c in manifest["candidates"] if digest(c) == report["candidate"])
            if candidate["cards"] != 1 or not _bounded_slots(candidate):
                continue
            launch = _grid_launch(record)
            allocation = launch["allocation"]
            machine, (device,) = allocation["machine"], allocation["devices"]
            if allowed is not None and machine not in allowed:
                continue
            max_context = max(max_context, candidate["window"])
            if candidate["window"] < context:
                continue
            max_slots = max(max_slots, candidate["slots"])
            if candidate["slots"] < concurrency:
                continue
            # A new leader starts with the committed grants and no fresh
            # samples. This window ends at the first report or loss deadline.
            worker = workers.get(machine, {})
            if worker.get("fresh") is False and worker.get("silent") is False:
                awaiting_report |= _serving_enabled(worker, device)
                continue
            current = self._current_placement(launch, classes, machines)
            if current is None:
                continue
            choices.append(dict(
                request=request, generation=generation, recipe=recipe, machine=machine, device=device,
                **current, window=candidate["window"], slots=candidate["slots"], target=candidate["target"],
                engine=candidate["engine"], sources=_sources(manifest, candidate), limits=report["limits"],
                cost=_serving_cost(record, context, concurrency),
                availability=_serving_availability(worker, device, report["limits"]),
                artifacts=_artifact_pins(manifest, candidate),
                job=_serving_job(project, manifest, candidate, record, launch),
            ))

        if not recipes.keys() <= set(self._load()["active"].get(scope, {}).get(model, [])):
            raise Refusal(409, "stale_qualification", stale)
        if not choices and awaiting_report:
            raise WorkerReportPending()
        if expected is not None:
            if not choices or any(choices[0][key] != expected[key] for key in
                                  ("machine", "device", "inventory", "device_fingerprints", "execution",
                                   "window", "slots", "target", "engine", "artifacts", "job")):
                raise Refusal(409, "stale_qualification", stale)
            # Only rechecking a submitted placement needs the resident curves.
            if "placement_cost" in expected:
                record = recipes[expected["recipe"]]
                choices[0]["host_costs"] = [choices[0]["cost"]]
                if record["receipt"]["policy"]["compute"]:
                    choices[0]["host_costs"].append(_serving_cost(record, context, concurrency, competitor=True))
            return choices
        # The scope binds this ID to one target across every approved recipe.
        native = next(iter(recipes.values()))["manifest"]["target"]["native_window"]
        if context > native:
            raise Refusal(409, "context_capacity", "requested context exceeds the native limit",
                          native_context=native, max_context=max_context)
        if max_context == 0 and allowed is not None:
            raise Refusal(409, "model_not_loaded", "qualify an allowed card for this model",
                          max_context=0, available=0)
        if max_context < context or max_slots < concurrency:
            raise Refusal(409, "no_qualified_recipe", "approve a launchable recipe covering this context and occupancy",
                          max_context=max_context, available=max_slots)
        if turn and choices:
            choices = [route for route in choices if turn.fits(route["cost"])]
            if not choices:
                raise Refusal(422, "unsupported_feature",
                              "qualify this combination of chat features on an eligible device")
        if not choices:
            raise Refusal(409, "model_not_loaded",
                          "no current approved placement, refresh the execution probes or qualify an allowed card",
                          max_context=max_context, available=0)

        if preview and turn:
            enabled = []
            for route in choices:
                if not route["availability"]["enabled"] or (route["machine"], route["device"]) in occupied:
                    continue
                record = recipes[route["recipe"]]
                route["placement_cost"] = _placement_cost(route, record, turn)
                # Even zero wait and zero preparation cannot beat the
                # resident if every measured service interval starts later.
                if finish_by is not None and all(r["low_us"] > finish_by for r in route["placement_cost"]["rows"]):
                    continue
                sidecar = _grid_launch(record)["sidecar"]
                route["preview_files"] = {name: sidecar["source"] if name == ".myce-source.tar" else sidecar["files"][name]
                                          for name in route["artifacts"]}
                enabled.append(route)
            if enabled:
                preview(enabled)
            if finish_by is not None:
                choices = enabled

        ranked = {}
        for route in _cold_order(choices, turn, concurrency):
            ranked.setdefault((route["machine"], route["device"]), route)
        return list(ranked.values())

    def stage_serving_artifacts(self, route, artifacts):
        """Stage a trusted selection using local paths keyed by artifact SHA-256."""
        job = deepcopy(route["job"])
        pins = route["artifacts"]
        if not self.approved(route):
            raise Refusal(409, "stale_qualification", "qualification changed, select an approved route again")
        for name, sha in pins.items():
            if sha not in artifacts:
                raise ValueError(f"missing local qualified artifact {name} ({sha})")
        job["files"] = {}
        for name, sha in pins.items():
            ref = self.client.upload_file(artifacts[sha], project=job["project"], class_="interactive",
                                          expected_sha256=sha)
            _match(f"{name}.sha256", ref["sha256"], sha)
            job["files"][name] = ref
            # A single shard can take minutes. Recheck before touching the next one.
            if not self.approved(route):
                raise Refusal(409, "stale_qualification", "qualification changed during staging")
        return job

    def slot_plan(self, scope, model, classes, window, draft_method):
        """Preview one whole, approved engine per lender on a single snapshot."""
        _positive({"window": window}, "window")
        machines = self.client.status(sections="machines")["machines"]
        generation, recipes = self._eligible(scope, model, classes, machines)
        available = {m["id"]: m for m in machines if m.get("lending") and not m.get("disabled")}
        choices = {}
        for recipe, record in sorted(recipes.items()):
            launch = _grid_launch(record)
            machine = launch["allocation"]["machine"]
            device, = launch["allocation"]["devices"]
            worker = available.get(machine)
            if not worker or (worker.get("devices_off") or {}).get(device):
                continue
            report = record["report"]
            candidate = next(c for c in record["manifest"]["candidates"] if digest(c) == report["candidate"])
            if candidate["window"] != window or (candidate["draft"] or {}).get("method") != draft_method:
                continue
            if not _bounded_slots(candidate):
                continue
            sample = worker.get("sample") or {}
            limits = report["limits"]
            room = pool_room(sample)
            if sample.get("free_cpus", 0) < limits["cores"]:
                continue
            if room.get("ram", 0) < limits.get("combined_bytes", limits.get("host_bytes")):
                continue
            if room.get(device, 0) < limits.get("device_bytes", 0):
                continue
            if machine not in choices or candidate["slots"] > choices[machine]["slots"]:
                choices[machine] = dict(recipe=recipe, device=device, slots=candidate["slots"], limits=limits)
        return generation, choices


if __name__ == "__main__":
    from .qualification_run import main
    main()
