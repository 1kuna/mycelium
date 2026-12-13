"""Private serving records. Only the operator imports evidence and approves recipes.

A manifest enumerates concrete candidates (the expanded grid). Version 1 uses
the reference GGUF itself, plus an optional separately pinned draft. All units
are integers. Durations use microseconds, memory and file sizes use bytes.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re

from .checkpoint import _atomic_local
from .gguf import check_shards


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
    check_shards(names, source["quantization"])


def _candidate(candidate, target, drafts):
    _fields(candidate, "target weights provenance engine draft kv_k kv_v batch microbatch "
                       "cores threads offload cards slots window flags")
    if candidate["target"] != digest(target) or candidate["weights"] != digest(target["reference"]):
        raise ValueError("candidate must use the pinned reference")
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
    _fields(manifest, "schema target draft_sources candidates suite policy workloads")
    _positive(manifest, "schema")
    if manifest["schema"] != 1:
        raise ValueError("unknown manifest schema")
    target = manifest["target"]
    _fields(target, "model native_window reference tokenizer template adapters processors")
    _strings(target, "model")
    _positive(target, "native_window")
    _source(target["reference"])
    _sha(target["tokenizer"])
    _sha(target["template"])
    for key in ("adapters", "processors"):
        if not isinstance(target[key], list):
            raise ValueError(f"expected ordered {key}")
        for item in target[key]:
            _sha(item)
    _sha(manifest["suite"])
    _sha(manifest["policy"])
    for key in ("draft_sources", "candidates", "workloads"):
        if not isinstance(manifest[key], list):
            raise ValueError(f"expected list of {key}")
    drafts = set()
    for source in manifest["draft_sources"]:
        _source(source)
        drafts.add(digest(source))
    workloads = manifest["workloads"]
    if (not workloads or any(not isinstance(w, str) or not w for w in workloads)
            or len(set(workloads)) != len(workloads) or not manifest["candidates"]):
        raise ValueError("expected workload grid and candidates")
    for candidate in manifest["candidates"]:
        _candidate(candidate, target, drafts)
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
    if not cells and not failures:
        raise ValueError("expected measurements or failure evidence")
    if passed and cells.keys() != set(manifest["workloads"]):
        raise ValueError("incomplete workload grid")
    for samples in cells.values():
        if not isinstance(samples, list) or len(samples) < (3 if passed else 1):
            raise ValueError("insufficient samples")
        for sample in samples:
            _metrics(sample)
            _positive(sample, "sequences prompt_tokens output_tokens prefill_us decode_us elapsed_us")
            if (sample["sequences"] > candidate["slots"]
                    or sample["prompt_tokens"] + sample["output_tokens"] > candidate["window"]):
                raise ValueError("sample exceeds candidate capacity")
    _metrics(report["limits"])


def _metrics(row):
    if not isinstance(row, dict) or not row or any(type(v) is not int or v < 0 for v in row.values()):
        raise ValueError("expected nonnegative integer measurements")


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
        return self._load()["generation"]

    def record(self, manifest, hardware, job_id, data, *, measurement=None):
        """Import accepted report.json bytes. Historical observations cannot pass.

        The operator supplies a compact summary for reports predating the bound
        schema. A passing report must itself contain every binding and sample.
        """
        manifest = parse_manifest(_canonical(manifest))
        hardware = _parse(_canonical(hardware))
        _execution(hardware)
        data = bytes(data)
        job = self.client.get(job_id)
        ref = (job.get("output_refs") or {}).get("report.json")
        if (job["id"] != job_id or job["state"] != "succeeded" or job["exit_code"] != 0
                or not job.get("release_confirmed") or job["spec"]["class"] != "eval"
                or not ref or ref["size_bytes"] != len(data)
                or ref["sha256"] != hashlib.sha256(data).hexdigest()):
            raise ValueError("expected a released, accepted eval result")
        if measurement is None:
            report = _parse(data)
        else:
            report = _parse(_canonical(measurement))
            if report["disposition"] != "measured":
                raise ValueError("historical evidence is measurement only")
        _validate_report(report, manifest, hardware)
        receipt = dict(job=job_id, attempt=job["attempt"], project=job["spec"]["project"],
                       finished_at=job["finished_at"], sha256=ref["sha256"], size_bytes=len(data))
        _positive(receipt, "attempt")
        _strings(receipt, "job project finished_at")
        record = dict(manifest=manifest, execution=hardware, report=report, receipt=receipt)
        recipe = digest(record)
        trial = digest([report["candidate"], report["execution"], manifest["suite"], report["trial"]])
        target = manifest["target"]
        identity = digest(target)
        with self._writer():
            index = self._load()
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
            index["trials"][trial] = recipe
            index["generation"] += 1
            self._save(index)
        return recipe

    def read(self, recipe):
        record = _parse((self.root / (_sha(recipe) + ".record")).read_bytes())
        if digest(record) != recipe:
            raise ValueError("qualification record digest mismatch")
        return record

    def approve(self, scope, recipe, generation):
        if not isinstance(scope, str) or not scope.strip():
            raise ValueError("expected authorization scope")
        with self._writer():
            index = self._load()
            if type(generation) is not int or generation != index["generation"]:
                raise ValueError("stale qualification generation")
            if recipe in index["revoked"] or recipe not in index["trials"].values():
                raise ValueError("revoked or uncommitted recipe")
            record = self.read(recipe)
            target = record["manifest"]["target"]
            if (record["report"]["disposition"] != "pass"
                    or index["targets"][target["model"]] != digest(target)):
                raise ValueError("expected passing recipe for bound target")
            recipes = index["active"].setdefault(scope, {}).setdefault(target["model"], [])
            if recipe not in recipes:
                recipes.append(recipe)
                index["generation"] += 1
                self._save(index)

    def revoke(self, recipe):
        """Withdrawal wins in either writer order and survives all later approvals."""
        with self._writer():
            index = self._load()
            if _sha(recipe) in index["revoked"]:
                return
            for models in index["active"].values():
                for recipes in models.values():
                    if recipe in recipes:
                        recipes.remove(recipe)
            index["revoked"].append(recipe)
            index["generation"] += 1
            self._save(index)

    def active(self, scope, model):
        """Read one snapshot. Recheck its generation before publishing a route."""
        index = self._load()
        recipes = index["active"].get(scope, {}).get(model, [])
        return index["generation"], {recipe: self.read(recipe) for recipe in recipes}
