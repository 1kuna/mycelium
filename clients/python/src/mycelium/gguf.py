"""Resolve a pinned, public GGUF and size a batch against live worker memory."""
import asyncio
from dataclasses import dataclass
import json
import math
import re


class Refusal(Exception):
    def __init__(self, status, code, message, **details):
        super().__init__(message)
        self.status = status
        self.details = {"code": code, **details}


_REPO = re.compile(r"(?:https://huggingface\.co/)?((?:Qwen|ggml-org|HuggingFaceTB)/[A-Za-z0-9][\w.-]{0,95})/?",
                   re.ASCII)
_QUANT = r"(?:I?Q[1-8](?:_[A-Z0-9]+)*|BF16|FP?16|F32)"
_WEIGHT = re.compile(
    rf"(?P<base>[a-z0-9][a-z0-9_.-]*[-.](?P<quant>{_QUANT}))"
    r"(?:-(?P<index>\d{5})-of-(?P<count>\d{5}))?\.gguf", re.ASCII | re.IGNORECASE)
_PROJECTOR = re.compile(r"mmproj(?:[-_.][a-z0-9_.-]+)?\.gguf", re.ASCII | re.IGNORECASE)
MAX_SLOTS = 64
TARGETS = [
    {"os": "darwin", "arch": "arm64", "platform": "metal"},
    {"os": "linux", "arch": "arm64", "platform": "cuda"},
    {"os": "linux", "arch": "amd64", "platform": "xpu"},
]


def check_shards(names, quantization):
    """Require one complete GGUF in load order and return its unquantized name."""
    base = None
    for index, name in enumerate(names, 1):
        match = _WEIGHT.fullmatch(name)
        if (not match or match["quant"].upper() != quantization
                or (base is not None and match["base"] != base)
                or int(match["count"] or 1) != len(names) or int(match["index"] or 1) != index):
            raise ValueError("expected a complete set of GGUF shards")
        base = match["base"]
    if not names:
        raise ValueError("expected a complete set of GGUF shards")
    return base[:-(len(quantization) + 1)]


@dataclass(frozen=True)
class Model:
    model: str
    repo: str
    revision: str
    context: int
    quantization: str | None = None

    @classmethod
    def parse(cls, body):
        fields = {"model", "repo", "revision", "context", "quantization"}
        if (body.keys() - fields or any(type(body.get(k)) is not str for k in ("model", "repo", "revision"))
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", body["model"])):
            raise Refusal(400, "invalid_model", "supply an alias, repo, revision, context and optional quantization")
        repo = _REPO.fullmatch(body["repo"])
        if not repo or ".." in body["repo"] or not re.fullmatch("[0-9a-f]{40}", body["revision"]):
            raise Refusal(400, "invalid_source", "use an official Qwen, ggml-org or HuggingFaceTB repo and full commit")
        context = body.get("context")
        if type(context) is not int or not 256 <= context <= 1048576:
            raise Refusal(400, "invalid_context", "context must be an integer between 256 and 1048576")
        quant = body.get("quantization")
        if "quantization" in body:
            if type(quant) is not str or len(quant) > 24 or not re.fullmatch(_QUANT, quant, re.I | re.ASCII):
                raise Refusal(400, "invalid_quantization", "use a GGUF quantization such as Q4_K_M")
            quant = quant.upper()
        return cls(body["model"], repo[1], body["revision"], context, quant)

    async def resolve(self):
        return self.select(await self.revision_info())

    async def revision_info(self):
        from aiohttp import ClientError, ClientSession, ClientTimeout

        # Private manifests may pin other publishers. The public request
        # parser still enforces its own allowlist. The Hub origin is fixed.
        if (".." in self.repo or not re.fullmatch(r"[a-zA-Z0-9][\w.-]{0,95}/[a-zA-Z0-9][\w.-]{0,95}", self.repo, re.ASCII)
                or not re.fullmatch("[0-9a-f]{40}", self.revision)):
            raise Refusal(400, "invalid_source", "use a public owner/repository and full revision")
        url = f"https://huggingface.co/api/models/{self.repo}/revision/{self.revision}?blobs=true"
        try:
            async with ClientSession(timeout=ClientTimeout(total=30)) as session:
                async with session.get(url, allow_redirects=False) as reply:
                    if reply.status in (401, 403, 404):
                        raise Refusal(422, "revision_unavailable", "no public model at that revision")
                    if reply.status != 200:
                        raise Refusal(503, "hub_unavailable", "could not read the pinned model metadata")
                    data = bytearray()
                    async for chunk in reply.content.iter_chunked(65536):
                        data.extend(chunk)
                        if len(data) > 8 << 20:
                            raise Refusal(422, "unsupported_model", "model metadata exceeds 8 MiB")
            return json.loads(data)
        except (ClientError, asyncio.TimeoutError, OSError, ValueError, RecursionError) as exc:
            raise Refusal(503, "hub_unavailable", "could not read the pinned model metadata") from exc

    def select(self, info):
        source = self.pins(info, check_context=True)
        files = [p["name"] for p in source["files"]]
        projectors = [item for item in info["siblings"] if isinstance(item, dict)
                      and isinstance(item.get("rfilename"), str) and _PROJECTOR.fullmatch(item["rfilename"])]
        if projectors:
            # Prefer the projector with the same quantization, as llama.cpp
            # does for its Hub downloads. Otherwise prefer a common full-
            # precision variant, then use a stable name order.
            def rank(item):
                name = item["rfilename"].upper()
                same_quant = name.endswith("-" + source["quantization"] + ".GGUF")
                full_precision = name.endswith(("-F16.GGUF", "-FP16.GGUF", "-BF16.GGUF", "-F32.GGUF"))
                return not same_quant, not full_precision, name

            projector = min(projectors, key=rank)
            if not verified_file(projector):
                raise Refusal(422, "unverified_projector", "the GGUF projector needs a size and SHA-256")
            files.append(projector["rfilename"])
        return {"repo": self.repo, "revision": self.revision, "files": files}

    def pins(self, info, *, check_context=False):
        """Resolve publisher file identities independently of the Hub's estimated window."""
        if (not isinstance(info, dict) or info.get("id") != self.repo or info.get("sha") != self.revision
                or info.get("private") is not False or info.get("gated") or info.get("disabled")
                or not isinstance(info.get("siblings"), list)):
            raise Refusal(422, "revision_mismatch", "the Hub did not confirm that public repository and commit")
        if check_context:
            gguf = info.get("gguf")
            limit = gguf.get("context_length") if isinstance(gguf, dict) else None
            if type(limit) is not int or limit <= 0:
                raise Refusal(422, "unsupported_model", "use a GGUF repository with a native context length")
            if self.context > limit:
                raise Refusal(409, "context_capacity", "requested context exceeds the native limit", max_context=limit)
        groups = {}
        for item in info["siblings"]:
            name = item.get("rfilename") if isinstance(item, dict) else None
            if not isinstance(name, str) or (name.lower().startswith(("mtp-", "imatrix-")) or _PROJECTOR.fullmatch(name)):
                continue
            match = _WEIGHT.fullmatch(name)
            if match:
                groups.setdefault(match["base"], []).append((match, item))
        quants = sorted({parts[0][0]["quant"].upper() for parts in groups.values()})
        if not groups:
            raise Refusal(422, "unsupported_model", "no supported top-level GGUF weights")
        selected = [parts for parts in groups.values()
                    if self.quantization is None or parts[0][0]["quant"].upper() == self.quantization]
        if len(selected) != 1:
            raise Refusal(422, "quantization_required", "select one unambiguous GGUF quantization",
                          quantizations=quants)
        parts = sorted(selected[0], key=lambda part: part[1]["rfilename"])
        files = [item["rfilename"] for _, item in parts]
        try:
            check_shards(files, parts[0][0]["quant"].upper())
        except ValueError as exc:
            raise Refusal(422, "incomplete_weights", str(exc)) from exc
        for _, item in parts:
            if not verified_file(item):
                raise Refusal(422, "unverified_weights", "every GGUF shard needs a size and SHA-256")
        return dict(repo=self.repo, revision=self.revision, quantization=parts[0][0]["quant"].upper(),
                    files=[dict(name=item["rfilename"], size_bytes=item["lfs"]["size"],
                                sha256=item["lfs"]["sha256"]) for _, item in parts])


def verified_file(item):
    lfs = item.get("lfs")
    return (isinstance(lfs, dict) and type(lfs.get("size")) is int and lfs["size"] > 0
            and lfs["size"] == item.get("size") and isinstance(lfs.get("sha256"), str)
            and re.fullmatch("[0-9a-f]{64}", lfs["sha256"]) is not None)


def projector_args(snapshot):
    return next((["--mmproj", name] for name in snapshot["files"] if _PROJECTOR.fullmatch(name)), [])


def pool_room(sample):
    """Snapshot headroom in bytes. The queue also knows outstanding grants."""
    if sample.get("memory_stale"):
        return {}
    room = {}
    for pool in sample.get("pools") or []:
        name = pool["pool"]
        reserve = max(pool.get("reserve_bytes", 0), pool.get("interactive_reserve_bytes", 0))
        free = pool["free_bytes"] - reserve
        ceiling = pool.get("capacity_bytes", pool["free_bytes"]) - reserve
        if pool.get("slice_bytes"):
            ceiling = min(ceiling, pool["slice_bytes"])
        for attempt in sample.get("attempts") or []:
            used = (attempt.get("footprint") or {}).get(name, 0)
            peak = max(used, (attempt.get("high_water") or {}).get(name, 0))
            free -= peak - used
            ceiling -= peak
        room[name] = 0 if pool.get("pressure") else max(0, min(free, ceiling))
    return room


def memory(machines, targets):
    for machine in machines:
        if not machine.get("fresh") or machine.get("disabled") or not machine.get("lending"):
            continue
        kind = machine["inventory"]["kind"]
        platforms = {t["platform"] for t in targets if t["os"] == kind["os"] and t["arch"] == kind["arch"]}
        off = machine.get("devices_off") or {}
        usable = {d["id"] for d in machine["inventory"].get("devices") or []
                  if d["platform"] in platforms and not off.get(d["id"]) and not d.get("fault")}
        if "cpu" in platforms:
            room = pool_room(machine["sample"])
            if "ram" in room:
                yield room["ram"] // (1 << 20), None
        if not usable or machine["sample"].get("memory_stale"):
            continue
        pools = {name: size // (1 << 20) for name, size in pool_room(machine["sample"]).items()}
        ram = pools.get("ram", 0)
        if kind["memory_layout"] == "unified":
            yield ram, None
        else:
            yield ram, [pools.get(name, 0) for name in usable]


def capacity(batch, free):
    _, device, host = batch
    fits = 0
    for ram, cards in free:
        if cards is None:
            fits += ram // (device + host)
        else:
            fits += min(ram // host, sum(card // device for card in cards))
    return fits


def measured(job):
    """Read the current attempt only. A missing device reading is not zero."""
    for attempt in job.get("memory_attempts") or []:
        if attempt["attempt"] != job["attempt"]:
            continue
        pools = (attempt.get("memory_peak") or {}).get("pools_gb") or {}
        expected = (attempt.get("memory_envelope") or {}).get("pools") or {}
        if not expected or "ram" not in pools or not expected.keys() <= pools.keys():
            break
        if any(value <= 0 or not math.isfinite(value) for value in pools.values()):
            break
        return {name: math.ceil(gib * 1024) for name, gib in pools.items()}
    raise Refusal(409, "memory_unmeasured", "waiting for a measured peak for the current attempt")


def project(batch, previous, peak):
    """Scale from the observed high water, keeping the loader's estimate as a floor."""
    width, device, host = batch
    _, last_device, last_host = previous
    if width not in (previous[0], previous[0] + 1):
        raise ValueError("measure each intermediate batch width")
    if len(peak) == 1:
        total = math.ceil(peak["ram"] * (device + host) / (last_device + last_host))
        return width, device, max(host, peak["ram"] - device, total - device)
    card = max(value for name, value in peak.items() if name != "ram")
    return (width, max(device, card, math.ceil(card * device / last_device)),
            max(host, peak["ram"], math.ceil(peak["ram"] * host / last_host)))


def plan(profile, machines, targets):
    """Select the widest complete engine that fits a single lender."""
    free = list(memory(machines, targets))
    return next((row for row in reversed(profile) if capacity(row, free)), profile[0])
