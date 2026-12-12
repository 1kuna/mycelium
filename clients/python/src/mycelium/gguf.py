"""Resolve a pinned, public GGUF and size a batch against live worker memory."""
import asyncio
from dataclasses import dataclass
import json
import math
import re

from aiohttp import ClientError, ClientSession, ClientTimeout


class Refusal(Exception):
    def __init__(self, status, code, message, **details):
        super().__init__(message)
        self.status = status
        self.details = {"code": code, "available": 0, **details}


_REPO = re.compile(r"(?:https://huggingface\.co/)?((?:Qwen|ggml-org|HuggingFaceTB)/[A-Za-z0-9][\w.-]{0,95})/?",
                   re.ASCII)
_QUANT = r"(?:I?Q[1-8](?:_[A-Z0-9]+)*|BF16|FP?16|F32)"
_WEIGHT = re.compile(
    rf"(?P<base>[a-z0-9][a-z0-9_.-]*[-.](?P<quant>{_QUANT}))"
    r"(?:-(?P<index>\d{5})-of-(?P<count>\d{5}))?\.gguf", re.ASCII | re.IGNORECASE)
MAX_SLOTS = 64
TARGETS = [
    {"os": "darwin", "arch": "arm64", "platform": "metal"},
    {"os": "linux", "arch": "arm64", "platform": "cuda"},
    {"os": "linux", "arch": "amd64", "platform": "xpu"},
]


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
            return self.select(json.loads(data))
        except (ClientError, asyncio.TimeoutError, OSError, ValueError, RecursionError) as exc:
            raise Refusal(503, "hub_unavailable", "could not read the pinned model metadata") from exc

    def select(self, info):
        if (not isinstance(info, dict) or info.get("id") != self.repo or info.get("sha") != self.revision
                or info.get("private") is not False or info.get("gated") or info.get("disabled")
                or not isinstance(info.get("siblings"), list)):
            raise Refusal(422, "revision_mismatch", "the Hub did not confirm that public repository and commit")
        gguf = info.get("gguf")
        limit = gguf.get("context_length") if isinstance(gguf, dict) else None
        if type(limit) is not int or limit <= 0:
            raise Refusal(422, "unsupported_model", "use a GGUF repository with a native context length")
        if self.context > limit:
            raise Refusal(409, "context_capacity", "requested context exceeds the native limit", max_context=limit)

        groups = {}
        for item in info["siblings"]:
            name = item.get("rfilename") if isinstance(item, dict) else None
            if not isinstance(name, str) or name.lower().startswith(("mtp-", "mmproj-", "imatrix-")):
                continue
            match = _WEIGHT.fullmatch(name)
            if match:
                groups.setdefault(match["base"], []).append((match, item))
        quants = sorted({parts[0][0]["quant"].upper() for parts in groups.values()})
        selected = [parts for parts in groups.values()
                    if self.quantization is None or parts[0][0]["quant"].upper() == self.quantization]
        if len(selected) != 1:
            raise Refusal(422, "quantization_required", "select one unambiguous GGUF quantization",
                          quantizations=quants)
        parts = sorted(selected[0], key=lambda part: part[1]["rfilename"])
        files = []
        for index, (match, item) in enumerate(parts, 1):
            if int(match["count"] or 1) != len(parts) or int(match["index"] or 1) != index:
                raise Refusal(422, "incomplete_weights", "expected a complete set of GGUF shards")
            lfs = item.get("lfs")
            if (not isinstance(lfs, dict) or type(lfs.get("size")) is not int or lfs["size"] <= 0
                    or lfs["size"] != item.get("size") or not isinstance(lfs.get("sha256"), str)
                    or not re.fullmatch("[0-9a-f]{64}", lfs["sha256"])):
                raise Refusal(422, "unverified_weights", "every GGUF shard needs a size and SHA-256")
            files.append(item["rfilename"])
        return {"repo": self.repo, "revision": self.revision, "files": files}


def memory(machines, targets):
    for machine in machines:
        if not machine.get("fresh") or machine.get("disabled") or not machine.get("lending"):
            continue
        kind = machine["inventory"]["kind"]
        platforms = {t["platform"] for t in targets if t["os"] == kind["os"] and t["arch"] == kind["arch"]}
        off = machine.get("devices_off") or {}
        usable = {d["id"] for d in machine["inventory"].get("devices", [])
                  if d["platform"] in platforms and not off.get(d["id"]) and not d.get("fault")}
        if not usable:
            continue
        pools = {p["pool"]: max(0, p["free_bytes"] - p.get("reserve_bytes", 0)) // (1 << 20)
                 for p in machine["sample"]["pools"]}
        ram = pools.get("ram", 0)
        if kind["memory_layout"] == "unified":
            yield ram, None
        else:
            yield ram, [pools.get(name, 0) for name in usable]


def plan(profile, machines, targets, slots):
    """Pick a common batch size. Only the queue can commit actual grants."""
    free = list(memory(machines, targets))
    # Try the widest batch first. A narrower one can also reach smaller devices.
    best = None
    capacity = 0
    for width, device, host in reversed(profile):
        copies = math.ceil(slots / width)
        fits = 0
        for ram, cards in free:
            if cards is None:
                fits += ram // (device + host)
            else:
                fits += min(ram // host, sum(card // device for card in cards))
        if fits >= copies:
            return width, device, host
        if fits * width > capacity:
            capacity = fits * width
            best = width, device, host
    # Even if the snapshot was full, let the planner decide and report why.
    return best or profile[0]
