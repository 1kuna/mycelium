"""Operator-side GGUF probes. Only timings and counts leave the runner."""
import asyncio
import base64
from dataclasses import replace
from hashlib import sha256
from http.client import HTTPConnection
from io import BytesIO
import json
import struct
from time import monotonic_ns

from .gguf import Model, Refusal
from .performance import prompt_bytes
from .qualification import _match, _parse, _positive, _slot_context, digest


BACKENDS = ("cuda", "metal", "xpu")
MEASURED_OPTIONS = ("top_p", "frequency_penalty", "presence_penalty", "logit_bias",
                    "tool_choice", "parallel_tool_calls", "stop")


class AnswerMismatch(ValueError):
    """A complete response disagreed with the sealed answer."""


def micros():
    return monotonic_ns() // 1000


def _identity(file, part, target):
    """Read the first GGUF v3 shard. Hash its metadata and payload in one pass."""
    sha = sha256()
    if not 0 < target["native_window"] < 2**32:
        raise ValueError("expected a GGUF uint32 context length")
    sizes = {0: 1, 1: 1, 2: 2, 3: 2, 4: 4, 5: 4, 6: 4, 7: 1, 10: 8, 11: 8, 12: 8}

    def read(n):
        # Bound the metadata reader, including length-prefixed strings and arrays.
        if n > min(part["size_bytes"], 256 << 20) - file.tell():
            raise ValueError("invalid or oversized GGUF metadata")
        data = file.read(n)
        if len(data) != n:
            raise ValueError("truncated GGUF metadata")
        sha.update(data)
        return data

    def number(n):
        return int.from_bytes(read(n), "little")

    if read(4) != b"GGUF" or number(4) != 3 or not number(8):
        raise ValueError("expected a GGUF v3 model")
    fields = {}
    architecture = template = None
    for _ in range(number(8)):
        key = read(number(8)).decode()
        if key in fields:
            raise ValueError("duplicate GGUF field")
        kind = number(4)
        fingerprint = sha256(struct.pack("<I", kind))
        if kind == 9:
            element, count = number(4), number(8)
            fingerprint.update(struct.pack("<IQ", element, count))
        else:
            element, count = kind, 1
        if element == 8:
            for _ in range(count):
                length = number(8)
                data = read(length)
                fingerprint.update(struct.pack("<Q", length))
                fingerprint.update(data)
                if kind == 8 and key == "general.architecture":
                    architecture = data.decode()
                if kind == 8 and key == "tokenizer.chat_template":
                    template = sha256(data).hexdigest()
        elif element in sizes:
            fingerprint.update(read(count * sizes[element]))
        else:
            raise ValueError("unsupported GGUF metadata type")
        fields[key] = fingerprint.hexdigest()
    for chunk in iter(lambda: file.read(1 << 20), b""):
        sha.update(chunk)
    _match("GGUF SHA-256", sha.hexdigest(), part["sha256"])
    _match("GGUF size", file.tell(), part["size_bytes"])
    if not architecture or "tokenizer.ggml.tokens" not in fields:
        raise ValueError("missing GGUF architecture or vocabulary")
    tokens = {k: v for k, v in fields.items() if k.startswith("tokenizer.") and k != "tokenizer.chat_template"}
    _match("GGUF tokenizer", digest(tokens), target["tokenizer"])
    _match("GGUF template", template, target["template"])
    context = sha256(struct.pack("<II", 4, target["native_window"])).hexdigest()
    _match("GGUF native context", fields.get(architecture + ".context_length"), context)
    return {k: v for k, v in fields.items() if k.startswith(architecture + ".") or k in (
        "general.architecture", "general.name", "general.basename", "general.finetune", "general.size_label")}


def verify_encodings(manifest, artifacts):
    """Only the operator contacts the publisher, before staging an alternate encoding."""
    target = manifest["target"]
    reference = target["reference"]
    try:
        model = Model("target", reference["repo"], reference["revision"], target["native_window"])
        info = asyncio.run(model.revision_info())
        sources = [reference, *manifest["weight_sources"]]
        for source in sources:
            selected = replace(model, quantization=source["quantization"]).pins(info)
            _match("publisher file manifest", selected, source)
    except Refusal as exc:
        raise ValueError(f"cannot verify publisher encodings: {exc}") from exc
    card = info.get("cardData")
    origin = card.get("base_model") if isinstance(card, dict) else None
    if isinstance(origin, list) and len(origin) == 1:
        origin, = origin
    if not isinstance(origin, str) or not origin.strip():
        raise ValueError("expected one published base model for all encodings")
    identity = None
    for source in sources:
        part = source["files"][0]
        with open(artifacts[part["sha256"]], "rb") as file:
            current = _identity(file, part, target)
        if identity is not None:
            _match("GGUF model architecture", current, identity)
        identity = current
    return origin


class VisionUnavailable(ValueError):
    """The operator or gateway cannot inspect image inputs on this host."""


def image_decoder():
    try:
        from PIL import Image
    except (ImportError, OSError):
        raise VisionUnavailable("install the vision extra on the gateway and qualification runner") from None
    return Image


def image_input(messages, *, references=None):
    """Inspect one inline still image. Never open a caller-supplied path or URL."""
    image = None
    for message in messages:
        if not isinstance(message, dict):
            raise ValueError("expected a chat message")
        parts = message.get("content")
        if not isinstance(parts, list):
            continue
        for part in parts:
            if not isinstance(part, dict):
                raise ValueError("expected a chat content part")
            if part.get("type") == "text" and isinstance(part.get("text"), str):
                continue
            value = part.get("image_url")
            if (image or message.get("role") != "user" or part.get("type") != "image_url"
                    or part.keys() != {"type", "image_url"} or not isinstance(value, dict)
                    or value.keys() != {"url"} or not isinstance(value["url"], str)):
                raise ValueError("supply one inline PNG or JPEG in a user message")
            prefix, _, data = value["url"].partition(",")
            fmt = {"data:image/png;base64": "png", "data:image/jpeg;base64": "jpeg"}.get(prefix)
            if not fmt or not data:
                raise ValueError("supply PNG or JPEG as a base64 data URL")
            Image = image_decoder()
            try:
                with Image.open(BytesIO(base64.b64decode(data, validate=True)), formats=(fmt.upper(),)) as im:
                    if (getattr(im, "is_animated", False)
                            or (Image.MAX_IMAGE_PIXELS and im.width * im.height > Image.MAX_IMAGE_PIXELS)):
                        raise ValueError
                    pixels = im.width * im.height
                    if references is None:
                        im.verify()
                    else:
                        # Re-encoding a fixture does not make it independent.
                        references.add(sha256(im.convert("RGB").tobytes()).digest())
            except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
                raise ValueError("invalid inline PNG or JPEG") from None
            image = fmt, pixels
    return image


def _features(case, image_format=None):
    features = ["chat", "stream"]
    if image_format:
        features.append("image-" + image_format)
    if case.get("temperature"):
        features.append("sampling")
    if effort := case.get("reasoning_effort"):
        features.append("reasoning-" + effort)
    if case["finish"] == "tool_calls":
        features.append("tools")
    if case.get("response_format"):
        features.append("schema")
    features.extend(option for option in MEASURED_OPTIONS if option in case)
    return features


def _ocr_label(case):
    label = case.get("expected")
    if not isinstance(label, str) or not label.strip():
        raise ValueError("OCR requires reference text")
    return label.strip().casefold()


def _ocr_control(case, label):
    # Hold everything the engine sees constant except the pixels. This
    # also catches per-answer hints that don't spell out the literal label.
    messages, text = [], []
    for message in case["messages"]:
        content = message.get("content")
        if isinstance(content, list):
            text.extend(part["text"] for part in content if part["type"] == "text")
            content = [part if part["type"] == "text" else {"type": "image_url"} for part in content]
        elif isinstance(content, str):
            text.append(content)
        messages.append(dict(message, content=content))
    if label in "".join(text).casefold():
        raise ValueError("keep the OCR answer out of the prompt")
    return digest(dict(case, expected=None, messages=messages))


def check_suite(manifest, candidate, suite, policy, hardware, screening=None):
    if candidate["engine"]["adapter"] != "gguf-v1" or candidate["engine"]["source"] != "llama.cpp":
        raise ValueError("unsupported engine adapter")
    if (hardware["backend"] not in BACKENDS
            or not hardware["driver"] or candidate["cards"] != 1 or candidate["offload"] != "all"):
        raise ValueError("unsupported device, width or offload")
    _match("suite", digest(suite), manifest["suite"])
    _match("policy", digest(policy), manifest["policy"])
    grid = manifest["workloads"]
    if suite.keys() != grid.keys():
        raise ValueError("reference suite differs from grid")
    if bool(manifest["target"]["processors"]) != any("image_format" in b for b in grid.values()):
        raise ValueError("a vision projector requires measured OCR coverage")
    # The operator's private plan includes all screening examples, even
    # failures. The immutable policy keeps only the digest of that set.
    screened, pilot_images, pilot_labels = set(), set(), set()
    if screening is not None or "screening" in policy or manifest["target"]["processors"]:
        if not isinstance(screening, list):
            raise ValueError("declare the screening cases used for tuning")
        _match("screening", digest(screening), policy.get("screening"))
        for pilot in screening:
            screened.add(digest(pilot["messages"]))
            if image_input(pilot["messages"], references=pilot_images):
                pilot_labels.add(_ocr_label(pilot))
    positions = set()
    for name, cases in suite.items():
        bucket = grid[name]
        context = bucket["prompt_tokens"] + bucket["output_tokens"]
        if context > candidate["window"]:
            raise ValueError("workload exceeds context")
        width = policy["replicas"] * candidate["slots"]
        if len({tuple(_features(c)) for c in cases}) != 1:
            raise ValueError("use one feature set per workload")
        if len({digest(c["messages"]) for c in cases}) != len(cases) or len(cases) < width:
            raise ValueError("independent reference prompts required for simultaneous requests")
        labels = set()
        images, controls = set(), set()
        for case in cases:
            if screened and digest(case["messages"]) in screened:
                raise ValueError("qualification prompts must be held out from screening")
            image = image_input(case["messages"], references=images)
            if image or "image_format" in bucket:
                if image != (bucket.get("image_format"), bucket.get("image_pixels")):
                    raise ValueError("image differs from the declared workload")
                label = _ocr_label(case)
                if (case["finish"] != "stop" or case.get("retrieval") or case.get("response_format")
                        or case.get("tools") or case.get("logit_bias")):
                    raise ValueError("OCR requires independent reference text and a natural stop")
                controls.add(_ocr_control(case, label))
                labels.add(label)
            if case["finish"] not in ("stop", "length", "tool_calls"):
                raise ValueError("unknown stop condition")
            if case["finish"] == "tool_calls":
                if not case.get("tools") or not case["expected"]["name"] or not isinstance(case["expected"]["arguments"], dict):
                    raise ValueError("missing reference tool call")
            elif not case["expected"]:
                raise ValueError("missing reference answer")
            position = case.get("retrieval")
            if "min_output_tokens" in bucket:
                effort = case.get("reasoning_effort")
                if (position or case["finish"] == "length" or not isinstance(effort, str)
                        or not effort.strip() or effort == "none"):
                    raise ValueError("variable output requires a reasoning case with a natural stop")
            if position:
                if context != candidate["window"] or 8 * bucket["prompt_tokens"] < 7 * candidate["window"]:
                    raise ValueError("retrieval must reach the window boundary")
                # Verify the needle's location in the actual submitted question.
                question = case["messages"][-1]["content"]
                needle = case["expected"]
                if not isinstance(needle, str) or question.count(needle) != 1:
                    raise ValueError("missing or ambiguous retrieval needle")
                fraction = question.index(needle) / len(question)
                if abs(fraction - {"start": 0, "middle": .5, "end": 1}[position]) > .15:
                    raise ValueError("misplaced retrieval needle")
                positions.add(position)
        if "image_format" in bucket and min(len(labels), len(images)) < max(2, len(cases)):
            raise ValueError("OCR requires distinct images and reference text")
        if labels & pilot_labels or images & pilot_images:
            raise ValueError("OCR images and answers must be held out from screening")
        if len(controls) > 1:
            raise ValueError("only the OCR image may vary between requests in one workload")
    if positions != {"start", "middle", "end"}:
        raise ValueError("missing boundary retrieval coverage")


def check_counts(bucket, row):
    limit = bucket["output_tokens"]
    if (type(row["prompt_tokens"]) is not int or row["prompt_tokens"] != bucket["prompt_tokens"]
            or type(row["output_tokens"]) is not int
            or not bucket.get("min_output_tokens", limit) <= row["output_tokens"] <= limit):
        raise ValueError("context count differs from declared workload")
    images = [f for f in row.get("features", []) if f.startswith("image-")]
    if "image_format" in bucket:
        if (images != ["image-" + bucket["image_format"]]
                or type(row.get("image_pixels")) is not int or row["image_pixels"] != bucket["image_pixels"]
                or type(row.get("rendered_tokens")) is not int or row["rendered_tokens"] != row["prompt_tokens"]):
            raise ValueError("missing or mismatched image count evidence")
    elif images or "image_pixels" in row:
        raise ValueError("unexpected image evidence")


def check_phases(row):
    _positive(row, "first_us elapsed_us prefill_us decode_us")
    # A buffered first event can arrive after decode has already begun.
    if (not row["prefill_us"] <= row["first_us"] <= row["elapsed_us"]
            or row["prefill_us"] + row["decode_us"] > row["elapsed_us"]):
        raise ValueError("engine phase exceeds observed stream interval")


class Engine:
    def __init__(self, port, key, model, candidate, timeout):
        self.port, self.model, self.timeout = port, model, timeout
        self.headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        models = self._probe("/v1/models")["data"]
        props = self._probe("/props")
        capacity = _slot_context(candidate)
        if (len(models) != 1 or models[0]["id"] != model
                or models[0]["meta"]["n_ctx"] != capacity
                or models[0]["meta"]["n_ctx_train"] < capacity
                or props["total_slots"] != candidate["slots"]):
            raise ValueError("wrong model, window or parallelism")
        self.draft = candidate["draft"] is not None

    def _probe(self, path, body=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)
        try:
            conn.request("GET" if body is None else "POST", path, body, self.headers)
            response = conn.getresponse()
            if response.status != 200:
                raise ValueError("engine probe failed")
            return _parse(response.read())
        finally:
            conn.close()

    def generate(self, case, bucket, first_token):
        request = dict(model=self.model, seed=42, temperature=0, stream=True,
                       stream_options={"include_usage": True}, cache_prompt=False,
                       messages=case["messages"], max_tokens=bucket["output_tokens"])
        for option in ("tools", "response_format", "reasoning_effort", "temperature", "seed", *MEASURED_OPTIONS):
            if option in case:
                request[option] = case[option]
        body = json.dumps(request).encode()
        conn = HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)
        text, arguments, name = [], [], []
        first = finish = usage = timings = None
        reasoning = False
        start = micros()
        image_format = bucket.get("image_format")
        if image_format:
            count = self._probe("/v1/chat/completions/input_tokens", body)
            rendered = count.get("input_tokens")
            if (count.get("object") != "response.input_tokens" or type(rendered) is not int
                    or rendered != bucket["prompt_tokens"]):
                raise ValueError("native image count differs from the declared workload")
        try:
            conn.request("POST", "/v1/chat/completions", body, self.headers)
            response = conn.getresponse()
            if response.status != 200:
                raise ValueError("generation failed")
            for line in response:
                # llama.cpp sends SSE comments during long prefill.
                if line.startswith(b":") or not line.strip():
                    continue
                if line.strip() == b"data: [DONE]":
                    break
                if not line.startswith(b"data:"):
                    raise ValueError("malformed stream")
                event = _parse(line[5:])
                if event.get("model") != self.model or event.get("error") or event.get("truncated"):
                    raise ValueError("wrong model or truncated stream")
                if event.get("usage"):
                    usage = event["usage"]
                if event.get("timings"):
                    timings = event["timings"]
                if not event["choices"]:
                    continue
                choice, = event["choices"]
                if finish is not None or choice["index"] != 0:
                    raise ValueError("unexpected choice after stop")
                finish = choice.get("finish_reason")
                delta = choice["delta"]
                reasoning |= bool(delta.get("reasoning_content"))
                if delta.get("content"):
                    text.append(delta["content"])
                for call in delta.get("tool_calls", []):
                    if call["index"] != 0:
                        raise ValueError("unexpected tool call")
                    function = call["function"]
                    name.append(function.get("name", ""))
                    arguments.append(function.get("arguments", ""))
                if first is None and (text or name or reasoning):
                    first = micros()
                    first_token.set()
            else:
                raise ValueError("incomplete stream")
            end = micros()
        finally:
            conn.close()
        if not first or not usage or not timings or finish != case["finish"]:
            raise ValueError("missing timing, output or expected stop")
        if case.get("reasoning_effort") == "none":
            if reasoning:
                raise ValueError("unexpected reasoning")
        elif case.get("reasoning_effort") and not reasoning:
            raise ValueError("missing reasoning")
        answer = "".join(text)
        if finish == "tool_calls":
            if answer:
                raise ValueError("unexpected text with tool call")
            answer = dict(name="".join(name), arguments=_parse("".join(arguments)))
        elif name:
            raise ValueError("unexpected tool call")
        elif "response_format" in case:
            answer = _parse(answer)
        if digest(answer) != digest(case["expected"]):
            raise AnswerMismatch("reference answer or tool arguments differ")
        row = dict(prompt_tokens=usage["prompt_tokens"], output_tokens=usage["completion_tokens"],
                   features=_features(case, image_format))
        if image_format:
            row.update(image_pixels=bucket["image_pixels"], rendered_tokens=rendered)
        check_counts(bucket, row)
        if (type(timings["prompt_n"]) is not int or timings["prompt_n"] != row["prompt_tokens"]
                or type(timings["predicted_n"]) is not int or timings["predicted_n"] != row["output_tokens"]
                or timings.get("cache_n", 0)):
            raise ValueError("context count or prompt reuse mismatch")
        draft, accepted = timings.get("draft_n", 0), timings.get("draft_n_accepted", 0)
        if bool(draft) != self.draft or not 0 <= accepted <= draft:
            raise ValueError("draft accounting mismatch")
        row.update(input_bytes=prompt_bytes(case),
                   start_us=start, first_us=first-start, elapsed_us=end-start,
                   prefill_us=round(timings["prompt_ms"] * 1000),
                   decode_us=round(timings["predicted_ms"] * 1000),
                   draft_tokens=draft, accepted_tokens=accepted)
        check_phases(row)
        return row
