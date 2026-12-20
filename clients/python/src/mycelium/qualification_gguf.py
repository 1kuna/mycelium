"""Operator-side GGUF probes. Only timings and counts leave the runner."""
from http.client import HTTPConnection
import json
from time import monotonic_ns

from .performance import prompt_bytes
from .qualification import _match, _parse, _positive, _slot_context, digest


BACKENDS = ("cuda", "metal", "xpu")
MEASURED_OPTIONS = ("top_p", "frequency_penalty", "presence_penalty", "logit_bias",
                    "tool_choice", "parallel_tool_calls", "stop")


def micros():
    return monotonic_ns() // 1000


def _features(case):
    features = ["chat", "stream"]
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


def check_suite(manifest, candidate, suite, policy, hardware):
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
        for case in cases:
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
    if positions != {"start", "middle", "end"}:
        raise ValueError("missing boundary retrieval coverage")


def check_counts(bucket, row):
    limit = bucket["output_tokens"]
    if (type(row["prompt_tokens"]) is not int or row["prompt_tokens"] != bucket["prompt_tokens"]
            or type(row["output_tokens"]) is not int
            or not bucket.get("min_output_tokens", limit) <= row["output_tokens"] <= limit):
        raise ValueError("context count differs from declared workload")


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
        models = self._get("/v1/models")["data"]
        props = self._get("/props")
        capacity = _slot_context(candidate)
        if (len(models) != 1 or models[0]["id"] != model
                or models[0]["meta"]["n_ctx"] != capacity
                or models[0]["meta"]["n_ctx_train"] < capacity
                or props["total_slots"] != candidate["slots"]):
            raise ValueError("wrong model, window or parallelism")
        self.draft = candidate["draft"] is not None

    def _get(self, path):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=self.timeout)
        try:
            conn.request("GET", path, headers=self.headers)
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
            raise ValueError("reference answer or tool arguments differ")
        row = dict(prompt_tokens=usage["prompt_tokens"], output_tokens=usage["completion_tokens"])
        check_counts(bucket, row)
        if (type(timings["prompt_n"]) is not int or timings["prompt_n"] != row["prompt_tokens"]
                or type(timings["predicted_n"]) is not int or timings["predicted_n"] != row["output_tokens"]
                or timings.get("cache_n", 0)):
            raise ValueError("context count or prompt reuse mismatch")
        draft, accepted = timings.get("draft_n", 0), timings.get("draft_n_accepted", 0)
        if bool(draft) != self.draft or not 0 <= accepted <= draft:
            raise ValueError("draft accounting mismatch")
        row.update(features=_features(case), input_bytes=prompt_bytes(case),
                   start_us=start, first_us=first-start, elapsed_us=end-start,
                   prefill_us=round(timings["prompt_ms"] * 1000),
                   decode_us=round(timings["predicted_ms"] * 1000),
                   draft_tokens=draft, accepted_tokens=accepted)
        check_phases(row)
        return row
