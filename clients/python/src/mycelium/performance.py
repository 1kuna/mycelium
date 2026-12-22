"""Private serving measurements and offline, paired forecast replay."""
from collections import defaultdict
from dataclasses import dataclass, replace
import json
from math import ceil, inf
from statistics import median


def prompt_bytes(body):
    """Comparable input size before the selected engine can render a turn."""
    prompt = {key: body[key] for key in ("messages", "tools", "response_format") if body.get(key)}
    return len(json.dumps(prompt, ensure_ascii=False, separators=(",", ":")).encode())


def _bracket(sizes, requested):
    """Clamp to tested lengths and weight the adjacent longer measurement."""
    lower = max((size for size in sizes if size <= requested), default=min(sizes))
    upper = min((size for size in sizes if size >= requested), default=max(sizes))
    weight = (requested - lower) / (upper - lower) if upper > lower else 0
    return lower, upper, weight


@dataclass(frozen=True)
class TurnProfile:
    """Ephemeral scheduling inputs. The relay enforces the exact token budget."""

    features: frozenset[str]
    input_bytes: int
    output_limit: int | None
    expected_tokens: float | None = None
    image_pixels: int = 0

    def with_history(self, model, lengths):
        bucket = model, self.features, self.input_bytes.bit_length()
        if bucket in lengths:
            total, count = lengths[bucket]
            return bucket, replace(self, expected_tokens=total / count)
        return bucket, self

    def matches(self, point):
        pixels = point.get("image_pixels", point.get("max_image_pixels", 0))
        return self.features.issubset(point["features"]) and self.image_pixels <= pixels

    def fits(self, cost):
        return any(self.matches(p) for p in cost["warm"])

    def timing(self, cost, occupancy):
        # Older records only have token counts. Use the byte estimate for
        # comparing speeds, never to qualify or admit the request.
        curves = defaultdict(list)
        prefill = {}
        for point in cost["warm"]:
            if point["occupancy"] != occupancy:
                continue
            size = point.get("input_bytes", 4 * point["prompt_tokens"])
            if self.matches(point):
                curves[frozenset(point["features"])].append((size, point))
            if "prefill_us" in point:
                prefill[size] = max(prefill.get(size, 0), point["prefill_us"])
        # Prefer comparable probes on both sides of the request. An
        # intervening schema or tool case can have a very different reply.
        # Keep mixed neighbors when no single feature set spans the turn.
        spanning = {features for features, rows in curves.items()
                    if any(n <= self.input_bytes for n, _ in rows) and any(n >= self.input_bytes for n, _ in rows)}
        fewest = min(map(len, spanning), default=None)
        samples = defaultdict(list)
        for features, rows in curves.items():
            if spanning and (features not in spanning or len(features) != fewest):
                continue
            for size, point in rows:
                samples[size].append(point)
        lower, upper, weight = _bracket(samples, self.input_bytes)
        left, features = self._at_length(samples[lower])
        if self.input_bytes > upper and max(prefill, default=0) > upper and all("prefill_us" in p for p in samples[upper]):
            # A tool or reasoning probe may only cover short prompts. Keep
            # its decode and transport costs, adding only the extra prefill
            # measured on this engine at the same occupancy and shared load.
            start = median(p["prefill_us"] for p in samples[upper] if frozenset(p["features"]) in features)
            prefill[upper] = start
            lo, hi, fraction = _bracket(prefill, self.input_bytes)
            extra = max(0, prefill[lo] + fraction * (prefill[hi] - prefill[lo]) - start)
            return {key: value + extra if key.endswith("_us") else value for key, value in left.items()}
        if lower == upper:
            return left
        right, other = self._at_length(samples[upper])
        if features != other:
            # A cost difference may be due to features rather than length.
            return {key: max(left[key], right[key]) for key in left}
        return {key: left[key] + weight * (right[key] - left[key]) for key in left}

    def _at_length(self, points):
        fewest = min(len(p["features"]) for p in points)
        matched = [p for p in points if len(p["features"]) == fewest]
        features = {frozenset(p["features"]) for p in matched}
        if self.output_limit is None and self.expected_tokens is None:
            timing = {key: median(p[key] for p in matched) for key in ("low_us", "high_us", "first_us")}
            if "median_us" in matched[0]:
                timing.update(median_us=median(p["median_us"] for p in matched),
                              tokens=median(p["output_tokens"] for p in matched))
            return timing, features
        output = self.expected_tokens or median(p["output_tokens"] for p in matched)
        if self.output_limit is not None:
            output = min(self.output_limit, output)
        point = min(matched, key=lambda p: (abs(p["output_tokens"] - output), -p["output_tokens"]))
        # Account for a short requested reply even on a long prompt.
        adjustment = point["decode_us"] * (output / point["output_tokens"] - 1)
        timing = dict(first_us=point["first_us"], low_us=max(point["first_us"], point["low_us"] + adjustment),
                      high_us=max(point["first_us"], point["high_us"] + adjustment))
        if "median_us" in point:
            timing.update(median_us=max(point["first_us"], point["median_us"] + adjustment), tokens=output)
        return timing, features


def earliest_finish(timings, preferred=None):
    """Among overlapping finishes prefer the earliest first token, then affinity."""
    earliest = min(p["high_us"] for p in timings.values())
    tied = (key for key, point in timings.items() if point["low_us"] <= earliest)
    return min(tied, key=lambda key: (timings[key]["first_us"], key != preferred))


class EngineBacklog:
    """Project one measured time bound until the next slot opens on an engine."""

    def __init__(self, cost, slots, active, bound):
        self.cost, self.slots, self.bound = cost, slots, bound
        self.ready_us = 0
        # The queue clock advances only while every slot is occupied.
        # Express remaining work in microseconds at that measured rate.
        self.remaining = []
        for turn, elapsed in active:
            timing = turn.timing(cost, len(active))
            # An overdue turn still occupies a slot but has no known end.
            if elapsed >= timing["high_us"]:
                self.remaining.append(inf)
            else:
                left = max(0, timing[bound] - elapsed)
                if len(active) < slots:
                    left *= turn.timing(cost, slots)[bound] / timing[bound]
                self.remaining.append(left)
        self._advance()

    def _advance(self):
        if len(self.remaining) == self.slots:
            step = min(self.remaining)
            self.ready_us += step
            self.remaining = [end - step for end in self.remaining if end > step]

    def queue(self, turn):
        self.remaining.append(turn.timing(self.cost, self.slots)[self.bound])
        self._advance()

    def estimate(self, turn):
        timing = turn.timing(self.cost, len(self.remaining) + 1)
        return self.ready_us + timing[self.bound], self.ready_us + timing["first_us"]


def _distribution(values):
    return dict(count=len(values), median=round(median(values)), low=min(values), high=max(values))


def _rates(turns, elapsed):
    prompt = sum(t["prompt_tokens"] for t in turns)
    generated = sum(t["output_tokens"] for t in turns)
    return dict(prompt_milli_tps=prompt * 10**9 // sum(t["prefill_us"] for t in turns),
                decode_milli_tps=generated * 10**9 // sum(t["decode_us"] for t in turns),
                aggregate_milli_tps=generated * 10**9 // elapsed,
                draft_tokens=sum(t["draft_tokens"] for t in turns),
                accepted_tokens=sum(t["accepted_tokens"] for t in turns))


def _turn_stats(turns):
    point = dict(features=sorted({f for t in turns for f in t["features"]}))
    if all("image_pixels" in t for t in turns):
        point["image_pixels"] = min(t["image_pixels"] for t in turns)
    if all("input_bytes" in t for t in turns):
        point["input_bytes"] = _distribution([t["input_bytes"] for t in turns])
    for key in ("prompt_tokens", "output_tokens", "first_us", "prefill_us", "decode_us", "elapsed_us"):
        point[key] = _distribution([t[key] for t in turns])
    return point


def warm_point(point):
    """The same dispatch inputs for a live engine and its frozen replay."""
    sample = {key: point[key]["median"] for key in
              ("prompt_tokens", "output_tokens", "first_us", "prefill_us", "decode_us", "input_bytes") if key in point}
    sample.update(occupancy=point["occupancy"], features=point["features"],
                  low_us=point["elapsed_us"]["low"], high_us=point["elapsed_us"]["high"])
    if "image_pixels" in point:
        sample["image_pixels"] = point["image_pixels"]
    return sample


def summarize(samples):
    """One point per measured load. Never average rates or count a burst per slot."""
    grouped = defaultdict(list)
    for sample in samples:
        key = tuple(sample[k] for k in ("mode", "replicas", "competitor", "occupancy", "workload"))
        grouped[key].append(sample)
    points = []
    for (mode, replicas, competitor, occupancy, workload), batches in sorted(grouped.items()):
        turns = [turn for batch in batches for turn in batch["turns"]]
        elapsed = sum(b["elapsed_us"] for b in batches)
        point = dict(mode=mode, replicas=replicas, competitor=competitor, occupancy=occupancy,
                     workload=workload, repeats=len(batches), **_rates(turns, elapsed))
        point["engines"] = [_rates([t for t in turns if t["engine"] == i], elapsed) for i in range(replicas)]
        point["peak_bytes"] = {k: max(b["peak_bytes"][k] for b in batches) for k in batches[0]["peak_bytes"]}
        point.update(_turn_stats(turns))
        for key in ("load_us", "preparation_us", "staging_us", "build_us", "total_us",
                    "cpu_us", "disk_bytes", "scratch_bytes"):
            point[key] = _distribution([b[key] for b in batches])
        points.append(point)
    return points


def measured(points, *, mode, replicas, competitor, occupancy, workload):
    for point in points:
        if (point["mode"], point["replicas"], point["competitor"], point["occupancy"],
                point["workload"]) == (mode, replicas, competitor, occupancy, workload):
            return point
    raise ValueError("unmeasured workload or sharing level")


def screen(trials):
    """Replay a depth/KV sweep followed by batch tuning, using raw successful cases."""
    def rate(group, prefix):
        return sum(t[prefix + "_n"] for t in group) / sum(t[prefix + "_ms"] for t in group)

    scores = []
    for trial in trials:
        rows = trial["rows"]
        if not rows or not all(r["correct"] and r["context_ok"] and r["answer"] == r["expected"] for r in rows):
            continue
        short = [r["timings"] for r in rows if r["prompt_tokens"] <= 512]
        middle = [r["timings"] for r in rows if r["case"] == "prefill"]
        if not short or not middle:
            continue
        scores.append((trial["settings"], rate(short, "predicted"), rate(middle, "prompt")))
    if not scores:
        raise ValueError("no passing screening trials")
    baseline = scores[0][0][2:]
    decoder = max((r for r in scores if r[0][2:] == baseline), key=lambda r: r[1])[0][:2]
    return max((r for r in scores if r[0][:2] == decoder), key=lambda r: r[2])[0]


def training_samples(recipes):
    """Extract frozen service and length observations from approved records.

    Route identity includes the exact sharing regime. The length distribution
    pools routes only for the same target, features and prompt size class.
    """
    from .qualification import digest
    for recipe, record in recipes.items():
        report = record["report"]
        candidate = next(c for c in record["manifest"]["candidates"] if digest(c) == report["candidate"])
        for group in record["receipt"]["rounds"]:
            engines = group["engines"]
            for batch in group["batches"]:
                if batch["mode"] != "warm":
                    continue
                route = (recipe, batch["occupancy"], len(engines), bool(group["competitor"]))
                for index, turn in enumerate(batch["turns"]):
                    prompt = turn["prompt_tokens"]
                    if prompt <= min(512, candidate["window"] // 8):
                        size = "short"
                    elif prompt * 8 >= 7 * candidate["window"]:
                        size = "long"
                    else:
                        size = "intermediate"
                    bucket = (candidate["target"], tuple(turn["features"]), size)
                    job = engines[turn["engine"]]["launch"]["allocation"]["job"]
                    yield dict(turn, route=route, bucket=bucket, occupancy=batch["occupancy"],
                               id=(job, batch["occupancy"], turn["workload"], index))


def _errors(values):
    ordered = sorted(values)
    if not ordered:
        return dict(median=inf, p90=inf)
    return dict(median=median(ordered), p90=ordered[ceil(.9 * len(ordered)) - 1])


def _target_features(bucket):
    # Qualification buckets include a reporting size. The gateway prices
    # adjacent measurements across that boundary. Opaque keys stay distinct.
    if isinstance(bucket, tuple) and len(bucket) == 3 and isinstance(bucket[1], tuple):
        return bucket[:2]
    return bucket, ()


def _replay_curves(training):
    """Restore each measured route's warm cells, including the observed transport time."""
    cells = defaultdict(list)
    seen = set()
    for row in training:
        if row["id"] in seen:
            raise ValueError("repeated training turn")
        seen.add(row["id"])
        target, features = _target_features(row["bucket"])
        cell = row.get("workload", (row["prompt_tokens"], row["output_tokens"]))
        # Older samples record only the engine's two phases.
        turn = dict(row)
        turn.setdefault("features", features)
        turn.setdefault("first_us", row["prefill_us"])
        turn.setdefault("elapsed_us", turn["first_us"] + row["decode_us"])
        if any(not 0 < turn[k] < inf for k in ("prompt_tokens", "output_tokens", "prefill_us",
                                               "decode_us", "first_us", "elapsed_us")):
            raise ValueError("invalid training sample")
        cells[target, row["route"], tuple(turn["features"]), cell].append(turn)
    curves = defaultdict(list)
    for (target, route, _, cell), rows in cells.items():
        point = dict(_turn_stats(rows), occupancy=rows[0].get("occupancy", 1))
        curves[target, route].append(dict(warm_point(point), median_us=point["elapsed_us"]["median"],
                                          workload=cell))
    for points in curves.values():
        points.sort(key=lambda p: (p["prompt_tokens"] + p["output_tokens"], str(p["workload"])))
    return {key: dict(warm=points) for key, points in curves.items()}, seen


def replay(training, holdout, *, output_lengths=None):
    """Freeze service curves and optional gateway reply counts before the first arrival.

    Each paired arrival supplies routes with known waits and remaining setup.
    The independent result maps those same routes to elapsed times through
    the final token. A missing result is a timeout. All durations are in us.
    """
    frozen, seen = _replay_curves(training)
    lengths = dict(output_lengths or {})
    groups = {(size, shared): [] for size in ("short", "long") for shared in (False, True)}
    for arrival, result in holdout:
        budget = arrival.get("budget")
        if ((budget is not None and (type(budget) is not int or budget <= 0))
                or not 0 < arrival["prompt_tokens"] < inf):
            raise ValueError("invalid arrival")
        if arrival["id"] in seen:
            raise ValueError("holdout overlaps training or repeats a turn")
        seen.add(arrival["id"])
        target, features = _target_features(arrival["bucket"])
        profile = TurnProfile(frozenset(features), arrival.get("input_bytes", 4 * arrival["prompt_tokens"]), budget,
                              image_pixels=arrival.get("image_pixels", 0))
        _, profile = profile.with_history(arrival.get("model", target), lengths)
        estimates = {}
        for route, setup in arrival["routes"].items():
            if not (0 <= setup["wait_us"] < inf and 0 <= setup["setup_us"] < inf):
                raise ValueError("invalid arrival costs")
            cost = frozen.get((target, route))
            if cost and profile.fits(cost):
                estimates[route] = cost, setup["wait_us"] + setup["setup_us"]

        def forecast(turn):
            timings = {}
            for route, (cost, fixed) in estimates.items():
                # Occupancy and sharing are already part of the route key.
                point = turn.timing(cost, cost["warm"][0]["occupancy"])
                for key in ("low_us", "high_us", "first_us", "median_us"):
                    point[key] += fixed
                timings[route] = point
            return timings

        before = forecast(profile)
        choice = earliest_finish(before) if before else None
        prediction = before.get(choice, {})
        # Only now read outcomes. The oracle-length replay is diagnostic.
        actual = result["elapsed_us"]
        observed = actual.get(choice)
        if any(v is not None and not 0 < v < inf for v in actual.values()):
            raise ValueError("invalid elapsed time")
        if result.get("output_tokens") is not None and not 0 <= result["output_tokens"] < inf:
            raise ValueError("invalid output count")
        paired = len(arrival["routes"]) >= 2 and all(actual.get(r) for r in arrival["routes"])
        error = known = inf
        win = oracle_win = False
        regret = None
        if observed and result.get("output_tokens") and before.keys() == arrival["routes"].keys():
            after = forecast(replace(profile, expected_tokens=result["output_tokens"]))
            error = abs(prediction["median_us"] - observed) / observed
            known = abs(after[choice]["median_us"] - observed) / observed
            if paired:
                best = min(actual[r] for r in before)
                regret = (observed - best) / best
                win = observed == best
                oracle_win = actual[earliest_finish(after)] == best
        groups[arrival["size"], arrival["shared"]].append(dict(
            id=arrival["id"], cold=arrival["cold"], burst=arrival["burst"], choice=choice,
            predicted_us=prediction.get("median_us"), predicted_tokens=prediction.get("tokens"), actual_us=observed,
            tokens=result.get("output_tokens"), error=error, known_length_error=known,
            paired=paired, win=win, oracle_win=oracle_win, regret=regret))
    report = {}
    for (size, shared), rows in groups.items():
        complete = [t for t in rows if t["actual_us"] and t["tokens"]]
        pairs = [t for t in complete if t["regret"] is not None]
        regret = _errors([t["regret"] for t in pairs])
        errors = _errors([t["error"] for t in rows])
        passed = (len(pairs) >= 20 and regret["median"] <= .05 and regret["p90"] <= .10
                  and len({t["tokens"] for t in pairs}) >= 2
                  and {t["cold"] for t in pairs} == {True, False} and any(t["burst"] for t in pairs)
                  and errors["median"] <= .20 and errors["p90"] <= .40)
        report[size + ("_shared" if shared else "_solo")] = dict(
            passed=passed, completed=len(complete), errors=errors, turns=rows,
            known_length_errors=_errors([t["known_length_error"] for t in rows]),
            paired=len(pairs), wins=sum(t["win"] for t in pairs),
            route_regret=regret,
            known_length_wins=sum(t["oracle_win"] for t in pairs))
    return dict(passed=all(g["passed"] for g in report.values()), groups=report)
