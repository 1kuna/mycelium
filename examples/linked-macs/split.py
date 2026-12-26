"""Cut one model between unequal computers, in proportion to their speed.

Released MLX cuts every layer into equal parts, so the faster computer waits
for the slower one at every layer. This cuts it unequally with released MLX
and mlx-lm, by slicing the weights. It covers models built like Llama or Qwen3:
grouped-query attention, then a dense or a mixture-of-experts feed-forward part.

Two rules keep the answer right. An attention head group (one key/value head
and the query heads that share it) is never cut. A quantized weight is cut only
between its groups of 64.
"""

import mlx.core as mx
import mlx.nn as nn


def shares(speeds, units):
    """Whole units per computer, as close to its speed as they go."""
    total = sum(speeds)
    exact = [units * s / total for s in speeds]
    out = [int(x) for x in exact]
    for i in sorted(range(len(out)), key=lambda i: out[i] - exact[i])[: units - sum(out)]:
        out[i] += 1
    return out


def plan(speeds, kv_heads, width, group=64, attention=0.0):
    """(key/value heads, feed-forward width) for each computer.

    Heads are few, so their split is coarse. The feed-forward width is cut finely
    and makes up the difference: attention is the part of a layer's work that
    its attention does.
    """
    if width % group:
        raise ValueError(f"a width of {width} can't be cut in groups of {group}")
    heads = shares(speeds, kv_heads)
    total = sum(speeds)
    want = [max(0.0, s / total - attention * h / kv_heads) for s, h in zip(speeds, heads)]
    widths = [w * group for w in shares(want, width // group)]
    if min(heads) < 1 or min(widths) < 1:
        raise ValueError(f"the slowest of {speeds} is too slow to be given any of this model")
    return list(zip(heads, widths))


def cut(layer, side, start, stop, of):
    """Keep start:stop of a linear layer's outputs or inputs, which number `of`."""
    if side == "in" and "bias" in layer:
        raise ValueError("a bias would be added once by every computer")
    for name in ("weight", "scales", "biases", "bias"):
        if name not in layer:
            continue
        w = layer[name]
        axis = w.ndim - 1 if side == "in" or name == "bias" else w.ndim - 2
        n = w.shape[axis]
        if start * n % of or stop * n % of:
            raise ValueError(f"{start}:{stop} of {of} cuts through a quantized group")
        part = [slice(None)] * w.ndim
        part[axis] = slice(start * n // of, stop * n // of)
        layer[name] = mx.contiguous(w[tuple(part)])


class Sum(nn.Module):
    """Adds up what every computer worked out."""

    def __init__(self, inner, add):
        super().__init__()
        self.inner = inner
        self._add = add

    def __call__(self, *args):
        return self._add(self.inner(*args))


def split(model, parts, rank, add):
    """Leave in model only what computer `rank` works out. add sums an array over all."""
    first = [sum(p[i] for p in parts[:rank]) for i in (0, 1)]
    last = [first[i] + parts[rank][i] for i in (0, 1)]
    for layer in model.layers:
        a = layer.self_attn
        per = a.n_heads // a.n_kv_heads
        head = a.k_proj.weight.shape[0] // a.n_kv_heads
        kv = a.n_kv_heads
        cut(a.q_proj, "out", first[0] * per * head, last[0] * per * head, kv * per * head)
        cut(a.o_proj, "in", first[0] * per * head, last[0] * per * head, kv * per * head)
        for p in (a.k_proj, a.v_proj):
            cut(p, "out", first[0] * head, last[0] * head, kv * head)
        a.n_kv_heads = parts[rank][0]
        a.n_heads = parts[rank][0] * per
        a.o_proj = Sum(a.o_proj, add)

        f = getattr(layer.mlp, "switch_mlp", layer.mlp)
        width = f.gate_proj.weight.shape[-2]
        cut(f.gate_proj, "out", first[1], last[1], width)
        cut(f.up_proj, "out", first[1], last[1], width)
        cut(f.down_proj, "in", first[1], last[1], width)
        layer.mlp = Sum(layer.mlp, add)
    return model


def weigh(model):
    """The part of a layer's work that attention does, by the weights a token reads."""
    layer = model.layers[-1]

    def read(m):
        return sum(m[k].nbytes for k in ("weight", "scales", "biases") if k in m)

    a = layer.self_attn
    attention = sum(read(p) for p in (a.q_proj, a.k_proj, a.v_proj, a.o_proj))
    f = getattr(layer.mlp, "switch_mlp", layer.mlp)
    forward = sum(read(p) for p in (f.gate_proj, f.up_proj, f.down_proj))
    if f is not layer.mlp:
        forward *= layer.mlp.top_k / layer.mlp.num_experts
    return attention / (attention + forward)
