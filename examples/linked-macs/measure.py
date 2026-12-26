"""Measure an unequal split. See README.md.

    measure.py compute MODEL          time one computer's part, for several sizes of part
    measure.py pair MODEL --speeds 5,3        two processes here; answers against the whole model
    measure.py pair ... --rank 0 --hosts A:P,B:P     the same, one process on each of two computers
    measure.py link                   cost of adding up over the link, between two processes

MODEL is a Hugging Face name, or random weights to save the download: moe:N for N layers shaped like
Qwen3-30B-A3B (moe:N:E with E experts in place of 128), dense:N for N layers shaped like Qwen3-1.7B.
"""

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time

import mlx.core as mx
import mlx.nn as nn
from mlx.utils import tree_flatten
from mlx_lm.models.cache import make_prompt_cache

import split

QUESTION = "Explain, step by step, how a bicycle stays upright while it is moving, and why it falls over when it stops. " * 6


def load(name):
    if ":" not in name:
        from mlx_lm import load as fetch

        return fetch(name, lazy=True)[0]
    from mlx_lm.models import qwen3, qwen3_moe

    mx.random.seed(7)
    model = qwen3.Model(qwen3.ModelArgs(
        model_type="qwen3", hidden_size=2048, num_hidden_layers=int(name[6:]), intermediate_size=6144, num_attention_heads=16,
        rms_norm_eps=1e-6, vocab_size=32000, num_key_value_heads=8, max_position_embeddings=40960, rope_theta=1e6,
        head_dim=128, tie_word_embeddings=False)) if name.startswith("dense:") else qwen3_moe.Model(qwen3_moe.ModelArgs(
        model_type="qwen3_moe", hidden_size=2048, num_hidden_layers=int(name.split(":")[1]), intermediate_size=6144,
        num_attention_heads=32, num_experts=int((name.split(":") + ["128"])[2]), num_experts_per_tok=8, decoder_sparse_step=1, mlp_only_layers=[],
        moe_intermediate_size=768, rms_norm_eps=1e-6, vocab_size=32000, num_key_value_heads=4, head_dim=128,
        rope_theta=1e6, tie_word_embeddings=False, max_position_embeddings=40960, norm_topk_prob=True))
    model.set_dtype(mx.bfloat16)
    for layer in [*model.layers, model]:  # one at a time: the whole of it doesn't fit before it is quantized
        nn.quantize(layer, group_size=64, bits=4, class_predicate=lambda p, m: hasattr(m, "to_quantized") and not p.endswith("mlp.gate"))
        mx.eval(layer.parameters())
    return model


def size(model):
    return sum(w.nbytes for _, w in tree_flatten(model.parameters()))


def clock(model, prompt, steps):
    """Seconds to read the prompt, and to write one token after it."""
    cache = make_prompt_cache(model)
    tokens = mx.random.randint(0, 30000, (1, prompt))
    mx.eval(tokens)
    t = time.perf_counter()
    mx.eval(model.model(tokens, cache), [c.state for c in cache])
    read = time.perf_counter() - t
    y = mx.array([[5]])

    def step(y):
        return mx.argmax(model(y, cache)[:, -1], axis=-1, keepdims=True)

    y = step(y)
    mx.async_eval(y)
    for n in range(steps + 4):  # as mlx-lm does: build the next step while this one runs
        if n == 4:
            t = time.perf_counter()
        after = step(y)
        mx.async_eval(after)
        y.item()
        y = after
    return read, (time.perf_counter() - t) / steps


def compute(a):
    """What one computer needs for its part alone. The sums cost nothing here."""
    rows = []
    for eighths in a.parts:
        model = load(a.model)
        kv = model.layers[0].self_attn.n_kv_heads
        attention = split.weigh(model)
        if eighths < 8:
            parts = split.plan([eighths, 8 - eighths], kv, wide(model), attention=attention)
            split.split(model, parts, 0, lambda x: x)
        else:
            parts = [(kv, wide(model))]
        mx.eval(model.parameters())
        clock(model, 256, 8)
        got = [clock(model, a.prompt, a.steps) for _ in range(a.rounds)]
        row = {"part": eighths / 8, "heads": parts[0][0], "width": parts[0][1], "gb": size(model) / 1e9,
               "read_s": sorted(g[0] for g in got), "write_ms": sorted(g[1] * 1e3 for g in got)}
        rows.append(row)
        print(json.dumps(row), flush=True)
        del model
        mx.clear_cache()
    save(a, {"model": a.model, "chip": mx.device_info()["device_name"], "prompt": a.prompt, "attention": attention, "parts": rows})


def wide(model):
    f = model.layers[-1].mlp
    return getattr(f, "switch_mlp", f).gate_proj.weight.shape[-2]


def save(a, result):
    with open(a.out, "w") as f:
        json.dump(result, f, indent=1)


def answer(model, tokens, steps):
    """What it says about every token of the prompt, then what it writes."""
    cache = make_prompt_cache(model)
    logits = model(tokens, cache)
    mx.eval(logits)
    y = mx.argmax(logits[:, -1], axis=-1, keepdims=True)
    wrote = []
    for _ in range(steps):
        wrote.append(y.item())
        y = mx.argmax(model(y, cache)[:, -1], axis=-1, keepdims=True)
    return logits[0].astype(mx.float32), wrote


def words(name):
    if ":" in name:
        mx.random.seed(3)
        return mx.random.randint(0, 30000, (1, 160))
    from huggingface_hub import snapshot_download
    from mlx_lm.utils import load_tokenizer

    return mx.array([load_tokenizer(snapshot_download(name, allow_patterns=["*.json", "*.txt", "*.jinja"])).encode(QUESTION)])


def meet(a):
    """Wait until the other computer has got this far too: MLX gives up on one that is still starting."""
    host, port = a.hosts[0].rsplit(":", 1)
    end = time.time() + 600
    if a.rank == 0:
        with socket.create_server(("", int(port) + 1000)) as s:
            s.settimeout(600)
            s.accept()[0].sendall(b"y")
        return
    while time.time() < end:
        try:
            with socket.create_connection((host, int(port) + 1000), 3) as c:
                if c.recv(1):
                    return
        except OSError:
            time.sleep(0.2)
    sys.exit("the other computer never came")


def worker(a):
    if a.hosts:
        meet(a)
    group = mx.distributed.init(backend=a.backend, strict=True)
    rank, n = group.rank(), group.size()

    def add(x):
        if a.hosts and a.backend == "ring" and a.do != "link":
            mx.eval(x)  # over a slow network the GPU must not be the one waiting: macOS ends a program whose GPU work takes seconds
            x = mx.distributed.all_sum(x, group=group)
            mx.eval(x)
            return x
        return mx.distributed.all_sum(x, group=group)

    if a.do == "link":
        return link(a, group, add)
    def fetch():
        model = load(a.model)
        if a.exact:
            model.set_dtype(mx.float32)
        return model

    model = fetch()
    if a.stock:
        model.shard(group)
        parts = "mlx-lm's own equal split"
    else:
        parts = split.plan(a.speeds, model.layers[0].self_attn.n_kv_heads, wide(model), attention=split.weigh(model))
        split.split(model, parts, rank, add)
    mx.eval(model.parameters())
    logits, wrote = answer(model, words(a.model), a.steps)
    mx.eval(logits)
    read, write = clock(model, a.prompt, a.steps)
    held = size(model) / 1e9
    del model
    mx.clear_cache()
    mx.eval(add(mx.array(1.0)))  # both have let go of their part
    if rank:
        print(json.dumps({"rank": rank, "gb": held}), flush=True)
        return
    whole = fetch()
    want, told = answer(whole, words(a.model), a.steps)
    same = next((i for i, (x, y) in enumerate(zip(wrote, told)) if x != y), len(told))
    off = mx.abs(logits - want)
    save(a, {"model": a.model, "parts": parts, "gb": held, "largest_difference": off.max().item(), "mean_difference": off.mean().item(),
             "spread_of_answers": mx.std(want).item(), "same_top_choice": (mx.argmax(logits, -1) == mx.argmax(want, -1)).astype(mx.float32).mean().item(),
             "tokens_written_the_same": f"{same} of {len(told)}", "read_s": read, "write_ms": write * 1e3})


def link(a, group, add):
    """What one sum costs inside a model: the same chain of small steps with and without it."""
    w = mx.random.normal((2560, 2560)).astype(mx.float16) * 0.001

    def chain(width, sums, n=72):
        x = mx.ones((1, width, 2560), mx.float16)
        mx.eval(x, add(mx.array(1.0)))
        t = time.perf_counter()
        for _ in range(n):
            x = x @ w
            if sums:
                x = add(x)
        mx.eval(x)
        return (time.perf_counter() - t) / n * 1e6

    out = []
    for width in (1, 16, 256, 2048):
        chain(width, True)
        got = [(chain(width, True), chain(width, False)) for _ in range(a.rounds)]
        cost = sorted(x - y for x, y in got)
        out.append({"bytes": width * 5120, "us_per_sum": cost})
        if group.rank() == 0:
            print(json.dumps(out[-1]), flush=True)
    if group.rank() == 0:
        save(a, {"sums": out})


def pair(a):
    """Start both processes here, unless told which one this is."""
    hosts = a.hosts
    if not hosts:
        held = [socket.create_server(("127.0.0.1", 0)) for _ in range(2)]
        hosts = [f"127.0.0.1:{s.getsockname()[1]}" for s in held]
        for s in held:
            s.close()
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump([[h] for h in hosts], f)
    ranks = range(2) if a.rank is None else [a.rank]
    running = [subprocess.Popen([sys.executable, *sys.argv], env={**os.environ, "MLX_RANK": str(r), "MLX_HOSTFILE": f.name, "SPLIT_WORKER": "1"}) for r in ranks]
    while any(p.poll() is None for p in running):
        time.sleep(0.2)
        if any(p.poll() for p in running):  # one computer is gone: the other would wait for it for ever
            for p in running:
                p.terminate()
    os.unlink(f.name)
    sys.exit(max(abs(p.returncode) for p in running))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("do", choices=["compute", "pair", "link"])
    p.add_argument("model", nargs="?", default="")
    p.add_argument("--speeds", type=lambda s: [float(x) for x in s.split(",")], default=[1, 1])
    p.add_argument("--parts", type=lambda s: [int(x) for x in s.split(",")], default=[8, 2, 6, 4, 5, 3, 7, 8])
    p.add_argument("--stock", action="store_true", help="mlx-lm's own equal split, to compare with")
    p.add_argument("--exact", action="store_true", help="in 32 bits, where rounding hides nothing")
    p.add_argument("--prompt", type=int, default=2048)
    p.add_argument("--steps", type=int, default=48)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--backend", default="ring")
    p.add_argument("--rank", type=int)
    p.add_argument("--hosts", type=lambda s: s.split(","))
    p.add_argument("--out", default="result.json")
    a = p.parse_args()
    if a.do == "compute":
        compute(a)
    elif os.environ.get("SPLIT_WORKER"):
        worker(a)
    else:
        pair(a)
