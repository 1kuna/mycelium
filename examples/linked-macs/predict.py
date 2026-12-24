"""How fast would two linked computers run one model? A calculation, not a measurement.

    python predict.py

A computer with part s of a model takes fixed + s x (alone - fixed): `fixed` is what a layer
costs however small its part is, which measure.py compute showed on an M4. The slower of
the two sets the pace. Then every token waits for two sums a layer.
"""

from dataclasses import dataclass

SUM_S = 21e-6  # one small message over Thunderbolt 5 with direct memory, published (README.md)
SLOW_SUM_S = 50e-6  # the same with a poor hand-over between processor and GPU
CABLE = 3.3e9  # bytes a second that large sums get through one cable. Fitted to the first row of KNOWN
LAYER_S = {"dense": 0.10e-3, "experts": 0.20e-3}  # fixed time a layer when writing, measured
READ_FIXED = {"dense": 0.03, "experts": 0.08}  # fixed part of reading, measured


@dataclass
class Model:
    name: str
    kind: str
    layers: int
    hidden: int
    read: float  # tokens a second on the faster computer alone
    write: float


def pair(m, slow_read, slow_write, part=None, sum_s=SUM_S):
    """(reading speed, writing speed) of the two together.

    slow_read and slow_write: the slower one's speed as a part of the faster one's.
    part: the slower one's part of the work; by default its part of the writing speed.
    """
    if part is None:
        part = slow_write / (1 + slow_write)
    sums = 2 * m.layers

    def seconds(alone, slow, fixed, moved):
        return fixed + (alone - fixed) * max(1 - part, part / slow) + moved

    # Thousands of tokens are read at once, so for reading only the bytes count.
    read = seconds(1 / m.read, slow_read, READ_FIXED[m.kind] / m.read, sums * m.hidden * 2 / CABLE)
    write = seconds(1 / m.write, slow_write, LAYER_S[m.kind] * m.layers, sums * sum_s)
    return 1 / read, 1 / write


def layers_apart(m, slow_read):
    """Reading speed when each computer has whole layers instead, by speed, and
    starts the next piece of a long prompt while the other works on this one.
    Each token then crosses the cable once, not twice a layer."""
    return min(m.read * (1 + slow_read), CABLE / (m.hidden * 2))


# The third pair's speeds alone come from llama.cpp's table for reading and from memory bandwidth for writing.
# (what, model, slower one's speed for reading and writing, part, published reading and writing speed)
KNOWN = [
    ("2 x M4 Pro, mlx-lm", Model("Qwen3.5-35B-A3B 8-bit", "experts", 40, 2048, 4096 / 4.96, 49.3), 1, 1, .5, 4096 / 2.89, 63.3),
    ("2 x M4 Pro, exo", Model("Qwen3.5-35B-A3B 8-bit", "experts", 40, 2048, 4096 / 4.47, 66.8), 1, 1, .5, 4096 / 2.48, 87.0),
    ("M5 Ultra + M3 Ultra, exo", Model("Llama 3.3 70B 4-bit", "dense", 80, 8192, 3700 / 4.04, 17.9), .30, .67, .5, 3700 / 10.1, 20.2),
    ("2 x M5 Max, mlx-serve", Model("Qwen4-35B-A3B 4-bit", "experts", 40, 2048, 4574, 96.4), 1, 1, .5, 4574, 96.5),
]

# One M5 Max with 40 GPU cores. Sources in README.md; "scaled" ones are worked out from another machine or size.
MODELS = [
    Model("4B dense, 4-bit", "dense", 36, 2560, 5010, 124.6),
    Model("35B, 3B active, 4-bit", "experts", 40, 2048, 4574, 96.4),
    Model("32B dense, 4-bit (scaled)", "dense", 64, 5120, 1300, 23.7),
    Model("70B dense, 4-bit (scaled)", "dense", 80, 8192, 596, 10.7),
    Model("70B dense, 8-bit (scaled)", "dense", 80, 8192, 596, 5.7),
]

if __name__ == "__main__":
    print("Against published pairs (tokens a second)")
    for what, m, r, w, part, read, write in KNOWN:
        a, b = pair(m, r, w, part)
        print(f"  {what:26} read {a:6.0f} said, {read:6.0f} measured | write {b:5.1f} said, {write:5.1f} measured")
    for faster, r, w, scale_r, scale_w in (("M5 Max, 40 GPU cores, 614 GB/s", .50, .55, 1, 1), ("M5 Max, 32 GPU cores, 460 GB/s", .62, .67, .8, .75)):
        print(f"\nM5 Pro (20 GPU cores) with {faster}: times the M5 Max alone")
        for m in MODELS:
            n = Model(m.name, m.kind, m.layers, m.hidden, m.read * scale_r, m.write * scale_w)
            (a, b), (_, slow), (c, d) = pair(n, r, w), pair(n, r, w, sum_s=SLOW_SUM_S), pair(n, r, w, .5)
            print(f"  {m.name:26} by speed: read x{a / n.read:.2f} write x{b / n.write:.2f}, x{slow / n.write:.2f} with slow sums ({n.write:3.0f} -> {b:3.0f})"
                  f" | equal halves: read x{c / n.read:.2f} write x{d / n.write:.2f} | whole layers: read x{layers_apart(n, r) / n.read:.2f}")
