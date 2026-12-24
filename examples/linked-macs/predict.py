"""How fast would two linked computers run one model? A calculation, not a measurement.

    python predict.py

Every token passes two sums a layer. A computer with part s of the work takes
alone x (fixed + (1 - fixed) x s): `fixed` is what every computer repeats, which
measure.py compute shows. The slower of the two sets the pace, then the sums are added.
"""

from dataclasses import dataclass

# Fitted to one published pair (two M4 Pro, first row of KNOWN) and not touched after that.
SUM_S = 50e-6  # one small sum inside a model, with the hand-over between processor and GPU
CABLE = 3.3e9  # bytes a second that large sums get through one Thunderbolt 5 cable


@dataclass
class Model:
    name: str
    layers: int
    hidden: int
    gb: float
    read: float  # tokens a second on the faster computer alone
    write: float
    fixed_read: float = 0.03
    fixed_write: float = 0.08


def pair(m, slow_read, slow_write, part=None, cables=1):
    """(reading speed, writing speed, part given to the slower) of the two together.

    slow_read and slow_write: the slower one's speed as a part of the faster one's.
    part: the slower one's part of the work; by default what suits writing.
    """
    if part is None:
        part = slow_write / (1 + slow_write)
    sums = 2 * m.layers

    def seconds(alone, slow, fixed, moved):
        def one(s):
            return fixed + (1 - fixed) * s
        return max(one(1 - part), one(part) / slow) / alone + moved

    # Thousands of tokens are read at once, so for reading only the bytes count.
    read = seconds(m.read, slow_read, m.fixed_read, sums * m.hidden * 2 / (CABLE * cables))
    write = seconds(m.write, slow_write, m.fixed_write, sums * SUM_S)
    return 1 / read, 1 / write, part


def layers_apart(m, slow_read):
    """Reading speed when each computer has whole layers instead, by speed, and
    starts the next piece of a long prompt while the other works on this one.
    Each token then crosses the cable once, not twice a layer."""
    return min(m.read * (1 + slow_read), CABLE / (m.hidden * 2))


# The third pair's speeds alone come from llama.cpp's table for reading and from memory bandwidth for writing.
# (what, model, slower one's speed for reading and writing, part, cables, published reading and writing speed)
KNOWN = [
    ("2 x M4 Pro, mlx-lm", Model("Qwen3.5-35B-A3B 8-bit", 40, 2048, 37, 4096 / 4.96, 49.3), 1, 1, .5, 1, 4096 / 2.89, 63.3),
    ("2 x M4 Pro, exo", Model("Qwen3.5-35B-A3B 8-bit", 40, 2048, 37, 4096 / 4.47, 66.8), 1, 1, .5, 1, 4096 / 2.48, 87.0),
    ("M5 Ultra + M3 Ultra, exo", Model("Llama 3.3 70B 4-bit", 80, 8192, 40, 3700 / 4.04, 17.9), .30, .67, .5, 1, 3700 / 10.1, 20.2),
]

# One M5 Max with 40 GPU cores. Sources in README.md; "scaled" ones are worked out from another machine or size.
MODELS = [
    Model("4B dense, 4-bit", 36, 2560, 2.3, 5010, 124.6),
    Model("35B, 3B active, 4-bit", 40, 2048, 20, 4574, 96.4),
    Model("32B dense, 4-bit (scaled)", 64, 5120, 18, 1300, 23.7),
    Model("70B dense, 4-bit (scaled)", 80, 8192, 40, 596, 10.7),
    Model("70B dense, 8-bit (scaled)", 80, 8192, 75, 596, 5.7),
]

if __name__ == "__main__":
    print("Against published pairs (tokens a second)")
    for what, m, r, w, part, cables, read, write in KNOWN:
        a, b, _ = pair(m, r, w, part, cables)
        print(f"  {what:26} read {a:6.0f} said, {read:6.0f} measured | write {b:5.1f} said, {write:5.1f} measured")
    for faster, r, w, scale_r, scale_w in (("M5 Max, 40 GPU cores, 614 GB/s", .50, .55, 1, 1), ("M5 Max, 32 GPU cores, 460 GB/s", .62, .67, .8, .75)):
        print(f"\nM5 Pro (20 GPU cores) with {faster}: times the M5 Max alone")
        print(f"  {'':28} {'split inside every layer, by speed':38} | {'the same, equal halves':28} | whole layers")
        for m in MODELS:
            n = Model(m.name, m.layers, m.hidden, m.gb, m.read * scale_r, m.write * scale_w, m.fixed_read, m.fixed_write)
            a, b, part = pair(n, r, w)
            c, d, _ = pair(n, r, w, .5)
            print(f"  {m.name:28} read x{a / n.read:.2f}  write x{b / n.write:.2f} ({n.write:3.0f} -> {b:3.0f})"
                  f"   | read x{c / n.read:.2f} write x{d / n.write:.2f}"
                  f" | read x{layers_apart(n, r) / n.read:.2f}")
