# Two linked Macs: the parts that need no cable

Prototypes and measurements for [the design](../../docs/design-linked-pair.md) of
[#69](https://github.com/1kuna/mycelium/issues/69). Nothing in Mycelium uses them.

| File | Does |
|---|---|
| [link.py](link.py) | Says which other computer is on each Thunderbolt port, at what speed, and whether direct memory is on. Reads only |
| [split.py](split.py) | Cuts a model between unequal computers by their speed, with released MLX |
| [measure.py](measure.py) | Checks a split's answers against the whole model, times one computer's part, and times the sums |
| [predict.py](predict.py) | Works out what a pair would do, checked against four published pairs |
| [patched.py](patched.py) | Runs measure.py with the two closed patches applied. Save them beside it as `mlx4465-py.diff` (its Python files only) and `mlxlm1863.diff` |
| [linked_test.go.txt](linked_test.go.txt) | Go tests of a file coming two ways, and of how fast one moves. Copy to `v7/files/linked_test.go` to run |
| [parts.py](parts.py) | A job in independent parts, to compare one computer, two, and the queue |

```sh
python3 link.py
uv run --with mlx==0.33.0 --with mlx-lm==0.32.2 python measure.py pair mlx-community/Qwen3-1.7B-4bit --speeds 5,3
uv run --with mlx==0.33.0 --with mlx-lm==0.32.2 python measure.py compute mlx-community/Qwen3-4B-4bit
python3 predict.py
```

For two computers, start `measure.py pair MODEL --speeds 5,3 --hosts A:5000,B:5000 --rank 0` on the first and the
same with `--rank 1` on the second. They also use ports 6000, to wait for each other. That uses ordinary networking. For direct memory set `MLX_JACCL_COORDINATOR` and `MLX_IBV_DEVICES` as
[MLX describes](https://ml-explore.github.io/mlx/build/html/usage/distributed.html) and add `--backend jaccl`.

## Where the prediction's numbers come from

| Number | Source |
|---|---|
| M5 Pro against M5 Max: 0.50 reading, 0.55 writing | [llama.cpp's table](https://github.com/ggml-org/llama.cpp/discussions/4167), 7B at 4 bits: 1621 and 66.3 tokens/s against 3220 and 119.9 |
| M5 Max alone, 4B and 35B | [mlx-serve #1784](https://github.com/ddalcu/mlx-serve/pull/1784) |
| M5 Max alone, 32B and 70B | Scaled: writing from the 427 GB/s that llama.cpp's 7B row works out to, reading from an M5 Ultra's 70B time and the two chips' ratio in the same table |
| Two M4 Pro | [SiliconBench](https://arxiv.org/abs/2609.19169), table 4, 4,096-token prompt |
| M5 Ultra with M3 Ultra | [Chalupa](https://echalupa.com/blog/exo-heterogeneous-mac-studio-cluster) |
| Two M5 Max | mlx-serve #1784 again |
| 21 µs a small sum | [Measured on M3 Ultra](https://arxiv.org/abs/2609.18066) for one message by direct memory. Nobody has published it for a sum inside a model, so the table also shows 50 µs |
| 3.3 GB/s for large sums | Chosen so that reading on the two M4 Pro fits. The other pairs are then a check |
| Fixed cost of a layer | Measured, below |

## Measured on December 24

On two M4 Mac minis (10-core GPU, 16 and 24 GB, macOS 27.3.1 and 27.0.1) with other projects' work running beside every
test: 6 to 60 programs were waiting for each Mac's 10 cores. MLX 0.33.0 and mlx-lm 0.32.2, except where a patch is named. **No cable:
the two Macs were on Wi-Fi.** The times say nothing about Thunderbolt.

### Does an unequal split answer the same?

Two processes on one Mac, against the whole model. "Difference" is the largest over every score for 152 prompt tokens, or 160 random ones for
the experts model. The typical spread of the scores is the scale to hold it against.

| Model | Split | Difference | Spread | Tokens written the same |
|---|---|---|---|---|
| Qwen3 0.6B 4-bit, sums in 32 bits | 5 to 3 | 0.00017 | 2.95 | 32 of 32 |
| Experts model, random weights, sums in 32 bits | 3 to 1 | 0.000007 | 0.57 | 32 of 32 |
| Qwen3 0.6B 4-bit as normally run | 5 to 3 | 1.44 | 2.95 | 26 of 32 |
| The same | 3 to 1 | 0.90 | 2.95 | 32 of 32 |
| The same, mlx-lm's own equal split | 1 to 1 | 0.79 | 2.95 | 3 of 32 |
| The same, our split made equal | 1 to 1 | 0.79 | 2.95 | 3 of 32 |

In 32 bits the split is exact but for rounding. As normally run, any split rounds differently and can pick another word when two are nearly level.
mlx-lm's own does that too, and ours gives its exact numbers when made equal. The mean difference is 0.047 for all four.

**Between the two Macs**, over Wi-Fi: the 0.6B model cut 5 to 3 with 32-bit sums differed by the same 0.00017 and wrote 24 of 24 tokens the same.
It read 256 tokens in 4.3 s and wrote one in 5.8 s, with 14 programs waiting for one Mac's cores and 65 to 156 for the other's.

`measure.py link` on one Mac, by ordinary networking between its two processes: 0.31 ms a small sum at best of five, 1.3 ms at worst. That is the
processors being busy as much as the sum, so the prediction doesn't use it.

**The two closed patches** ([mlx#4465](https://github.com/ml-explore/mlx/pull/4465), [mlx-lm#1863](https://github.com/ml-explore/mlx-lm/pull/1863)) on MLX 0.32.4, with their even shares
replaced by shares by speed, gave the same differences as split.py to the last digit, at 5 to 3. The first no longer applies to MLX 0.32.5 or later.

### What a part of the work costs

`measure.py compute`, best of three, one process, 1,024-token prompt. Each part takes as many heads and as much width as its
size says. The whole was timed first and last.

| Part | Dense, 28 layers like Qwen3 1.7B: read | Write a token | Experts, 4 layers like Qwen3 30B-A3B: read | Write a token |
|---|---|---|---|---|
| 1 | 915 and 978 ms | 11.7 and 11.8 ms | 177 and 176 ms | 2.38 and 2.33 ms |
| 3/4 | 704 ms | 9.4 ms | 137 ms | 1.98 ms |
| 5/8 | 578 ms | 8.0 ms | | |
| 1/2 | 493 ms | 6.7 ms | 96 ms | 1.55 ms |
| 3/8 | 353 ms | 6.1 ms | | |
| 1/4 | 242 ms | 6.8 ms | 55 ms | 1.49 ms |

Reading divides almost perfectly. Writing doesn't: about 0.1 ms a layer stays in the dense model and 0.2 ms in the experts one, however small
the part. predict.py uses both. We assume an M5 has the same fixed cost, which nobody has measured.
