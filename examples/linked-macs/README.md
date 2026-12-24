# Two linked Macs: the parts that need no cable

Prototypes and measurements for [the design](../../docs/design-linked-pair.md) of
[#69](https://github.com/1kuna/mycelium/issues/69). Nothing in Mycelium uses them.

| File | Does |
|---|---|
| [link.py](link.py) | Says which other computer is on each Thunderbolt port, at what speed, and whether direct memory is on. Reads only |
| [split.py](split.py) | Cuts a model between unequal computers by their speed, with released MLX |
| [measure.py](measure.py) | Checks a split's answers against the whole model, times one computer's part, and times the sums |
| [predict.py](predict.py) | Works out what a pair would do, checked against three published pairs |
| [meet.py](meet.py) | Makes two computers wait for each other before a run |
| [linked_test.go.txt](linked_test.go.txt) | Go tests of a file coming two ways, and of how fast one moves. Copy to `v7/files/linked_test.go` to run |
| [parts.py](parts.py) | A job in independent parts, to compare one computer, two, and the queue |

```sh
python3 link.py
uv run --with mlx==0.33.0 --with mlx-lm==0.32.2 python measure.py pair mlx-community/Qwen3-1.7B-4bit --speeds 5,3
uv run --with mlx==0.33.0 --with mlx-lm==0.32.2 python measure.py compute mlx-community/Qwen3-4B-4bit
python3 predict.py
```

For two computers, start `measure.py pair MODEL --speeds 5,3 --hosts A:5000,B:5000 --rank 0` on the first and the
same with `--rank 1` on the second. That uses ordinary networking. For direct memory set `MLX_JACCL_COORDINATOR` and `MLX_IBV_DEVICES` as
[MLX describes](https://ml-explore.github.io/mlx/build/html/usage/distributed.html) and add `--backend jaccl`.

## Where the prediction's numbers come from

| Number | Source |
|---|---|
| M5 Pro against M5 Max: 0.50 reading, 0.55 writing | [llama.cpp's table](https://github.com/ggml-org/llama.cpp/discussions/4167), 7B at 4 bits: 1621 and 66.3 tokens/s against 3220 and 119.9 |
| M5 Max alone, 4B and 35B | [mlx-serve #1784](https://github.com/ddalcu/mlx-serve/pull/1784) |
| M5 Max alone, 32B and 70B | Scaled: writing from the 427 GB/s that llama.cpp's 7B row works out to, reading from an M5 Ultra's 70B time and the two chips' ratio in the same table |
| Two M4 Pro | [SiliconBench](https://arxiv.org/abs/2609.19169), table 4, 4,096-token prompt |
| M5 Ultra with M3 Ultra | [Chalupa](https://echalupa.com/blog/exo-heterogeneous-mac-studio-cluster) |
| 50 µs a sum, 3.3 GB/s | Chosen so that the first M4 Pro row fits. The other pair is then a check: a different model, chips and equal halves |
