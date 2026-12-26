"""Run measure.py's --stock split with mlx#4465 and mlx-lm#1863 applied, cut by --speeds instead of evenly."""
import importlib.util, shutil, subprocess, sys, tempfile
from pathlib import Path

here, top = Path(__file__).parent, Path(tempfile.mkdtemp())
site = Path(importlib.util.find_spec("mlx_lm").origin).parent.parent
shutil.copytree(site / "mlx_lm/models", top / "mlx_lm/models")
(top / "python/mlx/nn/layers").mkdir(parents=True)
shutil.copy(site / "mlx/nn/layers/distributed.py", top / "python/mlx/nn/layers/distributed.py")
for diff in ("mlx4465-py.diff", "mlxlm1863.diff"):
    done = subprocess.run(["patch", "-p1", "-d", str(top), "-i", str(here / diff)], capture_output=True, text=True)
    if done.returncode:
        sys.exit(done.stdout + done.stderr)
files = {"mlx.nn.layers.distributed": top / "python/mlx/nn/layers/distributed.py"}
files |= {f"mlx_lm.models.{n}": top / f"mlx_lm/models/{n}.py" for n in ("pipeline", "qwen3", "qwen3_moe", "llama")}


class Finder:
    @staticmethod
    def find_spec(name, path=None, target=None):
        if name in files:
            return importlib.util.spec_from_file_location(name, files[name])


sys.meta_path.insert(0, Finder)
import mlx.nn.layers.distributed as layers
import mlx_lm.models.qwen3 as qwen3, mlx_lm.models.qwen3_moe as moe
from split import shares

speeds = [float(x) for x in sys.argv[sys.argv.index("--speeds") + 1].split(",")]
for m in (layers, qwen3, moe):
    m._rank_sizes = lambda dim, n, block=1: [s * block for s in shares(speeds, dim // block)]
exec(compile((here / "measure.py").read_text(), "measure.py", "exec"), {"__name__": "__main__"})  # argv stays: the two processes start this file
