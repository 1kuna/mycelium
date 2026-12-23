"""Loaded by every Python the program starts (PYTHONPATH). Patches torch the moment the program imports it."""
import os, sys

if os.environ.get("ANYGPU"):
    if sys.platform == "darwin" and os.environ["ANYGPU"] == "run":
        os.environ.setdefault("PYTORCH_ENABLE_MPS_FALLBACK", "1")
    from importlib.abc import MetaPathFinder

    class _Hook(MetaPathFinder):
        busy = False

        def find_spec(self, name, path, target=None):
            if name != "torch" or self.busy:
                return None
            self.busy = True
            try:
                import importlib.util
                spec = importlib.util.find_spec("torch")
            finally:
                self.busy = False
            if spec is None or spec.loader is None:
                return spec
            real_exec = spec.loader.exec_module

            def exec_module(module):
                real_exec(module)
                import anygpu_torch
                anygpu_torch.install(module)

            spec.loader.exec_module = exec_module
            return spec

    sys.meta_path.insert(0, _Hook())

    # A program that sets its own PYTHONPATH, or gives a child process a fresh environment, must not lose the layer there.
    import subprocess
    _here = os.path.dirname(os.path.abspath(__file__))
    _keep = {k: v for k, v in os.environ.items() if k.startswith("ANYGPU")}
    _start = subprocess.Popen.__init__

    def _popen(self, *args, env=None, **kw):
        env = dict(os.environ if env is None else env)
        path = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p and p != _here]
        env.update(_keep, PYTHONPATH=os.pathsep.join([_here, *path]))
        _start(self, *args, env=env, **kw)

    subprocess.Popen.__init__ = _popen
