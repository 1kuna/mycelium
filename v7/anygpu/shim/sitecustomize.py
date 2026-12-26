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
    import re, subprocess, _posixsubprocess
    _here = os.path.dirname(os.path.abspath(__file__))
    _keep = {k: v for k, v in os.environ.items() if k.startswith("ANYGPU")}
    _start, _fork = subprocess.Popen.__init__, _posixsubprocess.fork_exec

    def _mend(env):
        path = [p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p and p != _here]
        env.update(_keep, PYTHONPATH=os.pathsep.join([_here, *path]))
        return env

    def _popen(self, *args, env=None, **kw):
        _start(self, *args, env=_mend(dict(os.environ if env is None else env)), **kw)

    def _fork_exec(*args):                          # how multiprocessing starts its children, with the environment as it is now
        _mend(os.environ)
        return _fork(*args)

    subprocess.Popen.__init__, _posixsubprocess.fork_exec = _popen, _fork_exec

    # A Python that is told to ignore its environment, or that gets none, starts without the layer, and nobody sees what it does
    # on the GPU. That has to be said: a check of this program shows nothing then. ANYGPU_ALONE finds one in a command.
    _alone = re.compile(os.environ.get("ANYGPU_ALONE", "(?!)"))

    def _watch(event, args):
        if event not in ("subprocess.Popen", "os.exec", "os.posix_spawn", "os.system"): return
        try:
            env, command = None, args[0] if event == "os.system" else args[1]
            if event in ("os.exec", "os.posix_spawn"): env = args[2]
            if env is None and event != "subprocess.Popen": _mend(os.environ)
            words = " ".join(map(os.fsdecode, [command] if isinstance(command, (str, bytes, os.PathLike)) else command))
            bare = env is not None and not {"ANYGPU", b"ANYGPU"} & set(env) or env is not None and _here not in str(env.get("PYTHONPATH", env.get(b"PYTHONPATH")))
            if _alone.search(words) or bare and re.search(r"\bpython", f"{os.fsdecode(args[0])} {words}"):
                import anygpu_torch
                anygpu_torch.tell(unseen=words[:200])
        except (TypeError, ValueError, AttributeError, LookupError): pass          # the program's own mistake, which it is told about

    sys.addaudithook(_watch)
