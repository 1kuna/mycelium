"""Run a CUDA PyTorch program on Metal and report any unsupported operation."""
import atexit, functools, json, os, sys, threading, time, types

SRC = "cuda"
LOG = os.environ.get("ANYGPU_LOG")
R = {"argv": sys.argv[:1], "refused": [], "cpu_ops": {}, "cpu64": {}, "notes": [], "errors": []}
T0 = time.time()


class Refused(RuntimeError):
    pass


NATIVE = ("bitsandbytes",)   # libraries with their own code for every maker's GPU: they must see the real one to pick it

def refuse(why):
    R["refused"].append(why)
    raise Refused("any-gpu: this program can't run here: " + why)


def note(s):
    if s not in R["notes"]:
        R["notes"].append(s)


def install(torch):
    from torch.overrides import TorchFunctionMode
    from torch.utils._pytree import tree_map, tree_flatten

    if not torch.backends.mps.is_available():
        return
    real = "mps"
    R["target"] = real
    R["from"] = SRC
    R["torch"] = torch.__version__
    os.environ.setdefault("DISABLE_KERNEL_MAPPING", "1")
    Device, Tensor = torch.device, torch.Tensor
    VIRTUAL = Device(SRC, 0)
    REAL = Device(real, 0)

    def dev(x):
        """the program's GPU (any spelling) -> the real device. Anything else is returned unchanged."""
        if type(x) is Device and x.type == SRC:
            if (x.index or 0) != 0: refuse(f"asks for GPU {x.index}, and this machine has one")
            return REAL
        if type(x) is str and (x == SRC or x.startswith(SRC + ":")):
            return dev(Device(x))
        return x

    def virt(d):
        return VIRTUAL if type(d) is Device and d.type == real else d

    # ---- 1. every torch call: translate the device going in, and what the program sees coming out -----------------
    T_DEVICE = Tensor.device.__get__
    T_ISCUDA = getattr(Tensor, "is_" + SRC).__get__
    T_OTHER = {getattr(Tensor, "is_" + real).__get__}
    TO_GPU = getattr(Tensor, SRC, None)                             # Apple's has no such call
    LEGACY = {f"torch.{SRC}.%sTensor" % n: d for n, d in dict(Float=torch.float32, Half=torch.float16, BFloat16=torch.bfloat16,
              Double=torch.float64, Long=torch.int64, Int=torch.int32, Bool=torch.bool, Byte=torch.uint8).items()}

    WIDE = (torch.float64, torch.complex128)
    NO64 = ("float64", "complex128", "Double", "fp64")

    def wide(f, args, kw):
        """64-bit floats on a GPU that has none: do this call on the CPU, exactly, and keep 64-bit results there marked as
        "on the GPU". Everything else goes back to the GPU. Slower, never rounded."""
        R["cpu64"][getattr(f, "__name__", str(f))] = R["cpu64"].get(getattr(f, "__name__", str(f)), 0) + 1
        ins = [x for x in tree_flatten((args, kw))[0] if isinstance(x, Tensor)]
        moved = {id(x): x.cpu() for x in ins if T_DEVICE(x).type == real}
        toc = lambda x: moved.get(id(x), x) if isinstance(x, Tensor) else Device("cpu") if type(x) is Device and x.type == real else x
        r = f(*tree_map(toc, args), **tree_map(toc, kw))
        name = getattr(f, "__name__", "")
        if (name.endswith("_") and not name.endswith("__")) or name == "__setitem__" or name.startswith("__i") and name not in ("__invert__", "__index__", "__int__") or kw.get("out") is not None:
            for x in ins:                                          # written in place: put the new values back where they belong
                if id(x) in moved: x.detach().copy_(moved[id(x)].detach().to(x.dtype))
        back = {id(c): x for x in ins for i, c in moved.items() if i == id(x)}
        def out(t):
            if not isinstance(t, Tensor): return t
            if id(t) in back: return back[id(t)]
            if t.dtype not in WIDE: return t.to(REAL)
            if any(t is x for x in ins) and not getattr(t, "_anygpu", False): t = t.view_as(t)
            t._anygpu = True
            return t
        return tree_map(out, r)

    class Names(TorchFunctionMode):
        def __torch_function__(self, f, types_, args=(), kw=None):
            kw = kw or {}
            if f == T_DEVICE: return VIRTUAL if getattr(args[0], "_anygpu", False) else virt(f(*args, **kw))
            if f == T_ISCUDA: return getattr(args[0], "_anygpu", False) or T_DEVICE(args[0]).type == real
            if f is TO_GPU:
                d = kw.get("device", args[1] if len(args) > 1 else None)
                d = Device(SRC, d) if isinstance(d, int) else d
                f, args, kw = Tensor.to, (args[0], dev(d or VIRTUAL)), {"non_blocking": kw.get("non_blocking", False)}
            args, kw, direct = self.translate(f, args, kw)
            if direct is not None: return direct[0]
            marked = [x for x in tree_flatten((args, kw))[0] if isinstance(x, Tensor) and getattr(x, "_anygpu", False)]
            if marked:
                if f is Tensor.cpu or f is Tensor.to and any(str(a) == "cpu" for a in [*args[1:], kw.get("device")]):
                    return f(args[0].view_as(args[0]), *args[1:], **kw)
                return wide(f, args, kw)
            try:
                return f(*args, **kw)
            except (TypeError, RuntimeError) as e:
                if isinstance(e, Refused): raise
                if not any(w in str(e) for w in NO64):             # the program may swallow this, so remember it
                    R["errors"].append(f"{getattr(f, '__name__', f)}: {type(e).__name__}: {str(e)[:200]}") if len(R["errors"]) < 20 else None
                    raise
            return wide(f, args, kw)

        def translate(self, f, args, kw):
            """(args, kw, None) with real devices in them, or (.., .., (answer,)) when no torch call is needed."""
            if f in T_OTHER: return args, kw, (False,)
            if f is Device: return args, kw, (f(*args, **kw),)     # naming a device: the program keeps the one it asked for
            if f is Tensor.pin_memory and real == "mps": return args, kw, (args[0],)        # memory is already shared
            if f is Tensor.type:
                t = kw.get("dtype", args[1] if len(args) > 1 else None)
                if t is None: return args, kw, (f(*args, **kw).replace(f"torch.{real}." if real != "cuda" else "torch.cuda.", f"torch.{SRC}."),)
                if t in LEGACY: refuse(f"it converts to the legacy type {t}")
            if f is Tensor.__repr__: return args, kw, (f(*args, **kw).replace(f"device='{real}:0'", f"device='{SRC}:0'"),)
            args = tuple(dev(a) if type(a) in (Device, str) else a for a in args)
            for k in ("device", "map_location"):
                if k in kw: kw = {**kw, k: dev(kw[k])}
            return args, kw, None

    def enter():
        Names().__enter__()
    enter()
    boot = threading.Thread._bootstrap_inner        # torch's modes belong to one thread; give them to every thread
    def bootstrap(self):
        enter(); boot(self)
    threading.Thread._bootstrap_inner = bootstrap


    torch.compile = lambda model=None, **k: model if model is not None else (lambda m: m)
    note("torch.compile is ignored: the program runs uncompiled")
    away_patches(torch, real, REAL, dev)
    atexit.register(report, torch, real)
    hook = sys.excepthook
    def excepthook(t, e, tb):
        s = str(e)
        if t is not Refused:
            if isinstance(e, NotImplementedError) and real.upper() in s: R["refused"].append(s.split(".")[0][:200])
            elif isinstance(e, (ModuleNotFoundError,)): R["refused"].append(s)
            else: R["crashed"] = f"{t.__name__}: {s[:300]}"
        hook(t, e, tb)
    sys.excepthook = excepthook


def away_patches(torch, real, REAL, dev):
    backend = getattr(torch, real)
    parse = torch._C._nn._parse_to
    def _parse_to(*a, **k):
        d, *rest = parse(*[dev(x) if type(x) in (str, torch.device) else x for x in a], **{n: dev(v) for n, v in k.items()})
        return (dev(d) if d is not None else d, *rest)
    torch._C._nn._parse_to = _parse_to

    G = torch.Generator
    class Gen(type):
        def __call__(cls, device="cpu"): return G(device=dev(device))
        def __instancecheck__(cls, x): return isinstance(x, G)
    torch.Generator = Gen("Generator", (), {})
    HOME = "mps" if SRC == "mps" else SRC + ":0"                               # the name torch itself writes there
    def tag(s): return HOME if s.device.type == real else None              # files stay readable at home
    def untag(s, loc): return s.to(device=REAL) if isinstance(loc, str) and loc.startswith(SRC) else None
    torch.serialization.register_package(5, tag, untag)
    load = torch.load
    @functools.wraps(load)
    def tload(f, map_location=None, *a, **k):
        return load(f, dev(map_location) if not isinstance(map_location, dict) else {n: dev(v) for n, v in map_location.items()}, *a, **k)
    torch.load = torch.serialization.load = tload

    init = torch.amp.autocast_mode.autocast.__init__
    @functools.wraps(init)
    def ainit(self, device_type, *a, **k): init(self, real if str(device_type).startswith(SRC) else device_type, *a, **k)
    torch.amp.autocast_mode.autocast.__init__ = ainit
    for n in ("is_autocast_enabled", "get_autocast_dtype", "is_autocast_available", "set_autocast_enabled", "set_autocast_dtype"):
        if hasattr(torch, n):
            def w(*a, _f=getattr(torch, n)): return _f(*[real if x == SRC else x for x in a])
            setattr(torch, n, w)
    ginit = torch.amp.grad_scaler.GradScaler.__init__
    @functools.wraps(ginit)
    def sinit(self, device="cuda", *a, **k):
        ginit(self, real if str(device).startswith(SRC) else device, *a, **k)
    torch.amp.grad_scaler.GradScaler.__init__ = sinit

    c = getattr(torch, SRC)
    was = types.SimpleNamespace(**vars(backend))     # as they are now: a program may point one maker's function at the other's
    mem = (lambda *a, **k: was.current_allocated_memory()) if real == "mps" else (lambda *a, **k: was.memory_allocated())
    total = (lambda: was.recommended_max_memory()) if real == "mps" else (lambda: was.get_device_properties(0).total_memory)
    ok = dict(
        is_available=lambda: True, device_count=lambda: 1, current_device=lambda: 0, is_initialized=lambda: True, init=lambda: None,
        _lazy_init=lambda: None, set_device=lambda d: dev(torch.device(SRC, d) if isinstance(d, int) else d) and None,
        get_device_name=lambda *a, **k: f"any-gpu ({real})", synchronize=lambda *a, **k: was.synchronize(), empty_cache=lambda: was.empty_cache(),
        memory_allocated=mem, max_memory_allocated=mem, memory_reserved=mem, max_memory_reserved=mem, reset_peak_memory_stats=lambda *a, **k: None,
        reset_max_memory_allocated=lambda *a, **k: None, mem_get_info=lambda *a, **k: (total() - mem(), total()), ipc_collect=lambda: None,
        is_bf16_supported=lambda *a, **k: True, get_device_capability=lambda *a, **k: (8, 0), get_arch_list=lambda: [], _is_in_bad_fork=lambda: False,
        is_current_stream_capturing=lambda: False,
        get_device_properties=lambda *a, **k: types.SimpleNamespace(name=f"any-gpu ({real})", total_memory=total(), major=8, minor=0, multi_processor_count=1),
    )
    here = lambda n: isinstance(getattr(backend, n, None), types.FunctionType)          # same call exists on the real GPU: use it
    for n in ("memory_allocated", "max_memory_allocated", "memory_reserved", "max_memory_reserved", "reset_peak_memory_stats", "mem_get_info",
              "get_device_properties", "memory_stats", "synchronize"):
        if here(n): ok[n] = lambda *a, _f=getattr(backend, n), **k: _f()
    s = lambda x: was.manual_seed(int(x))
    ok.update(manual_seed=s, manual_seed_all=s, seed=lambda: was.seed(), seed_all=lambda: was.seed(), initial_seed=torch.initial_seed,
              get_rng_state=lambda *a, **k: was.get_rng_state(), set_rng_state=lambda st, *a, **k: was.set_rng_state(st))
    ok.update(get_rng_state_all=lambda: [ok["get_rng_state"]()], set_rng_state_all=lambda states: ok["set_rng_state"](states[0]))
    for n in ok:
        if hasattr(getattr(c, "random", None), n): setattr(c.random, n, ok[n])            # some programs call it there
    for n in dir(c):
        v = getattr(c, n)
        if n in ok: setattr(c, n, ok[n])
        elif isinstance(v, types.FunctionType) and not n.startswith("_") and v.__module__.startswith("torch." + SRC):

            def gone(*a, _n=n, **k): refuse(f"it calls torch.{SRC}.{_n}, which has no equivalent here")
            setattr(c, n, functools.wraps(v)(gone))
    if SRC == "cuda": torch.version.cuda = torch.version.cuda or "0.0"
    caller = lambda: sys._getframe(2).f_globals.get("__name__", "").split(".")[0]
    hide = lambda f, answer: functools.wraps(f)(lambda *a, **k: f(*a, **k) if caller() in ("torch", *NATIVE) else answer)
    c.is_available = lambda: caller() not in NATIVE
    owner = torch.backends.mps if real == "mps" else backend            # as at home: no other maker's GPU here
    owner.is_available = hide(owner.is_available, False)
    if hasattr(torch, "accelerator"):
        torch.accelerator.current_accelerator = hide(torch.accelerator.current_accelerator, torch.device(SRC))
    import warnings
    show = warnings.showwarning
    def sw(m, *a, **k):
        s = str(m)
        if "fall back to run on the CPU" in s: R["cpu_ops"][s.split("'")[1]] = 1
        show(m, *a, **k)
    warnings.showwarning = sw


def report(torch, real):
    R["seconds"] = round(time.time() - T0, 2)
    if LOG:
        os.makedirs(LOG, exist_ok=True)
        with open(os.path.join(LOG, f"{os.getpid()}.json"), "w") as f: json.dump(R, f, indent=1)
