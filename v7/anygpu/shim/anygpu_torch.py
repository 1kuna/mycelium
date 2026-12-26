"""Run a PyTorch program written for one maker's GPU on the GPU this machine has, and say so when it can't.

The program keeps seeing the GPU it was written for (its name on tensors and in saved files, its torch.cuda, torch.xpu or
torch.mps, no other GPU present). Torch underneath gets the real one: cuda, xpu or mps.

ANYGPU_FROM    the GPU the program was written for: cuda (default), xpu or metal.

ANYGPU=run     translate, and run some operations on the CPU too and compare: the first of each kind, then drawn ones. A wrong
               one ends the process there and then: a program could catch an exception, or only lose a thread to it.
ANYGPU=check   also: draw random numbers the same way on every machine, compare to the end, and go on after a wrong operation.
               Works on the original CUDA machine as well.
ANYGPU_JITTER  (check only) add noise the size of right rounding on this GPU, to learn how much the program's answer moves by itself.
ANYGPU_LOG     folder for one JSON report per process, and for "room": the memory the job was granted and holds, in bytes.
ANYGPU_FAULT   (test only) "name=0.01": make operations with that in their name 1% wrong on the GPU, to prove the check catches it.
"""
import atexit, collections, ctypes, errno, functools, itertools, json, math, os, re, signal, sys, threading, time, traceback, types

MODE = os.environ.get("ANYGPU", "run")
CHECK = MODE == "check"
JITTER = float(os.environ.get("ANYGPU_JITTER", 0))
SRC = os.environ.get("ANYGPU_FROM", "cuda").replace("metal", "mps")      # PyTorch's name for it
FAULT, _, FAULT_BY = os.environ.get("ANYGPU_FAULT", "").partition("=")
FAULT_BY = float(FAULT_BY or .05)
LOG = os.environ.get("ANYGPU_LOG")
WRONG = None        # (test only) an operation's name and what to do to its answer
R = {"mode": MODE, "jitter": JITTER, "argv": sys.argv[:1], "refused": [], "cpu_ops": {}, "checked": {}, "check_skipped": {},
     "mismatch": [], "cpu64": {}, "random_ops": 0, "notes": [], "errors": [], "gpu_ops": 0, "blank": {}, "used": {}}
T0 = time.time()
COUNTS = ("refused", "mismatch", "checked", "gpu_ops", "random_ops", "check_skipped", "blank", "used")
BEFORE = json.dumps(R)     # nothing seen yet


class Refused(RuntimeError):
    pass


NATIVE = ("bitsandbytes",)   # libraries with their own code for every maker's GPU: they must see the real one to pick it

END, ending, writing = os._exit, threading.Lock(), threading.RLock()
begun, more, told_at = None, {}, 0.0         # this start's file, and what was counted since the last line in it
spare = None                                 # a file handle held for this: a program may use all there are

def put(name, line, new=False):
    """one more line at the end of a file in LOG, which has to be there already unless it is new. Says whether all of it went in"""
    global spare
    def one():
        fd = os.open(os.path.join(LOG, name), os.O_WRONLY | os.O_APPEND | os.O_CREAT * new, 0o644)
        try: return os.write(fd, line) == len(line)
        finally: os.close(fd)
    here = os.stat(LOG)
    def ours(): f = os.fstat(spare); return (f.st_dev, f.st_ino) == (here.st_dev, here.st_ino)      # the program may have closed it, and the number be its own by now
    try: return one()
    except OSError as e:
        if e.errno not in (errno.EMFILE, errno.ENFILE) or spare is None or not ours(): raise
        os.close(spare); spare = None
        return one()
    finally:
        if spare is None:
            try: spare = os.open(LOG, os.O_RDONLY)
            except OSError: pass

def tell(**seen):
    """Write down what this process just saw, a line for each thing: it stands whatever ends the process. A line cut off, or an empty
    .cut, says that something may be missing. Each start of a process has its own file, also after exec, which keeps the number, and
    the file "starts" names them all, so that one taken away is missed."""
    global begun
    if not LOG: return
    try:
        with writing:
            new = not begun
            if new: begun, seen = f"{os.getpid()}-{time.time_ns()}.jsonl", {"begun": [MODE, *sys.argv[:1]], **seen}
            if (not new or put("starts", f"{begun}\n".encode())) and put(begun, (json.dumps(seen) + "\n").encode(), new): return
        why = "no room"
    except Exception as e: why = e
    # Nobody may take the result of a run that could not say what it saw.
    try: os.write(2, f"any-gpu: could not write what it saw: {why}\n".encode()); os.mkdir(os.path.join(LOG, f"{os.getpid()}.cut"))      # a folder needs no file handle
    finally: END(1)

def count(what, op):
    """one more call of an operation. The first is written at once, the rest together now and then: only a killed process loses some of those"""
    global told_at
    R[what][op] = R[what].get(op, 0) + 1; now = time.time()
    if R[what][op] == 1: return tell(**{what: {op: 1}})
    with writing: some = more.setdefault(what, {}); some[op] = some.get(op, 0) + 1
    if now - told_at > max(5, .01 * (now - T0)): told_at = now; tell_counts()

def tell_counts():
    with writing: some = dict(more); more.clear()
    if some: tell(**some)

def refuse(why):
    R["refused"].append(why)
    if CHECK: tell(refused=why); raise Refused("any-gpu: this program can't run here: " + why)
    # Nothing it does from here on counts, so nothing of it runs: no other thread, no handler, no save on the way out.
    ending.acquire()                                               # for good: whoever comes second waits for the end
    try: tell(refused=why); os.write(2, f"{''.join(traceback.format_stack()[:-1])}any-gpu: this program can't run here: {why}\n".encode())
    finally: END(1)


def note(s):
    if s not in R["notes"]:
        R["notes"].append(s)


def install(torch):
    from torch.overrides import TorchFunctionMode
    from torch.utils._python_dispatch import TorchDispatchMode, _get_current_dispatch_mode, _len_torch_dispatch_stack
    from torch.utils._pytree import tree_map, tree_flatten

    if SRC == "xpu" and hasattr(torch, "xpu") and torch.xpu.is_available(): real = "xpu"
    elif torch.cuda.is_available():
        real = "cuda"
    elif hasattr(torch, "xpu") and torch.xpu.is_available():
        real = "xpu"
    elif torch.backends.mps.is_available():
        real = "mps"
    else:
        note("no GPU here"); return
    R["target"] = real; R["from"] = SRC; R["torch"] = torch.__version__
    away = real != SRC                     # the program is not on its own kind of GPU
    if away: os.environ.setdefault("DISABLE_KERNEL_MAPPING", "1")      # Hugging Face kernels: keep the model's own layers, not ones built for one maker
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
    T_OTHER = {getattr(Tensor, "is_" + real).__get__} if away else set()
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
            if not CHECK: look(f, args)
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

    # ---- 2. every operation that reaches a device (forward and backward): random numbers, checks, gaps -----------
    cpu_gen = torch.Generator(); cpu_gen.manual_seed(torch.initial_seed() % 2**63)
    seen, states, lock = {}, {}, threading.Lock()
    if real == "cuda" and SRC != "cuda":                           # NVIDIA's shorter number format: the settings do nothing on the GPU this was written for
        torch.backends.cudnn.allow_tf32 = torch.backends.cuda.matmul.allow_tf32 = False
        torch.set_float32_matmul_precision("highest")
        ignore = lambda *_: note("a request for NVIDIA's shorter number format was ignored, as at home")
        type(torch.backends.cudnn).__dict__["allow_tf32"].setter = ignore
        torch._C._set_cudnn_allow_tf32 = torch._C._set_cublas_allow_tf32 = torch._C._set_float32_matmul_precision = ignore
    NO_VALUE = ("empty", "new_empty", "empty_like", "empty_strided", "new_empty_strided", "resize_", "resize_as_", "set_", "record_stream", "_pin_memory", "is_pinned",
                "_unsafe_view", "_has_compatible_shallow_copy_type", "random_", "lift_fresh", "_assert_async", "_assert_scalar", "_assert_tensor_metadata", "_linalg_check_errors")
    CONSTANT = re.compile(r"aten::(?:new_)?(?:zeros?|ones|full|fill|scalar_tensor)(?:_like)?_?$")      # one number all over, whatever the data
    PIECES = re.compile(r"aten::(?:_?linalg_)?(svd|svdvals|eigh|eigvalsh|qr|lu_factor|lu_factor_ex|lu|inv_ex|solve_ex)$")      # a matrix taken apart, or solved: see pieces
    NOT_UNIQUE = ("lstsq", "geqrf", "linalg_eig", "lobpcg")          # equally right answers differ (signs, order)
    PICKS = ("sort", "topk", "argmax", "argmin", "max", "min", "median", "nanmedian", "mode", "kthvalue", "cummax", "cummin")
    NOISY = ("mm", "conv", "attention", "matmul", "linear", "softmax", "layer_norm", "batch_norm", "lstm", "gru")
    EPS = {torch.float32: 2**-24, torch.float16: 2**-11, torch.bfloat16: 2**-8,
           torch.complex64: 2**-24, torch.complex32: 2**-11}                              # one rounding step, relative
    amp = R.setdefault("noise", {})                                                       # operation and number format: the rounding each output of a right one has here (see jit)
    def kind(name, out): return " ".join([name, *(str(x.dtype)[6:] for x in tree_flatten(out)[0] if is_t(x))][:2])
    def plain_level(t): return steps(t)[0] * EPS[t] * (1 if t is torch.float32 else 3**-.5) if t in EPS else 0      # rounding one number: in 16 bits it is spread evenly within a step
    def rms(x): return x.square().mean().sqrt().item() if x.numel() else 0.0
    def outputs(out, args, kw, wrote, schema):                      # what an operation gave: its results, and what it wrote in place
        put = [args[i] if i < len(args) else kw.get(schema.arguments[i].name) for i in wrote]
        if isinstance(out, (bool, int, float)): out = torch.tensor(out, dtype=args[0].dtype if type(out) is float else None)      # .item(): a number for the program itself
        at = next((i for i, a in enumerate(schema.arguments) if a.name == "output_mask"), None) if schema and "_rnn" not in schema.name else None
        mask = None if at is None else args[at] if at < len(args) else kw.get("output_mask")
        if mask and len(mask) == len(out): out = [x for x, wanted in zip(out, mask) if wanted]      # some processors work out more than that
        given = [x for x in tree_flatten(out)[0] if is_t(x)]; had = {id(x) for x in given}
        return given + [x for x in {id(x): x for x in tree_flatten(put)[0] if is_t(x)}.values() if id(x) not in had]
    def written(schema): return [i for i, a in enumerate(schema.arguments) if a.alias_info is not None and a.alias_info.is_write
                                 or a.name in ("running_mean", "running_var") and "backward" not in schema.name]     # PyTorch doesn't say that these are written
    def results(out, args, kw, wrote, schema):
        got = outputs(out, args, kw, wrote, schema)
        return got[:1] + got[4:] if schema.name == "aten::cudnn_batch_norm" else got
    def signs(x, gen):
        """a random 1 or -1 for every number of x: each random number has 63 of them, as drawing takes most of a check's time"""
        n = x.numel(); many = torch.randint(-2**63, 2**63 - 1, (n // 63 + 1, 1), generator=gen) >> torch.arange(63) & 1
        return many.flatten()[:n].view(x.shape).to(torch.float64).mul_(2).sub_(1)
    def exact(run, args, kw, step=0, to=torch.float64, seed=1):
        """run's outputs from its arguments in a longer number format, as good as exact, or in their own (to=None); with step,
        every value moved up or down by that much first. None where the CPU can't."""
        if not CHECK and time.time() < hush: raise InterruptedError("the program was told to stop")
        memo, gen = {}, torch.Generator().manual_seed(seed)
        longer = {d: d if to is None else torch.complex128 if d.is_complex else to for d in EPS}
        def one(x):
            y = x.to(longer.get(x.dtype, x.dtype), copy=True)
            return y.mul_(signs(y, gen).mul_(step).add_(1)) if step and (x.dtype in longer or x.dtype in WIDE) else y
        def once(x):
            if is_t(x): return memo.setdefault(id(x), once_each(x, one)) if id(x) not in memo else memo[id(x)]
            if type(x) is float and step: return x * (1 + step * signs(torch.zeros(()), gen).item())      # a GPU rounds a setting too: of 1 - 0.999 that is a lot
            return longer.get(x, x) if isinstance(x, torch.dtype) else x
        a, k = tree_map(once, args), tree_map(once, kw)
        try: return run(*a, **k)
        except Exception: return None
    # This GPU measures its own rounding, in steps, with made-up numbers: on long sums and products, which lose the most, and on
    # work done in the program's own 16-bit format, which is rounded to it several times on the way. An error that
    # comes back when the inputs move by a hair isn't rounding and doesn't count, and it takes the upper tenth of the rest, so a
    # wrong operation can't move it. A new kind of GPU therefore needs nothing.
    A = torch.ops.aten; plain2d = None, [1, 1], [0, 0], [1, 1], False, [0, 0], 1
    SUMS = [(A.mm, (64, 512), (512, 64)), (A.bmm, (4, 32, 512), (4, 512, 32)), (A.addmm, (32, 48), (32, 512), (512, 48)), (A.conv2d, (2, 64, 16, 16), (16, 64, 3, 3)),
            (A.scaled_dot_product_attention, (2, 4, 32, 32), (2, 4, 32, 32), (2, 4, 32, 32)), (A.softmax, (32, 500), -1), (A.cumsum, (32, 2000), 1),
            *((A.convolution_backward, (2, 8, n - 2, n - 2), (2, 16, n, n), (8, 16, 3, 3), *plain2d, [False, True, False]) for n in (32, 64, 96))]
    layer = lambda *n: (A.native_layer_norm_backward, n, n, [n[1]], (n[0], 1), (n[0], 1), n[1:], n[1:], [True, False, False])
    batch = lambda *n: (A.native_batch_norm_backward, n, n, None, None, None, n[1:2], n[1:2], True, 1e-5, [True, False, False])
    COARSE = [layer(32, 64), layer(32, 384), layer(32, 1000), batch(1, 16, 20, 20), batch(8, 16, 10, 10), (A.gelu_backward, (64, 200), (64, 200)), (A.cumsum, (32, 100), 1), (A.cumsum, (32, 400), 1)]
    # Some GPUs take a shortcut for small windows over many channels (NVIDIA's Winograd) that rounds ten times as much. Convolutions
    # may have that: no other operation gets this much.
    CONVS = [(A.convolution, (2, c, n, n), (c // k, c, 3, 3), None, [1, 1], [1, 1], *plain2d[3:]) for c, n, k in ((64, 20, 2), (64, 16, 1), (128, 32, 1), (256, 14, 1))]
    CONVS += [(A.convolution_backward, (2, 64, 32, 32), (2, 64, 32, 32), (64, 64, 3, 3), None, [1, 1], [1, 1], *plain2d[3:], [False, True, False])]
    LONG = {}                                                       # rounding adds up over a long sum, and more over a longer one
    def long(n, x=None, dim=0):
        """right long sums of at least about n numbers, or running sums as long as those of x along dim and laid out like them: some GPUs
        add those up one by one, but not along the last dimension"""
        n = min(n, 2**24) if x is not None else 2 ** min(17, max(10, n.bit_length() - 1)); wide = min(256, max(32, 2**20 // n))
        if x is None: made = [(A.mm, (wide, m), (m, wide)) for m in (n, n * 3 // 2)]
        else: some = max(2, min(x.numel() // x.shape[dim], 2**20 // n)); made = [(A.cumsum, (n,), 0) if x.dim() == 1 else (A.cumsum, (some, n), 1) if dim % x.dim() == x.dim() - 1 else (A.cumsum, (n, some), 0)]
        return LONG.setdefault("sums of %d" % n if x is None else "running sums of %s" % (made[0][1:],), made)
    level, tuned = {}, 0.0                                         # and the seconds that took: once in a run, so no drawn check pays for it
    def steps(dtype, known=SUMS):
        """(typical, worst) rounding of a right operation here, in steps: of all its numbers together, and of its worst one."""
        if known is SUMS and dtype is not torch.float32: return 1, 1                  # worked out in 32 bits and rounded once: a step at most
        far_sum = next((" " + what for what, x in LONG.items() if x is known), "")
        key = str(dtype)[6:] + (" sums" if known is COARSE else " convolutions" if known is CONVS else far_sum)
        if key in level: return level[key]
        nonlocal tuned; start = time.time()
        gen, typical, worst, eps = torch.Generator().manual_seed(0), [], [], EPS[dtype]
        for (f, *shape), far in itertools.product(known, (0, 3)):  # numbers around zero, and far from it
            x = [(torch.randn(a, generator=gen) + far).to(dtype) if type(a) is tuple else a for a in shape]
            if "norm" in str(f):                                    # these want the average and spread of their own input
                a, d = (3, [1]) if "layer" in str(f) else (5, [0, 2, 3]); y = x[1].double()
                x[a:a + 2] = [t.reshape(x[a].shape).to(dtype) for t in (y.mean(d), (y.var(d, correction=0) + 1e-5).rsqrt())]
            run = lambda *a: outputs(f(*a), a, {}, [], None)[:1]
            def error(x):
                ref = exact(run, x, {}); return flat64(here(f._qualified_op_name, run(*(a.to(REAL) if is_t(a) else a for a in x)), x)[0]) - ref[0], ref
            try:
                off, ref = error(x)
                again = error([(a * (1 + (2**-10 if far_sum else 4 * eps) * signs(a, gen))).to(dtype) if is_t(a) else a for a in x])[0]
                each = (lambda e: e.view(shape[0]).diff(dim=shape[1])) if "running" in far_sum else lambda e: e      # what each number added: a few running sums drift alike by chance
                if (each(off) * each(again)).sum().abs() > .5 * each(off).norm() * each(again).norm(): continue      # rounding is new each time (for a long sum only after a larger move), a wrong operation makes the same error again
            except InterruptedError: raise
            except Exception: continue
            r = ref[0]; unit = torch.maximum(eps * r.abs(), (eps if known is COARSE else 2**-24) * sensitivity(run, x, {}, ref, 8)[0].sqrt())
            ok = off.isfinite() & (unit > 2 * torch.finfo(dtype).tiny)
            if not ok.any(): continue
            off = (off / unit)[ok].abs(); typical.append(rms(off)); worst.append(off.max().item())
        level[key] = [max(1, sorted(xs)[len(xs) * 9 // 10]) if xs else 1 for xs in (typical, worst)]
        R.setdefault("rounding", {})[key] = [round(x, 3) for x in level[key]]; tuned += time.time() - start
        return level[key]
    def here(name, out, args):                                      # (test only) with the planted error
        if WRONG and name.split("::")[1].endswith(WRONG[0]): out = WRONG[1](out[0], args); out = [out]
        return faulty(name, out)
    def faulty(name, out): return tree_map(lambda x: x.mul(1 + FAULT_BY) if is_t(x) and x.is_floating_point() else x, out) if FAULT and FAULT in name else out
    def home_error(f, name, args, kw, ref):
        """NVIDIA rounds the inputs of convolutions to TF32 unless told not to, and of matrix products when told to. The known-good answer has that error in it."""
        if SRC != "cuda" or not (("conv" in name and torch.backends.cudnn.allow_tf32) or (("mm" in name or "linear" in name or "attention" in name) and (torch.backends.cuda.matmul.allow_tf32 or torch.get_float32_matmul_precision() != "highest"))): return 0
        short = lambda x: (x.view(torch.int32) + 0x1000 & ~0x1FFF).view(torch.float32) if is_t(x) and x.dtype is torch.float32 and x.numel() else x
        try: g, r = flat64(f(*tree_map(short, args), **tree_map(short, kw))), flat64(ref[0])
        except Exception as e: note(f"could not measure TF32 for {name} ({type(e).__name__})"); return 0
        ok = g.isfinite() & r.isfinite()
        return rms(g[ok] - r[ok]) / (rms(r[ok]) or 1)
    MAX = 2**30                                                    # bytes copied for one check of ANYGPU=check, which has no other limit on its time

    def finished():
        """wait for the GPU. Apple's own call for it can crash a program whose other threads use the GPU (PyTorch 2.11); bringing a number back waits too"""
        torch.zeros((), device=REAL).cpu() if real == "mps" else getattr(torch, real).synchronize()
    def is_t(x): return isinstance(x, Tensor)
    def on_gpu(x): return is_t(x) and T_DEVICE(x).type == real
    def kept(x): return tuple(slice(0, 1) if step == 0 else slice(None) for step in x.stride())      # a table spread over the others holds one row
    def held_in(x): return x[kept(x)].numel()
    def once_each(x, do): return do(x[kept(x)]).expand(x.shape) if x.layout is torch.strided and not x.is_nested and 0 in x.stride() and x.numel() else do(x)
    def cpu(x): return once_each(x.detach(), lambda x: x.cpu().clone()) if is_t(x) else (Device("cpu") if type(x) is Device else x)

    def sig(f, flat):
        """(the kind of call: its operation, formats and rough sizes; what else differs between calls of a kind). A learning rate
        that changes with every step must not have every step checked, so only some of the second are."""
        o, more = [str(f)], []
        for x in flat:
            if is_t(x):
                if x.is_nested: o.append((x.dtype, "nested")); continue
                n = x.numel()
                o.append((x.dtype, x.dim(), x.is_contiguous(), n.bit_length() // 4, T_DEVICE(x).type))
                if x.layout is torch.strided: more.append((x.storage_offset() > 0, tuple(sorted(range(x.dim()), key=x.stride().__getitem__)) if not x.is_contiguous() else 0))
            elif isinstance(x, (bool, str)) or x is None: o.append(x)
            elif isinstance(x, torch.dtype): o.append(str(x))
            elif isinstance(x, int): o.append(x if abs(x) <= 8 else (x < 0, x.bit_length()))     # a dimension or a stride matters exactly, a size roughly
            elif isinstance(x, float): more.append(x)
        return tuple(o), tuple(more)

    def beside(x):
        """the memory around a part that is written in place: up to 64 MB on either side of it, and 1 MB in a run. None if x is all there is"""
        if x.layout is not torch.strided or x.is_nested or not x.numel(): return None
        all_, first = x.untyped_storage().nbytes() // x.element_size(), x.storage_offset()
        last = first + sum((n - 1) * step for n, step in zip(x.shape, x.stride())) + 1; near = (2**26 if CHECK else 2**20) // x.element_size()
        if x.numel() >= all_: return None
        low = max(0, first - near); n = min(all_, last + near) - low
        return x.new_empty(0).set_(x.untyped_storage(), low, (n,), (1,)), (x.shape, x.stride(), first - low)
    def bits(x): return (torch.view_as_real(x.resolve_conj()) if x.is_complex() else x).reshape(-1).clone(memory_format=torch.contiguous_format).view(torch.uint8)
    def same_place(x): return x.untyped_storage().data_ptr()
    def spilled(around, wrote):
        """how many bytes an operation changed beside the parts it was to write. around: each one's memory, the part, and what was there"""
        n = 0
        for (memory, (shape, stride, at)), was in around:
            now = memory.cpu(); was.as_strided(shape, stride, at).copy_(now.as_strided(shape, stride, at))
            for x in wrote.values():                                # others of a list may lie beside it
                if x.numel() and x.dtype == memory.dtype and same_place(x) == same_place(memory):
                    low = x.storage_offset() - memory.storage_offset(); high = low + sum((n - 1) * step for n, step in zip(x.shape, x.stride())) + 1
                    if low != at: low, high = max(low, 0), max(high, 0); was[low:high] = now[low:high]
            n += (bits(was) != bits(now)).sum().item()
        return n

    LOOSE = .1                                                      # an answer that could be off by this share and pass is not judged
    SAMPLES = 9                                                     # calls checked of one kind
    MARGIN = 3                                                      # as for a whole answer: how far past right rounding is too far
    TAIL = 3                                                        # rounding one number has a firm limit; what adds up over many has rare extremes
    def flat64(x):
        """a tensor as 64-bit real numbers on the CPU"""
        x = x.detach().cpu(); x = torch.view_as_real(x.resolve_conj()) if x.is_complex() else x
        return x.to(torch.float64)
    def allowance(r, reach, loss, kind, inner, which, tail):
        """How far each number of a right answer r may be off: what this GPU loses in rounding that number, or in what it was made
        from (reach: how much the number moves with its own inputs, and how large the numbers on the way are), or what the CPU loses on it, whichever is most. No number
        gets room from a neighbour."""
        a = steps(kind)[which] * EPS[kind] * r.abs() + 2 * EPS[kind] * torch.finfo(kind).tiny                  # and the last step of the smallest numbers
        for (dtype, known), x in zip((inner, (torch.float32, SUMS)), reach):
            if x is not None: a = torch.maximum(a, (1, tail)[which] * steps(dtype, known)[which] * EPS[dtype] * x)
        return torch.maximum(a, loss)
    chance = False                                                  # few numbers were refused, which a poor guess at their room could explain
    def same(r):
        """whether an answer says nothing, being one number all over: a wrong operation gives that too"""
        return r.numel() == 0 or bool((r == r.flatten()[0]).all()) and (r.numel() > 1 or not r.any()) or (r.is_floating_point() or r.is_complex()) and not r.isfinite().any()
    def compare(name, got, want, ref, reach, loss, inner, hidden=None, coarse=False, single=False, gone=None):
        """(what differs or '', the rounding of each right output: relative, and as it is, and how large an error in each may
        be and still pass, as a share of the answer itself: where the terms of a sum cancel, or are too small for the number format,
        that can be all of it). got is this GPU's answer, want the CPU's in the same number format and ref the exact one. coarse: every step on the way may have been rounded to the program's own
        format, which leaves much room. But then the difference must look like rounding: it doesn't lean with the answer, and no
        number stands out."""
        nonlocal chance
        room, slack = [(0.0, 0.0)] * len(got), [0.0] * len(got)
        for i, (a, w, r) in enumerate(zip(got, want, ref)):
            if i and not (a.numel() and w.numel()): continue        # room to work in, which only one of them needs
            if a.shape != w.shape: return f"output {i} shape {tuple(a.shape)} vs {tuple(w.shape)}", room, slack
            if a.dtype != w.dtype and not (i and "norm" in name): return f"output {i} is in {str(a.dtype)[6:]}, not {str(w.dtype)[6:]}", room, slack
            if a.numel() == 0: continue
            if not (a.dtype.is_floating_point or a.dtype.is_complex):
                bad = (a.cpu() != w).sum().item()
                if bad: return f"output {i}: {bad} of {w.numel()} integers differ", room, slack
                continue
            kind = a.dtype.to_real()
            short = flat64(r.to(a.dtype)); a, w, r = flat64(a), flat64(w), flat64(r)
            sort = lambda x: x.isnan() * 1 + (x == math.inf) * 2 + (x == -math.inf) * 3
            if ((sort(a) != sort(short)) & (sort(a) != sort(w))).any(): return f"output {i}: infinities or NaNs in different places", room, slack
            fin = torch.isfinite(a) & torch.isfinite(short)
            if not fin.any(): continue
            if kind not in EPS: kind = torch.float32
            pick = lambda x: (x.sum(-1, keepdim=True).expand(x.shape) if got[i].is_complex() else x)[fin].sqrt().nan_to_num(0, 0, 0)      # a complex number is one number: rounding turns it a little
            most = pick(r.square()); a, r = a[fin], r[fin]; size = rms(r)
            off = (a - r).abs(); off[(a == 0) & (r.abs() < torch.finfo(torch.float32).tiny)] = 0      # a GPU may turn the smallest numbers into zero
            near = hidden[i][fin] if hidden and hidden[i] is not None else None
            fair = [allowance(most, (reach and pick(reach[i]), near), pick(loss[i]), kind, inner, k, 1 if single else TAIL) for k in (0, 1)]
            # What right rounding typically does to these numbers, for the noise runs: nothing to a copy, and in 16 bits less than the most it can.
            under = gone[i][fin] / MARGIN if gone and gone[i] is not None else torch.zeros_like(r)
            lost = min(rms((w[fin] - r).nan_to_num(0, 0, 0)) / size, 3**-.5 * EPS[kind]) if size else 0
            if lost: lost = rms(fair[0]) / size if kind is torch.float32 else max(lost, rms(allowance(0 * most, (reach and pick(reach[i]), near), 0 * most, kind, inner, 0, 1)) / size)
            room[i] = lost, lost * size
            plainly, fair = fair, [x + under for x in fair]
            few = lambda x, y: rms(x / y[0]) / math.sqrt(1 + (y[1] / y[0]).nan_to_num(0, 0, 0).max().item() ** 2 / x.numel())      # one number of a few may come out as the worst of many does
            had = few(off, fair), (off / fair[1]).max().item()
            # The very numbers the CPU got are right, unless they are one number, such as a zero that both formats made of a small one.
            if r.any() and (same(a) or not torch.equal(a, w[fin])): slack[i] = sum(MARGIN / max(few(r.abs(), x), (r.abs() / x[1]).max().item(), 1e-300) for x in (plainly, [under + 1e-300] * 2))
            if coarse or near is not None:      # more room than the answer's own size gives: then it must look like rounding
                # A number that can be lost altogether says nothing about that.
                sure = (r.abs() > 0) if coarse else (r.abs() > 10 * fair[0]); z, n = (off / fair[0])[sure], (r / fair[0])[sure]
                leans = (((a - r) / fair[0])[sure] * n).sum().item() / max(n.square().sum().item(), 1e-300)
                alike = 5 / max(z.numel(), 1) ** .5 * rms(z) / max(rms(n), 1e-300)          # how far chance alone leans
                steady = EPS[kind] if coarse else MARGIN * steps(kind)[0] * EPS[kind] + 2**-24 * rms(near[sure]) / max(rms(r[sure]), 1e-300)     # rounding a sum may favour one side, by less than a step
                steady += MARGIN * (under / fair[0])[sure].mul(n.abs()).sum().item() / max(n.square().sum().item(), 1e-300)      # what was too small for the format only makes an answer smaller
                if abs(leans) > max(steady, alike): return f"output {i}: {leans:+.2%} off as a whole, which rounding is not", room, slack
                if coarse and z.numel() and z.max().item() > max(MARGIN, 12 * had[0]): return f"output {i}: {off[z.argmax()].item():.2g} off in one place, far more than elsewhere", room, slack
            if max(had) > MARGIN:
                chance = chance or (off / fair[1] > MARGIN).sum().item() <= max(20, .05 * r.numel())
                k = (off / fair[1]).argmax()
                return f"output {i}: off by {had[0]:.2g} times right rounding here, {had[1]:.2g} at worst ({a[k].item():.6g} for {r[k].item():.6g}); {MARGIN} is allowed", room, slack
        return "", room, slack
    def close(got, ref, given):
        """whether every number is as near as rounding it alone allows, as most right answers are, and if not, which numbers of each large
        output to look at closer: the thousand worst and some at random"""
        fine, closer = True, []
        for a, r in zip(got, ref):
            closer.append(None)
            if a.shape != r.shape or a.is_complex(): fine = False; continue
            if a.dtype not in EPS: fine = fine and torch.equal(a.cpu(), r.to(a.dtype)); continue
            typical, worst = steps(a.dtype); eps, a, r = EPS[a.dtype], flat64(a).flatten(), flat64(r).flatten()
            if not a.numel(): continue
            off = (a - r).abs_().div_(r.abs().add_(2 * torch.finfo(torch.float32).tiny).mul_(eps))
            if off.max() <= MARGIN * worst and rms(off) <= MARGIN * typical and (not given or got[len(closer) - 1].dtype in given): continue      # never so with a NaN
            fine = False
            if a.numel() > 2**17: closer[-1] = torch.cat([off.nan_to_num_(math.inf).topk(1000).indices, torch.randint(a.numel(), (2**16,), generator=pick_gen)])
        return fine, closer if all(a.dtype in EPS for a in got) else [None] * len(got)
    pick_gen = torch.Generator()
    def sensitivity(run, args, kw, ref, tries):
        """how much each exact output moves with its own inputs, squared: for a relative change of 1, from one far too small to
        matter. Where it jumps instead, as when rounding to whole numbers, rounding explains nothing, so that counts as zero."""
        out, tiny = [torch.zeros_like(flat64(r)) for r in ref], 2**-30
        for k in range(tries):
            up, down = (exact(run, args, kw, h, seed=k) for h in (tiny, -tiny))
            if not up or not down: continue
            for o, u, d, r in zip(out, up, down, ref):
                if not (r.is_floating_point() or r.is_complex()) or u.shape != r.shape or d.shape != r.shape: continue
                u, d, r = flat64(u), flat64(d), flat64(r); by = (u - d) / 2
                o += torch.where((u + d - 2 * r).abs() <= by.abs(), by / tiny, 0).nan_to_num(0, 0, 0).square() / tries
        return out
    def own_loss(run, args, kw, first, tries=4):
        """what the CPU itself loses in the same number format, squared, over the given inputs (first) and some a rounding step or two away"""
        total = [x.clone() for x in first]; n = 1
        for k in range(tries):
            gen = torch.Generator().manual_seed(k); memo = {}
            def near(x):
                if not is_t(x) or x.dtype not in EPS: return x
                return memo.setdefault(id(x), x * (1 + 2 * EPS[x.dtype] * signs(x, gen)).to(x.dtype))
            a, k2 = tree_map(near, args), tree_map(near, kw); w, r = exact(run, a, k2, to=None), exact(run, a, k2)
            if not w or not r or any(x.shape != y.shape for x, y in zip(w, first) if not x.is_complex()): continue
            n += 1
            for t, x, y in zip(total, w, r): t += (flat64(x) - flat64(y)).square()
        return [t / n for t in total]
    def terms(op, named, ref):
        """How large the numbers are that a formula adds up on the way, where they can be far larger than its answer: e^x - 1 loses
        a small x beside the 1, on any GPU. Only such formulas are here. Others, such as e^x itself, have to be right however
        small the answer is."""
        x, r, grad = named.get("self"), flat64(ref), named.get("grad_output")
        if op == "_log_softmax": return 1 + flat64(x).abs() + (flat64(x) - r).abs()      # x minus the logarithm of a sum
        if op == "lerp": return flat64(x).abs() + flat64(named.get("end", named.get("tensors1"))).abs()             # some go from the end back to the start
        if op == "_log_softmax_backward_data": return flat64(grad).abs() + (flat64(grad) - r).abs()          # less e^x times a sum, and that is all of it where e^x is almost 1
        if "sumexp" in op: return 1 + r.abs()                                            # rounding a sum moves its logarithm by as much
        if m := re.fullmatch(r"_?upsample_(?:linear|bilinear|bicubic|trilinear)(\d)d(?:_aa)?(_backward)?", op):      # how much each neighbour counts follows from its position, which is rounded
            y, n, to = (grad if m[2] else x).abs().double(), int(m[1]), ref.shape[-int(m[1]):]
            near = lambda y: getattr(torch.nn.functional, f"max_pool{n}d")(y, 5, 1, 2)
            size = near(getattr(torch.nn.functional, f"adaptive_max_pool{n}d")(near(y), to)) * max(ref.shape[-n:] if m[2] else y.shape[-n:])
            return flat64(size) * math.prod(max(1, a / b) for a, b in zip(y.shape[-n:], to)) if m[2] else flat64(size)
        m = re.fullmatch(r"(?:special_)?(expm1|erfc|softplus|log_sigmoid|elu|celu|mish|gelu)(?:_forward)?(?:_backward)?_?", op)
        if not m or grad is None and "backward" in op: return None
        size = (grad is not None) + flat64(x).abs().clamp(max=30) if m[1] in ("mish", "gelu") else 1     # x times a number made with 1, which is 0 or 1 itself from there on
        return (size * (1 if grad is None else flat64(grad).abs())) * torch.ones_like(r)
    def steps_from(op, named, ref):
        """what each number of a range is a sum of: its start and the way from there, or in the second half some go back from the end"""
        r = flat64(ref); a, b = (float(named.get(k) or 0) for k in ("start", "end")); bend = math.log(float(named.get("base") or 10)) if op == "logspace" else 0
        if op not in ("arange", "range", "linspace", "logspace"): return None      # such as a table of ones
        way = r.abs().log() / bend if bend else r
        size = abs(a) + (way - a).abs()
        if op.endswith("space"): size = torch.where(torch.arange(r.numel()) * 2 < r.numel(), size, torch.maximum(size, abs(b) + (way - b).abs()))
        return r.abs() * (1 + abs(bend) * size) if bend else size
    def too_small(schema, run, args, kw, named, ref, own):
        """How much of each number of an answer a right GPU may lose because something on the way is too small for its number
        format: below 1e-38 a GPU may take an input, or what it works out, for zero, and in 16 bits a program's own format ends far
        earlier. It is a firm limit, worked out from this call's numbers."""
        op, tiny = schema.name[6:], torch.finfo(torch.float32).tiny
        zero = lambda x: torch.where(x.abs() < tiny, 0, x) if is_t(x) and x.is_floating_point() and x.layout is torch.strided else x
        less = exact(run, *tree_map(zero, (args, kw)))
        most = [x.numel() if ref[0].numel() == 1 else max(x.shape, default=1) for x in tree_flatten((args, kw))[0] if is_t(x)]      # numbers one answer may add up
        out = [tiny * max(most, default=1) + ((flat64(a) - flat64(r)).abs().nan_to_num(0, 0, 0) if less else 0 * flat64(r)) for a, r in zip(less or ref, ref)]
        x, grad = named.get("self"), named.get("grad_output")
        if re.match("silu|gelu|mish", op): out[0] = out[0] + tiny * (1 + flat64(x).abs()) * (1 if grad is None else 1 + flat64(grad).abs())      # x times what was lost
        if "scaled_dot_product" in op and "backward" in op:
            least = max(tiny, torch.finfo(own).tiny * EPS[own])         # each number of the table on the way, all to one side
            out = [a + flat64(b) for a, b in zip(out, outputs(plain(schema, *exact(lambda *a, **k: (a, k), args, kw), least=least), (), {}, [], None))]
        return out
    def positions(op, named, got, want, ref):
        """Which of several equal values an operation points to is its own choice, so compare what is there. Then the positions
        themselves are settled: got gets the CPU's. Returns what is wrong."""
        x, dim = named.get("self"), named.get("dim", -1)
        if op == "max_pool2d_backward":                             # which of equal numbers gets the gradient: those are left out
            order = x.unique(return_inverse=True)[1].double(); args = [named[k] for k in ("kernel_size", "stride", "padding", "dilation", "ceil_mode") if k in named]
            tries = torch.stack([pool_backward(torch.ones_like(named["grad_output"], dtype=torch.float64), order + .9 * torch.rand(x.shape, dtype=torch.float64, generator=torch.Generator().manual_seed(k)), *args) for k in range(24)])
            got[0] = torch.where(tries.amax(0) != tries.amin(0), want[0], got[0].detach().cpu())
            return ""
        pool = re.fullmatch(r"(?:adaptive_|fractional_)?max_pool(\d)d(?:_with_indices)?", op)
        i = 0 if op in ("argmax", "argmin") else 1
        if not (pool or op in PICKS) or named.get("stable") or len(got) <= i or got[i].is_floating_point(): return ""
        a, w = got[i].detach().cpu(), want[i]
        if a.shape != w.shape: return f"output {i} shape {tuple(a.shape)} vs {tuple(w.shape)}"
        if pool: n = int(pool[1]); x, a, w, dim = x.flatten(-n), a.flatten(-n), w.flatten(-n), -1
        elif dim is None: x, a, w, dim = x.flatten(), a.flatten(), w.flatten(), 0
        elif a.dim() < x.dim(): a, w = a.unsqueeze(dim), w.unsqueeze(dim)
        if x.dim() == 0 or not a.numel(): return ""
        if ((a < 0) | (a >= x.shape[dim])).any(): return f"output {i}: a position outside the input"
        there, right = x.gather(dim, a), x.gather(dim, w)
        if op == "topk" and named.get("sorted", True) is False: there, right = there.sort(dim).values, right.sort(dim).values
        bad = ((there != right) & ~((there != there) & (right != right))).sum().item()
        if bad: return f"output {i}: {bad} of {a.numel()} positions hold another value"
        if op in ("sort", "topk") and (a.sort(dim).values.diff(dim=dim) == 0).any(): return f"output {i}: a position given twice"
        got[i] = want[i]
        return ""

    def linear_backward(x, grad, weight, mask):                     # only Apple's GPU has it as one operation
        flat = lambda t: t.reshape(-1, t.shape[-1])
        return [g() if y else None for g, y in zip((lambda: grad @ weight, lambda: flat(grad).T @ flat(x), lambda: flat(grad).sum(0)), (mask[0], mask[1] or mask[2], mask[2]))]
    def batch_norm(x, weight, bias, mean, var, training, momentum, eps):                     # NVIDIA's own; the rest of its results is working room
        return A.native_batch_norm(x, weight, bias, mean, var, training, momentum, eps)[0]
    def batch_norm_backward(x, grad, weight, mean, var, save_mean, save_var, eps, room):     # only training uses it
        d = [0, *range(2, x.dim())]; m, v = x.mean(d), x.var(d, correction=0)
        return A.native_batch_norm_backward(grad, x, weight, mean, var, m, (v + eps).rsqrt(), True, eps, [True] * 3)
    def recurrent(x, params, h, how, sizes, *rest):
        """an LSTM, GRU or plain recurrent layer. rest: has_biases, layers, dropout, train, bidirectional, batch_first"""
        if rest[2] and rest[3]: raise ValueError("it draws random numbers")
        f = (A.rnn_relu, A.rnn_tanh, A.lstm, A.gru)[how]
        return f.data(x, torch.tensor(sizes), h, params, *rest[:-1]) if sizes else f.input(x, h, params, *rest)
    def cudnn_rnn(x, params, stride, whole, h, c, how, size, proj, layers, batch_first, dropout, train, both, sizes, state=None):
        return recurrent(x, params, h if c is None else [h, c], how, sizes, stride > 3, layers, dropout, train, both, batch_first)
    def lstm_mps(x, h, params, *rest): return recurrent(x, params, h, 2, (), *rest)
    def histc(x, *how): return A.histc(x.double(), *how).to(x.dtype)        # the CPU has none for whole numbers
    def grouped_mm(x, y, offs=None, bias=None, dtype=None):                 # a mixture of experts: each expert's rows, columns or inner numbers
        if offs is None: return x @ y
        parts = list(zip([0, *offs.tolist()], offs.tolist()))
        if x.dim() == 2 == y.dim(): return torch.stack([x[:, a:b] @ y[a:b] for a, b in parts])
        return torch.cat([x[a:b] @ y[i] for i, (a, b) in enumerate(parts)]) if x.dim() == 2 else torch.cat([x[i] @ y[:, a:b] for i, (a, b) in enumerate(parts)], 1)
    def slopes(run, inputs, grads):
        """the gradients of inputs, for those of run's results"""
        off = torch._C._dispatch_tls_local_exclude_set()              # PyTorch turned its own off before it came here
        for k in ("AutogradCPU", "AutogradOther", "AutogradFunctionality", "ADInplaceOrView"): off = off.remove(getattr(torch._C.DispatchKey, k)) if off.has(getattr(torch._C.DispatchKey, k)) else off
        with torch._C._ForceDispatchKeyGuard(torch._C._dispatch_tls_local_include_set(), off), torch.enable_grad():
            leaves = [x.detach().requires_grad_() for x in inputs]; got = [(y, g) for y, g in zip(run(*leaves), grads) if g is not None]
            return torch.autograd.grad([y for y, _ in got], leaves, [g.reshape(y.shape) for y, g in got], allow_unused=True)
    def pool_backward(grad, x, *how): return slopes(lambda x: [A.max_pool2d(x, *how)], [x], [grad])[0]          # only Apple's GPU has it as one operation
    def grid_sampler(x, grid): return A.grid_sampler_2d(x, grid, 0, 0, True)                                    # NVIDIA's own, of this one kind
    def grid_sampler_backward(x, grid, grad): return A.grid_sampler_2d_backward(grad, x, grid, 0, 0, True, [True, True])
    def cudnn_rnn_backward(x, params, stride, whole, h, c, out, gy, gh, gc, *rest):
        *rest, state, room, mask = rest; lstm = c is not None
        g = slopes(lambda x, h, *p: cudnn_rnn(x, p[lstm:], stride, whole, h, p[0] if lstm else None, *rest), [x, h, *([c] if lstm else []), *params], (gy, gh, gc))
        return [*g[:2 + lstm], *(g[2 + lstm:] if mask[3] else [])]       # those of the inputs come whether asked for or not
    def lstm_mps_backward(gy, gh, gc, z, cells, x, layers, h, params, *rest): return slopes(lambda x, h, c, *p: lstm_mps(x, [h, c], p, *rest), [x, *h, *params], (gy, gh, gc))
    def cudnn_flat(weights, *how): return torch.cat([x.flatten() for x in weights])       # in an order of NVIDIA's own; the layer that reads them is judged itself
    def amp_update_scale(scale, streak, bad, up, down, every):              # the loss scale of a 16-bit training
        if bad.any(): scale.mul_(down); streak.zero_(); return scale
        streak.add_(1)
        if streak.item() == every: streak.zero_(); scale.mul_(up if (scale * up).float().isfinite() else 1)
        return scale
    def amp_unscale(grads, bad, by):
        for x in grads:
            if not x.isfinite().all(): bad.fill_(1)
            x.mul_(by)
    OWN = {"aten::_amp_update_scale_": amp_update_scale, "aten::_amp_foreach_non_finite_check_and_unscale_": amp_unscale, "aten::_cudnn_rnn_flatten_weight": cudnn_flat, "aten::linear_backward": linear_backward, "aten::histc": histc, "aten::cudnn_grid_sampler": grid_sampler, "aten::cudnn_grid_sampler_backward": grid_sampler_backward, "aten::_grouped_mm": grouped_mm, "aten::max_pool2d_backward": pool_backward, "aten::cudnn_batch_norm": batch_norm, "aten::cudnn_batch_norm_backward": batch_norm_backward, "aten::_lstm_mps": lstm_mps,
           "aten::lstm_mps_backward": lstm_mps_backward, "aten::_cudnn_rnn": cudnn_rnn, "aten::_cudnn_rnn_backward": cudnn_rnn_backward}           # one maker's own, and what is the same
    def pieces(op, a, given, out, old):
        """A matrix taken apart has many right answers, of other signs or in another order, but the pieces of each make the matrix again,
        and those that turn it have right angles. Returns (what is wrong or '', whether it could be judged). How far right pieces are off,
        in the largest number of the matrix, grows with its size and by the way they are found: on NVIDIA by up to 7 and 19 steps for each row."""
        up = lambda x: x.detach().cpu().to(torch.complex128 if x.is_complex() else torch.float64)
        L, a, xs = torch.linalg, up(a), [x for x in out if is_t(x)]; n = min(a.shape[-2:]); eps = torch.finfo(xs[0].dtype).eps / 2
        if not a.numel() or not a.isfinite().all(): return "", False
        turned = lambda x: a.new_zeros(()) if not x.numel() else x.mH @ x - torch.eye(x.shape[-1], dtype=a.dtype)
        big, checks = L.matrix_norm(a, 2), []
        if "svd" in op:
            u, s, v = xs if len(xs) == 3 else (xs[0][:0], xs[0], xs[0][:0]); u, s, v = up(u), up(s).real, up(v)
            if old and v.numel(): v = v.mH
            checks = [("values", (s - L.svdvals(a))[..., None], big)]
            if u.numel(): checks += [("product", (u[..., :n] * s[..., None, :]) @ v[..., :n, :] - a, big), ("right angles", turned(u), 3), ("right angles", turned(v.mH), 3)]
        elif "eig" in op:
            low = (given.get("UPLO") or "L").upper() == "L"; t = a.tril(-1) if low else a.triu(1); a = t + t.mH + torch.diag_embed(a.diagonal(dim1=-2, dim2=-1).real)
            big = L.matrix_norm(a, 2); s, v = up(xs[0]).real, up(xs[1] if len(xs) > 1 else xs[0][:0])
            checks = [("values", (s - L.eigvalsh(a))[..., None], big)]
            if v.numel(): checks += [("product", (v * s[..., None, :]) @ v.mH - a, big), ("right angles", turned(v), 3)]
        elif op == "qr":
            q, r = map(up, xs); checks = [("triangle", r.tril(-1), big)]
            checks += [("product", q @ r - a, big), ("right angles", turned(q), 3)] if q.numel() else [("product", r.mH @ r - a.mH @ a, big.square() * 3)]
        elif op in ("inv_ex", "solve_ex"):                          # a right answer can be far off where the matrix nearly has none, on any processor, but it solves the equations
            x = up(xs[0]); b = up(given["B"]) if op == "solve_ex" else torch.eye(n, dtype=a.dtype).expand(a.shape)
            if not x.isfinite().all(): return "", False
            line = b.dim() == 1 or b.dim() < a.dim() and b.shape == a.shape[:-1]
            if line: x, b = x[..., None], b[..., None]
            if not given.get("left", True): a, x, b = a.mT, x.mT, b.mT
            miss = lambda a, x: ((a @ x - b).abs() / L.vector_norm(x, dim=-2, keepdim=True).clamp(min=torch.finfo(torch.float64).tiny)).amax((-2, -1))[..., None]
            off = miss(a, x)
            if op == "inv_ex": off = torch.minimum(off, miss(a.mT, x.mT))      # each way to get one is only good from one side
            checks = [("answer", off, big[..., None] / (7 * max(n, 4) ** .5))]              # in steps, less than a third of the root of the size
        else:
            p, l, u = xs if op == "lu" else torch.lu_unpack(xs[0].detach().cpu(), xs[1].cpu()); p, l, u = map(up, (p, l, u))
            if not p.numel(): return "", False
            checks = [("product", p @ l @ u - a, (l.abs() @ u.abs()).amax((-2, -1)))]
        for what, off, size in checks:
            if not off.numel(): continue
            off = off.abs().amax((-2, -1)) if off.dim() > 1 else off; may = 7 * MARGIN * max(n, 4) * eps * size
            if not (off <= may).all():
                k = (off - may).nan_to_num(math.inf).argmax(); return f"{what} off by {off.flatten()[k].item():.2g}, {torch.as_tensor(may).expand(off.shape).flatten()[k].item():.2g} is allowed", True
        return "", bool(a.any())
    def plain(schema, args, kw, before=False, least=0):                      # each GPU has its own fused attention; the CPU's plain one is the reference
        """before: how large a gradient's terms are before they cancel, which they do where the attention is almost certain"""
        n = dict(zip([a.name for a in schema.arguments], args)) | kw
        q, k, v, bias = n["query"], n["key"], n["value"], n.get("attn_mask", n.get("attn_bias"))
        shared = q.shape[-3] // max(k.shape[-3], 1) if q.dim() > 3 else 1      # several heads of the query may share one of the key
        if shared > 1: k, v = (x.repeat_interleave(shared, -3) for x in (k, v))
        if "backward" in schema.name:                               # the gradients of query, key and value, where asked for
            scale = n.get("scale") or q.shape[-1] ** -.5
            w = q @ k.mT * scale
            if n.get("is_causal"): w = w.masked_fill(torch.ones(w.shape[-2:], dtype=torch.bool).triu(1), -math.inf)
            if bias is not None: w = w.masked_fill(~bias, -math.inf) if bias.dtype is torch.bool else w + bias
            w, to_v = w.softmax(-1), args[0] @ v.mT
            to_w = w * (to_v - (w * to_v).sum(-1, keepdim=True)) * scale
            if before:                                              # e^x is off by as many steps as x is large, and x is a sum of products
                to_v, w = args[0].abs() @ v.mT.abs(), w * (1 + q.abs() @ k.mT.abs() * scale); q, k = q.abs(), k.abs(); to_w = w * (to_v + (w * to_v).sum(-1, keepdim=True)) * scale
            if least:                                               # how much each gradient loses of numbers smaller than that
                to_w, w, q, k, args = to_w.abs().clamp(max=least * scale), w.clamp(max=least), q.abs(), k.abs(), [args[0].abs()]
            own = lambda g: g if shared <= 1 else g.unflatten(-3, (-1, shared)).sum(-3)
            return [g if y else None for g, y in zip((to_w @ k, own(to_w.mT @ q), own(w.mT @ (args[0].abs() if before else args[0]))), n.get("grad_input_mask", (True,) * 3))]
        return torch.nn.functional.scaled_dot_product_attention(q, k, v, bias, 0.0, n.get("is_causal", False), scale=n.get("scale"))

    if JITTER:                      # its own stream: the program's seed must neither repeat the noise nor be used up by it
        noise = torch.Generator(REAL); noise.manual_seed(int(os.environ.get("ANYGPU_NOISE_SEED", 0)))
    def own_noise(x, draw): return draw(x.shape, dtype=torch.float32, device=x.device, generator=noise)

    def sparse(xs): return any(is_t(x) and (x.layout is not torch.strided or x.is_nested) for x in xs)       # tables that list only what isn't zero, or have rows of different lengths
    probe = threading.local()                                       # what a check of a call with made-up numbers found, while there is one
    def skipped(name): getattr(probe, "on", False) or count("check_skipped", name)

    class State:                                                    # of a kind of call: its outputs that were judged, and that could not be, or were one number, so far
        def __init__(self, name): self.name, self.good, self.lost, self.blank, self.looks, self.calls, self.next = name, set(), set(), set(), 0, 1, 0
        def open(self): return self.lost or self.blank
    def used(name):
        if name not in R["used"]: R["used"][name] = 1; tell(used=name)

    # What one check may take. Of memory, half of what the job was granted and doesn't hold: it may want more itself meanwhile. Of
    # time, no more than the run has earned by then, so that it never gives up more than SHARE of its time for one. Both are
    # estimated before each stage, and a call that would need more is left alone and counted.
    if sys.platform == "darwin":
        libc, usage = ctypes.CDLL(None), (ctypes.c_uint64 * 12)()
        def held(): return usage[9] if libc.proc_pid_rusage(os.getpid(), 0, usage) == 0 else 0      # its footprint, as the worker counts it
    else:
        def held():
            with open("/proc/self/statm") as f: return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    def room():
        try:
            with open(os.path.join(LOG, "room")) as f: granted, tree = map(int, f.read().split())
        except (OSError, TypeError, ValueError): granted, tree = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"), 0
        return (granted - max(tree, held())) / 2
    def of_a_list(): return min(MAX, room() / 75)                  # bytes of tables: a number in 32 bits may take up to 120 on the way, and what comes out as much again
    def effort(op, named, x, count, made):
        """(products it adds up, numbers in the table it makes on the way), from the
        numbers count(table) of one that are worked out, and how many it made. x is its largest table"""
        x = next((named[k] for k in ("mat1", "batch1", "mat", "x1", "input", "self") if is_t(named.get(k))), x)
        if "scaled_dot_product" in op:
            q = named["query"]; table = count(q) // max(q.shape[-1], 1) * named["key"].shape[-2]
            return table * q.shape[-1] * (3 if "backward" in op else 1), table
        if "conv" in op and is_t(named.get("weight")): return 4 * max(count(x), made) * math.prod(named["weight"].shape[1:]), 0      # in long numbers these are slower than a matrix product
        if op == "linear_backward": return count(x) * named["weight"].shape[0], 0
        if "rnn" in op or "lstm" in op or "gru" in op: return count(x) // max(x.shape[-1], 1) * sum(t.numel() for t in tree_flatten([v for k, v in named.items() if k in ("params", "weight")])[0] if is_t(t)), 0
        if re.search("linalg|cholesky|solve|inverse|matrix_exp|logdet|geqrf|ormqr|svd|eig|(^|_)lu(_|$)", op): return 20 * count(x) * max(x.shape[-2:], default=1), 0
        if re.search("mm$|mv$|linear|cdist|matmul|dot$", op): return made * (x.shape[-1] if x.dim() else 1), 0
        if "pool" in op and named.get("kernel_size"): return made * math.prod(named["kernel_size"]), 0
        if "ctc" in op: return 0, count(x)
        return 0, 0
    pace, slow = [], 1.0                                           # seconds for one product and for one number here, and how much longer checks took than that lately
    def dear(stage, numbers, products, table, limit):
        """whether a stage of a check would take too much: 0 the exact answer, 1 all that shows how far off a right one may be"""
        if not pace:
            x, y = torch.ones(256, 256, dtype=torch.float64), torch.ones(2**17, dtype=torch.float64)
            def took(f): start = time.perf_counter(); f(); return time.perf_counter() - start
            pace[:] = min(took(lambda: x @ x) for _ in range(3)) / 2**24, min(took(lambda: y.exp()) for _ in range(3)) / 2**17
        if numbers * (44, 120)[stage] + table * (24, 64)[stage] > room(): return True, 0
        need = products * pace[0] * (1.5, 8)[stage] + (numbers + table) * pace[1] * (6, 60)[stage]
        return need * slow > limit, need

    # A run looks at the first call of each kind, and for the rest of its life at one drawn operation now and then, so that all of
    # that takes SHARE of its time. The draw goes through the operations in a random order, each once before any comes again: one
    # that runs once in a step is looked at as often as one that runs a hundred times. Between looks the watch is off, because
    # it costs every operation some microseconds.
    LONGEST = 10, 30                                               # seconds for one check, of a first call and of a drawn one: a program told to stop waits for a part of that
    QUIET, PATIENCE = 2000, 60                                     # operations without a new kind; seconds of checking first calls in one run
    SHARE, WATCHED = .01, 15e-6                                    # of the run's time; what watching one operation costs, in seconds
    calls, mine, calm, spent, dice = set(), threading.local(), 0, 0.0, __import__("random").Random()     # its own dice: the program's give the same numbers with it
    often, last, deck, drawn, due, glance, bill = collections.Counter(), {}, [], None, None, 0, 0.0
    hush = 0.0                                                     # no checks until then
    def hold():
        """Until the function it returns is called, a signal that the program handles waits, and ends the check at its next step. What the handler
        raises then comes out of the program's own operation. For a minute after it nothing is checked: the program has only so long to stop."""
        if threading.current_thread() is not threading.main_thread(): return lambda: None
        came, had = [], {}
        def later(n, _):
            nonlocal hush
            came.append(n); hush = time.time() + 60
        for n in {getattr(signal, "SIG" + x, None) for x in ("TERM", "INT", "HUP", "USR1", "USR2")} - {None}:
            if callable(h := signal.getsignal(n)) and not isinstance(h, signal.Handlers): had[n] = h; signal.signal(n, later)
        def deliver():
            for n, h in had.items(): signal.signal(n, h)
            for n in dict.fromkeys(came): signal.raise_signal(n)
        return deliver
    judging = threading.Lock()                                     # one check at a time, whatever the program's threads do: each may take much memory
    def look(f, args):
        """at every torch call: whether to watch its operations"""
        nonlocal drawn, due
        try: watching(f, args)
        except Exception as e: note(f"could not draw a check: {type(e).__name__}: {e}"[:200]); drawn, due = None, time.time() + PATIENCE      # never the program's problem
    def watching(f, args):
        nonlocal calm, drawn, due, glance, bill
        x = args[0] if args else None
        if type(x) in (list, tuple) and x: x = x[0]
        call = f, isinstance(x, Tensor) and T_DEVICE(x).type == real      # what it did on the CPU so far may be new to the GPU
        new, w = call not in calls, getattr(mine, "watch", None)
        if new: calls.add(call); calm = 0
        elif not w: calm += 1
        if due is None and drawn is None and (calm > QUIET or spent > PATIENCE): due = T0 + (spent - tuned) / max(sum(R["checked"].values()), 1) / SHARE * dice.uniform(.5, 1.5)
        if w:
            if drawn is None and (calm > QUIET or spent > PATIENCE) and _get_current_dispatch_mode() is w:
                mine.watch = None; w.__exit__(None, None, None)
            return
        glance -= 1
        if glance <= 0 and drawn is None and due is not None:
            glance = dice.randrange(1, 200)
            if time.time() >= due:
                with lock:
                    if drawn is None and not deck:                  # last those not used lately, such as to set up
                        deck.extend(often); dice.shuffle(deck); deck.sort(key=lambda k: last[k] > often.total() - QUIET)
                    if drawn is None and deck:                      # and which of its calls among the next five hundred operations
                        one = deck.pop(); calm = QUIET + 1
                        drawn, bill = [one, dice.randrange(max(1, round(500 * often[one] / max(1, often.total())))), 5000, False], 0.0
                    elif drawn is None: due = time.time() + 1       # it has done nothing yet that can be checked
        # Every thread looks out for the drawn one, not only the one that drew it, which may end first. Never between the program's own modes.
        if (new and spent < PATIENCE or drawn is not None and not drawn[3]) and not _len_torch_dispatch_stack():
            mine.watch = Watch(); mine.watch.__enter__()
    def draw(f, flat):
        """is this call the drawn one?"""
        one = f, next((x.dtype for x in flat if is_t(x)), None)
        often[one] += 1; last[one] = often.total()
        if drawn is None or drawn[3]: return False
        if one == drawn[0]:
            drawn[1] -= 1
            if drawn[1] < 0: drawn[3] = True; return True          # taken: no other thread's
        went_by()
        return False
    def went_by():
        nonlocal bill
        bill += WATCHED; drawn[2] -= 1
        if drawn[2] < 0: often.pop(drawn[0], None); settle()        # the program only used it earlier, such as to set up
    def settle():
        nonlocal drawn, due
        drawn, due = None, time.time() + bill / SHARE * dice.uniform(.5, 1.5)

    def rows(f, named, flat):
        """(what takes a few drawn rows of a large table, how many numbers that leaves of one) where the operation works on each
        row alone: they are all the processor then has to work out."""
        op, tables = f._schema.name[6:].strip("_"), [t for t in flat if is_t(t)]
        whole, x, product = ((lambda t: t), held_in), named.get("mat1", named.get("batch1", tables[0] if tables else None)), op in ("mm", "addmm")
        if "_foreach_" in op or "_fused_" in op or any(t.layout is not torch.strided for t in tables): return whole
        if torch.Tag.pointwise in f.tags:                           # its tables may be spread over each other: only the whole answer's first dimension counts
            shape = torch.broadcast_shapes(*(t.shape for t in tables))
            x = next((t for t in tables if t.shape[:1] == shape[:1] and t.dim() == len(shape)), None)
        if x is None or x.dim() < 2 or x.numel() <= 2**17 or x.shape[0] < 2: return whole
        n = x.shape[0]
        if "softmax" in op: alone = named["dim"] % x.dim() != 0
        elif op == "native_layer_norm": alone = x.dim() > len(named["normalized_shape"])
        elif "convolution" in op: alone = op == "convolution" and x.dim() == named["weight"].dim()
        elif "scaled_dot_product" in op: alone = x.dim() > 2        # two dimensions are one sequence, whose rows see each other
        else: alone = product or op in ("linear", "bmm", "baddbmm", "to_copy", "copy") or torch.Tag.pointwise in f.tags
        others = () if not product and op not in ("linear", "convolution", "native_layer_norm") else {id(t) for k, t in named.items() if is_t(t) and k not in ("self", "input", "mat1")}      # weights
        if not alone or id(x) in others: return whole               # such as a table times itself
        few = torch.tensor(sorted(dice.sample(range(n), max(1, n * 2**17 // x.numel()))))
        cut = lambda t: t.dim() == x.dim() and t.shape[0] == n and id(t) not in others
        return lambda t: t.index_select(0, few.to(t.device)) if cut(t) else t, lambda t: t.numel() // n * len(few) if cut(t) else held_in(t)

    class Watch(TorchDispatchMode):
        def __torch_dispatch__(self, f, types_, args=(), kw=None):
            with torch._C.DisableTorchFunction():          # in here devices are the real ones
                return self.each(f, args, kw or {})

        def each(self, f, args, kw):
            nonlocal calm, spent, bill
            flat = tree_flatten((args, kw))[0]
            gpu = any(on_gpu(x) for x in flat) or any(type(x) is Device and x.type == real for x in flat)
            if not gpu:
                calm += 1                                          # a stretch of work on the CPU alone needs no watch either
                if drawn is not None:
                    with lock: drawn is None or drawn[3] or went_by()
                return f(*args, **kw)
            if torch.is_inference_mode_enabled() and torch._C._dispatch_has_kernel_for_dispatch_key(f.name(), "CompositeImplicitAutograd"):
                with self: return f._op_dk(torch._C.DispatchKey.CompositeImplicitAutograd, *args, **kw)      # only then PyTorch hands over what it makes of several operations whole
            R["gpu_ops"] += 1
            if CHECK and R["gpu_ops"] == 1: tell()
            name = f._schema.name
            s = f._schema
            if torch.Tag.nondeterministic_seeded in f.tags:         # many only because they can take dropout
                given = {a.name: a.default_value for a in s.arguments} | dict(zip([a.name for a in s.arguments], args)) | kw
                if not any(given.get(n, 1) == 0 for n in ("p", "dropout", "dropout_p", "train", "training")):
                    used(name)
                    return self.random(f, args, kw) if CHECK else self.go(f, args, kw)
            view = any(a.alias_info is not None and not a.alias_info.is_write for a in s.arguments)
            state, new, turn = None, False, False
            if not view and name.split("::")[1] not in NO_VALUE:
                used(name)
                (key, more), planted = sig(f, flat), WRONG
                key = key, planted
                with lock:
                    state = states.get(key); known = seen.setdefault(key, set())
                    if state: state.calls += 1
                    if new := more not in known and len(known) < SAMPLES: known.add(more)
                    else: new = bool(state and state.open() and state.calls >= state.next)
                    turn = not CHECK and draw(f, flat)
                    if not CHECK and spent > PATIENCE: new = False
            if CHECK and not new and self.last_chance(state, name, s, flat): new = True
            calm = 0 if new else calm + 1
            if not new and not turn:
                out = self.go(f, args, kw)
                if CHECK and state and state.blank and not CONSTANT.match(name) and self.speaks(state, name, results(out, args, kw, written(s), s)) and not written(s): return self.judge(f, args, kw, flat, key, more)
                return self.jit(name, out, s)
            if CHECK: return self.judge(f, args, kw, flat, key, more)
            if time.time() < hush or not judging.acquire(blocking=False):      # it was told to stop, or another thread's is being checked: leave this one for the next call
                with lock:
                    if new: known.discard(more)
                    if turn and drawn is not None: drawn[3] = False
                return self.go(f, args, kw)
            finished()                                             # waiting for work the program had to do anyway is no cost of this
            began, before = time.time(), tuned
            mine.until = time.perf_counter() + min(LONGEST[turn], SHARE * (began - T0) if turn else (PATIENCE - spent) / 2)
            did, waiting = [], hold()
            try: return self.judge(f, args, kw, flat, key, more, did)
            except Refused: raise
            except Exception as e:                                 # the program must not fail because of the check
                if did == [None]: raise                            # its own operation did
                if isinstance(e, InterruptedError): seen[key].discard(more)
                else: skipped(name); note(f"could not check {name}: {type(e).__name__}: {e}"[:200])
                return did[1] if did else self.go(f, args, kw)
            finally:
                judging.release(); R["slowest"] = max(R.get("slowest", [0, ""]), [round(time.time() - began, 2), name])
                if turn:
                    with lock: bill += time.time() - began - (tuned - before); spent += tuned - before; R["drawn"] = R.get("drawn", 0) + 1; settle()
                else: spent += time.time() - began
                waiting()

        def judge(self, f, args, kw, flat, key, more, did=()):
            """run the operation, and see whether its answer is right"""
            nonlocal slow, chance
            s, name = f._schema, f._schema.name; att = "scaled_dot_product" in name; did = did if type(did) is list else []
            if sparse(flat) or any(n in name for n in NOT_UNIQUE) and not PIECES.match(name):
                skipped(name)
                return self.go(f, args, kw)
            whole, some, taken = (args, kw), (lambda x: x), lambda xs: sum(held_in(x) * max(x.element_size(), 4) for x in tree_flatten(xs)[0] if is_t(x))
            wrote = written(s); into = lambda args, kw: {id(x): x for x in tree_flatten([args[i] if i < len(args) else kw.get(s.arguments[i].name) for i in wrote])[0] if on_gpu(x)}
            all_parts = into(args, kw)
            fit_in = of_a_list() if CHECK else 0
            if re.search("_foreach_|_fused_", name) and (not CHECK or taken(whole) > fit_in):      # of a long list, as many as fit, and in a run some at random
                n, few, each = len(args[0]), [], [x for x in [*args, *kw.values()] if isinstance(x, (list, tuple)) and len(x) == len(args[0])]
                if not CHECK: few = dice.sample(range(n), min(n, 8))
                else:
                    for i in torch.randperm(n, generator=torch.Generator().manual_seed(0)).tolist():
                        if taken([[x[j] for j in [*few, i]] for x in each]) <= fit_in: few.append(i)
                some = lambda x: [x[i] for i in few] if isinstance(x, (list, tuple)) and len(x) == n else x
                if few: args, kw = tuple(map(some, args)), {k: some(x) for k, x in kw.items()}; flat = tree_flatten((args, kw))[0]
            named = dict(zip([a.name for a in s.arguments], args)) | kw
            parts = into(args, kw); near = [y for y in map(beside, parts.values()) if y]
            if CHECK and taken(flat) + sum(y[0].numel() * y[0].element_size() for y in near) > MAX or name == "aten::_unique2" and not named.get("sorted", True):
                skipped(name)
                return self.go(f, *whole)
            apart = PIECES.match(name)
            tables = list({id(x): x for x in tree_flatten((args, kw))[0] if is_t(x)}.values())
            take, count = ((lambda x: x), held_in) if CHECK or apart else rows(f, named, tables)
            first = max(tables, key=torch.numel, default=None)
            given = sum(map(count, tables))
            def costly(stage, made):
                products, table = effort(name[6:].strip("_"), named, first, count, made) if first is not None else (0, 0)
                return dear(stage, given + made, products, table, math.inf if CHECK else mine.until - time.perf_counter())
            if costly(0, 0)[0]:
                skipped(name)
                return self.go(f, *whole)
            if apart:
                a = cpu(args[0]); did.append(None); out = self.go(f, args, kw); did.append(out); all_out = tree_flatten(out)[0]
                bad, sure = pieces(apart[1], a, named, all_out, name == "aten::svd")
                if not bad and not sure: skipped(name)
                return self.told(f, flat, key, more, out, bad, {0} if not bad and not sure else (), [(plain_level(x.dtype), 0, 0) for x in all_out if is_t(x)])
            memo = {}
            def once(x):                      # keep "same tensor twice" the same on the CPU
                if not is_t(x): return cpu(x)
                return memo.setdefault(id(x), cpu(take(x)))
            cargs, ckw = tree_map(once, args), tree_map(once, kw)
            around = [(y, y[0].cpu()) for y in near]
            did.append(None)
            out = self.go(f, *whole); did.append(out)
            if "copy" in name and named.get("non_blocking"): finished()
            fit = (lambda *a, **k: plain(s, a, k)) if att else OWN.get(name, f)
            got = results(some(out), args, kw, wrote, s)
            if sparse(got) or not got: skipped(name); return self.jit(name, out, s)      # nothing came out that could be compared
            if att and "backward" not in name: got = got[:1]        # the rest is working room
            made = sum(map(count, got)); over, need = costly(0, made)
            if over: skipped(name); return self.jit(name, out, s)
            got = [take(x) for x in got]
            run = lambda *a, **k: outputs(fit(*a, **k), a, k, wrote, s)
            start = time.perf_counter(); ref = exact(run, cargs, ckw); took = time.perf_counter() - start
            if need > .005: slow = min(8, max(1, took / need, .7 * slow))     # the estimate is for processors with nothing else to do
            if ref is None:
                skipped(name); return self.jit(name, out, s)
            changed = ""
            if n := spilled(around, all_parts): changed = f"{n} bytes beside the part it was to write changed"
            elif any(on_gpu(x) and id(x) not in all_parts and same_place(x) not in set(map(same_place, all_parts.values())) and x is not named.get("reserve") and not torch.equal(bits(cpu(take(x))), bits(memo[id(x)])) for x in tables): changed = "it changed one of its inputs"
            cut, everything = (lambda xs: xs), run
            any_order = name == "aten::_cudnn_rnn_flatten_weight" or name == "aten::topk" and named.get("sorted", True) is False
            if not CHECK and len(got) == len(ref) and not any_order:
                fine, closer = close(got, ref, {x.dtype for x in flat if is_t(x) and x.dtype in EPS})
                if fine: return self.told(f, flat, key, more, out, changed, {i for i, r in enumerate(ref) if same(r)}, [], (), len(ref))
                cut = lambda xs: [x if i is None or x is None else x.flatten()[i.to(x.device)] for x, i in zip(xs, closer)]
                run = lambda *a, **k: cut(everything(*a, **k))
            if costly(1, made)[0]: skipped(name); return self.jit(name, out, s)
            full, got, ref = ref, cut(got), cut(ref)
            want = exact(run, cargs, ckw, to=None)
            if want is None: want = [r.to(g.dtype) for g, r in zip(got, ref)]           # only in a longer format, as for layer norm's 16-bit gradient
            if att or "_rnn" in name or "lstm_mps" in name: got = got[:len(ref)]     # the rest is working room, or how it got there
            got, want, ref = list(got), list(want), list(ref)
            all_named = dict(zip([a.name for a in s.arguments], cargs)) | ckw
            bad = changed or positions(name[6:], all_named, got, want, ref)
            if "copy" in name and got and not got[0].is_floating_point() and not got[0].is_complex():        # infinity, or more than a whole number can be, has no right answer as one
                x = next((x for x in tree_flatten(cargs)[0][::-1] if is_t(x)), None)
                if x is not None and x.is_floating_point() and got[0].dtype is not torch.bool and x.shape == want[0].shape:
                    most = torch.iinfo(got[0].dtype); undefined = ~((x >= most.min) & (x < float(most.max + 1))); got[0] = torch.where(undefined, want[0], got[0].detach().cpu())
            # Every maker works out answers in 32 bits, and Apple gradients in the program's own format.
            own = max((x.dtype for x in flat if is_t(x) and x.dtype in EPS), key=EPS.get, default=None)
            short = own and own.to_real() is not torch.float32
            inner = (own.to_real(), COARSE) if short and "backward" in name else (torch.float32, SUMS)
            room, slack = [], []
            if any_order: got[0], want[0], ref[0] = (x[0].detach().cpu().sort(named.get("dim", -1)).values for x in (got, want, ref))
            loss = [(flat64(w) - flat64(r)).square() for w, r in zip(want, ref)]
            gates = "cudnn_rnn" in name or short and "lstm_mps_backward" in name
            if gates:                                               # NVIDIA works out tanh and sigmoid, which give up to 1, to about 0.00001 there, and Apple in the program's own format
                # A gradient is made of those, also where a gate is shut and makes it small, so a table's largest number tells how large they are.
                least = [(max(2e-5, EPS[own.to_real()] if "mps" in name else 0) * flat64(r).abs().max() if "backward" in name and r.numel() else 5e-6 * (1 + flat64(r).abs())) for r in full]
                loss = [torch.maximum(x, y ** 2) if x.numel() else x for x, y in zip(loss, cut(least))]
            reach = hidden = gone = None
            weigh = lambda *a, **k: compare(name, got, want, ref, *a, **k)
            moved = cargs, ckw
            if own is None and any(x.is_floating_point() or x.is_complex() for x in ref):
                if tables:                                          # whole numbers, or 64 bits: how much each number moves with those shows its room too
                    own = torch.float32; moved = tree_map(lambda x: x.double() if is_t(x) and not (x.is_floating_point() or x.is_complex() or x.dtype is torch.bool) else x, moved)
                else: hidden = cut([steps_from(name[6:], all_named, x) for x in full])
            if not bad:
                if own and not any_order: reach = sensitivity(run, *moved, ref, 1)
                bad, room, slack = weigh(reach, loss, inner, hidden)
                # By chance a few tries can miss how much an input matters, so look closer, and closer still before refusing a few
                # numbers: where two inputs matter and pull apart, one in 256 gets no room from 8 tries.
                for tries in (8, 64):
                    if not bad or not own or any_order or tries > 8 and not chance: break
                    chance = False
                    reach = sensitivity(run, *moved, ref, tries)
                    if tries == 8: loss = [torch.maximum(x, y) if gates else x for x, y in zip(own_loss(run, cargs, ckw, loss), loss)]
                    many, op = "_foreach_" in name, name[6:].removeprefix("_foreach_").rstrip("_")                  # the same for each of a list
                    single = torch.Tag.pointwise in f.tags and "backward" not in name
                    size = cut([terms(op, {k: (v[i] if i < len(v) else None) if many and type(v) in (list, tuple) else v for k, v in all_named.items()}, x) if many or i == 0 else None for i, x in enumerate(full)])
                    if any(x is not None for x in size): hidden = size
                    gone = cut(too_small(s, everything, cargs, ckw, all_named, full, own.to_real()))
                    if single and short and re.search("addc|lerp|gelu", name):      # these round what they add up to that format first, which shows where the sum nearly cancels
                        inner, hidden = (own.to_real(), SUMS), [x.sqrt() + (0 if h is None else h) for x, h in zip(reach, size)]
                        reach = [torch.where(x.sqrt() > 2.1 * flat64(r).abs(), x, 0) for x, r in zip(reach, ref)]
                        if "lerp" in name: reach = [x.square() for x in size]      # Apple works this out in the program's own format
                    if att and "backward" in name: hidden = cut([flat64(x) for x in outputs(plain(s, *exact(lambda *a, **k: (a, k), cargs, ckw), before=True), (), {}, [], s)])
                    bad, room, slack = weigh(reach, loss, inner, hidden, single=single, gone=gone)
                    long_sum = [torch.maximum(x, flat64(r).square()) for x, r in zip(reach, ref)]       # their rounding is measured against the sum too
                    if bad and "conv" in name and inner[1] is SUMS: bad, room, slack = weigh(long_sum, loss, (torch.float32, CONVS), hidden, gone=gone)
                    far = max((n for x in flat if is_t(x) for n in x.shape[-2:]), default=0) if re.search("mm|linear|attention", name) else 0
                    if bad and far > 1024: bad, room, slack = weigh(long_sum, loss, (torch.float32, long(far)), hidden, gone=gone)
                    if bad and name == "aten::cumsum" and not short and got[0].dim() and (n := (x := cargs[0]).shape[(d := all_named["dim"])]) > 1024:
                        bad, room, slack = weigh(long_sum, loss, (torch.float32, long(n, x, d)), hidden, gone=gone)
                        # Numbers much alike drift further, always to one side. Adding them up one by one explains that much, so nobody can tell.
                        if bad and bool(((flat64(got[0]) - ref[0]).abs() <= n * 2**-24 * cut([flat64(x).abs().cumsum(d)])[0]).all()): bad, slack = "", [math.inf]
                    # A sum passes through larger numbers than it ends with, up to that of all its terms without their signs.
                    if bad and tries == 64 and re.search("mm$|mv$|linear|conv|embedding|index_add|scatter|cumsum|sum$|mean$|dot$", op.removesuffix("_backward")):
                        bare = exact(run, *tree_map(lambda x: x.abs() if is_t(x) and x.is_floating_point() else x, (cargs, ckw)))
                        if bare and [x.shape for x in bare] == [x.shape for x in ref]: bad, room, slack = weigh(reach, loss, inner, [flat64(x).abs() for x in bare], gone=gone)
                    if bad and short and not single and all(x.dtype not in EPS or EPS[x.dtype] == EPS[own] for x in got):     # some GPUs also add up in the program's own format
                        far = hidden if "upsample" in op else None      # a position is worked out in 32 bits all the same
                        if hidden and not far: reach = [x if h is None else torch.maximum(x, h.square()) for x, h in zip(reach, hidden)]
                        bad, room, slack = weigh(reach, loss, (own.to_real(), COARSE), far, coarse=True, gone=gone)
            blank = set() if bad else {i for i, r in enumerate(ref) if same(r)}
            lost = {i for i, x in enumerate(slack) if x > LOOSE and i < len(ref) and i not in blank}      # an error that large would have passed
            if lost and not bad: lost -= self.positive(f, args, kw, key, more, lost)
            if JITTER:
                least = home_error(f, name, cargs, ckw, want)
                room = [(max(least, min(rel, plain_level(x.dtype))), rel, size) for (rel, size), x in zip(room, got)]
            return self.told(f, flat, key, more, out, bad, blank, room, lost, len(ref))

        def told(self, f, flat, key, more, out, bad, blank, room, lost=(), n=1):
            """Write down what a check found. Each output of a kind of call has to be judged by one of its calls. One that could not be, or
            was one number all over, is looked at again: at the next calls, and then each time there have been twice as many."""
            name = f._schema.name; good = set(range(n)) - set(lost) - set(blank)
            if getattr(probe, "on", False): probe.good = good if not bad else set(); return out
            with lock:
                state = states.get(key) or State(str(hash(key))); was = bool(state.lost)
                state.good |= good; state.lost = (state.lost | set(lost)) - state.good; state.blank = (state.blank | set(blank)) - state.good - state.lost
                states[key] = state
                if state.open():
                    state.looks += 1; state.next = 2 * max(state.calls, SAMPLES)
                    if state.looks < SAMPLES: seen[key].discard(more)
                now = bool(state.lost)
            if now and not was: tell(unjudged={state.name: name})
            if was and not now: tell(judged=state.name)
            if blank: count("blank", name)
            if good and not lost: count("checked", name)
            if lost and not CHECK: skipped(name)
            if JITTER:
                amp[kind(name, out)] = [tuple(map(max, x, y)) for x, y in itertools.zip_longest(amp.get(kind(name, out), []), room, fillvalue=(0, 0, 0))]
            if bad:
                R["mismatch"].append(wrong := {"op": str(f), "what": bad, "inputs": [str((tuple(x.shape), str(x.dtype), x.is_contiguous())) for x in flat if is_t(x)][:4]})
                sys.stderr.write(f"any-gpu: {f} gave a different answer from the CPU: {bad}\n")
                tell(mismatch=wrong)
                if not CHECK: refuse(f"{f} gives a wrong answer here: {bad}")
            return self.jit(name, out, f._schema)

        def positive(self, f, args, kw, key, more, lost):
            """Which outputs this operation gets right on the same tables without their signs. Where the terms of a sum cancel, as in the
            gradient of a bias before a batch norm, a right answer is hardly more than rounding, and nobody can tell it from a wrong one.
            Without signs the same work has an answer that anybody can judge, and the real one was as near as rounding allows."""
            if getattr(probe, "on", False): return set()
            names, good = [a.name for a in f._schema.arguments], set()
            for only in ("", "grad"):                               # where a table came of another, such as an average, it no longer fits that without its signs: then only the gradient
                made = {}
                def bare(x):
                    if not is_t(x): return x
                    if id(x) not in made: made[id(x)] = once_each(x.detach(), torch.abs) if x.is_floating_point() and x.layout is torch.strided and not x.is_nested else x.detach().clone()
                    return made[id(x)]
                of = lambda n, x: tree_map(bare, x) if only in n else tree_map(lambda t: once_each(t.detach(), torch.clone) if is_t(t) else t, x)
                probe.on, probe.good = True, set()
                try: a, k = tuple(map(of, names, args)), {n: of(n, x) for n, x in kw.items()}; self.judge(f, a, k, tree_flatten((a, k))[0], key, more)
                except InterruptedError: raise
                except Exception: pass
                finally: probe.on = False
                good |= probe.good
                if lost <= good or not any("grad" in n for n in names): break
            return good

        def last_chance(self, state, name, schema, flat):
            """whether to look at a call of a kind that gave only one number all over so far, because it writes over what it works on and may give more this time"""
            return bool(state and state.blank and state.looks < 64 and not CONSTANT.match(name) and written(schema)
                        and any(on_gpu(x) and x.layout is torch.strided and not x.is_nested and not same(x.detach()) for x in flat))

        def speaks(self, state, name, got):
            """An output that was one number all over whenever it was looked at isn't in this call: so far nothing judged it. Whether there is one"""
            some = {i for i in state.blank if i < len(got) and got[i].layout is torch.strided and not same(got[i].detach())}
            if not some: return False
            with lock: new = not state.lost; state.blank -= some; state.lost |= some; state.next = 0
            if new: tell(unjudged={state.name: name})
            return True

        def go(self, f, args, kw):
            out = self.run(f, args, kw)
            if WRONG and f._schema.name.split("::")[1].endswith(WRONG[0]): out = WRONG[1](out, args)
            return faulty(f._schema.name, out) if FAULT and not f._schema.is_mutable else out

        def run(self, f, args, kw):
            try:
                return f(*args, **kw)
            except NotImplementedError as e:
                if "MPS" not in str(e) and "XPU" not in str(e): raise
                name = f._schema.name
                R["cpu_ops"][name] = R["cpu_ops"].get(name, 0) + 1
                cargs, ckw = tree_map(cpu, args), tree_map(cpu, kw)
                out = f(*cargs, **ckw)
                w = [i for i, a in enumerate(f._schema.arguments) if a.alias_info is not None and a.alias_info.is_write]
                if w:                                      # written in place: put the new values back
                    if any(i >= len(args) for i in w): refuse(f"{name} has no {real} version")
                    for i in w: tree_map(lambda t, c: t.copy_(c) if is_t(t) else None, args[i], cargs[i])
                    return args[w[0]] if out is not None else None
                return tree_map(lambda x: x.to(REAL) if is_t(x) else x, out)

        def jit(self, name, out, schema):
            """Noise the size of right rounding for this operation here. What this GPU gave for it plays no part: a wrong operation
            must not widen its own margin."""
            if not JITTER: return out
            known = amp.get(kind(name, out))
            if known is None and not any(n in name for n in NOISY): return out
            for i, x in enumerate(x for x in tree_flatten(out)[0] if is_t(x)):
                if x.is_floating_point() and x.dtype in EPS and on_gpu(x):
                    # An answer that nearly cancelled lost much of itself. A larger one doesn't lose that share, only that amount.
                    least, share, size = (known[i] if i < len(known) else (0, 0, 0)) if known is not None else (plain_level(x.dtype), 0, 0)
                    y = x.detach().float(); a = torch.maximum(least * y.abs(), (share * y.abs()).clamp(max=size))
                    x.detach().copy_(y + (JITTER * a * own_noise(x, torch.randn).clamp_(-3, 3)).nan_to_num_(0, 0, 0))      # an infinity has none
            return out

        def random(self, f, args, kw):
            """Drawn on the CPU from one stream, so every machine gets the same numbers."""
            R["random_ops"] += 1
            if R["random_ops"] == 1: tell(random=1)
            g = kw.get("generator"); kw2 = {k: v for k, v in kw.items()}
            if any(a.name == "generator" for a in f._schema.arguments): kw2["generator"] = g if g is not None and g.device.type == "cpu" else cpu_gen      # NVIDIA's LSTM brings the GPU's own
            write = [a.name for a in f._schema.arguments if a.alias_info is not None and a.alias_info.is_write]
            old = None
            if "generator" not in kw2: old = torch.get_rng_state(); torch.set_rng_state(cpu_gen.get_state())
            try:
                out = f(*tree_map(cpu, args), **tree_map(cpu, kw2))
            except NotImplementedError:                     # one maker's own, such as NVIDIA's LSTM: random only because it can take dropout
                skipped(f._schema.name); return self.go(f, args, kw)
            finally:
                if old is not None: cpu_gen.set_state(torch.get_rng_state()); torch.set_rng_state(old)
            if write:
                tgt = kw.get(write[0], args[0] if args else None)
                tgt.copy_(out); return tgt
            return tree_map(lambda x: x.to(REAL) if is_t(x) else x, out)

    def enter():
        Watch().__enter__() if CHECK else None
        Names().__enter__() if away else None
    enter()
    boot = threading.Thread._bootstrap_inner        # torch's modes belong to one thread; give them to every thread
    def bootstrap(self):
        enter(); boot(self)
    threading.Thread._bootstrap_inner = bootstrap

    # ---- 3. places torch reads a device without going through a function call ------------------------------------
    if CHECK:
        import random
        random.seed(0); torch.manual_seed(0); cpu_gen.manual_seed(0)          # the program's own seeds replace these
        if "numpy" in sys.modules: sys.modules["numpy"].random.seed(0)
        G = torch.Generator
        class Gen(type):
            def __call__(cls, device="cpu"): return G()
            def __instancecheck__(cls, x): return isinstance(x, G)
        torch.Generator = Gen("Generator", (), {})
        def seed_all(s): cpu_gen.manual_seed(int(s))
        ms = torch.manual_seed
        @functools.wraps(ms)
        def manual_seed(s): seed_all(s); return ms(s)
        torch.manual_seed = torch.random.manual_seed = manual_seed
        for n in ("manual_seed", "manual_seed_all"): hasattr(getattr(torch, SRC), n) and setattr(getattr(torch, SRC), n, seed_all)
        F = torch.nn.functional; sdpa = F.scaled_dot_product_attention
        def attention(q, k, v, attn_mask=None, dropout_p=0.0, is_causal=False, scale=None, enable_gqa=False):
            if not dropout_p: return sdpa(q, k, v, attn_mask, 0.0, is_causal, scale=scale, enable_gqa=enable_gqa)
            w = q @ k.transpose(-2, -1) * (scale or q.size(-1) ** -0.5)              # the formula in torch's own documentation
            if is_causal: w = w.masked_fill(torch.ones(q.size(-2), k.size(-2), dtype=torch.bool, device=q.device).tril().logical_not(), float("-inf"))
            elif attn_mask is not None: w = w.masked_fill(~attn_mask, float("-inf")) if attn_mask.dtype == torch.bool else w + attn_mask
            return F.dropout(w.softmax(-1), dropout_p) @ v
        F.scaled_dot_product_attention = attention
    if CHECK or away:                       # a check can't see inside compiled code, and what it did not see must not run later
        torch.compile = lambda model=None, **k: model if model is not None else (lambda m: m)
        note("torch.compile is ignored: the program runs uncompiled")
        torch.backends.mha.set_fastpath_enabled(False)              # one piece for a whole layer, that only some makers have
        torch.backends.mha.set_fastpath_enabled = lambda value: None
        # torch.jit makes one new piece of code of several operations after a few calls. Kept apart, each goes on being seen.
        for n in ("_jit_set_texpr_fuser_enabled", *["_jit_set_nvfuser_enabled"] * (int(torch.__version__.split(".")[0]) < 2), "_jit_override_can_fuse_on_cpu", "_jit_override_can_fuse_on_gpu", "_jit_set_llga_enabled"):
            if hasattr(torch._C, n):
                try: getattr(torch._C, n)(False)
                except RuntimeError: pass                        # this build has no such thing to turn off
                setattr(torch._C, n, lambda on=False: False)
    if away:
        away_patches(torch, real, REAL, dev, virt, T_DEVICE, cpu_gen)
    def leave(status):                                              # how a child of multiprocessing ends
        goodbye(); END(status)
    os._exit = leave
    if hasattr(os, "register_at_fork"):                            # a copy starts its own account
        def born():
            global begun, writing
            nonlocal lock, judging, drawn
            lock, judging, drawn = threading.Lock(), threading.Lock(), None      # another thread of its parent may have held them
            begun, writing = None, threading.RLock(); more.clear(); R.update({k: v for k, v in json.loads(BEFORE).items() if k in COUNTS})
        os.register_at_fork(after_in_child=born)
    def goodbye():
        tell_counts()
        if begun: tell(end=R)                                       # the rest is only for whoever looks into it
    if not CHECK: tell()
    atexit.register(goodbye)
    def refused(why): R["refused"].append(why); tell(refused=why)
    hook = sys.excepthook
    def excepthook(t, e, tb):
        s = str(e)
        if t is not Refused:
            if isinstance(e, NotImplementedError) and real.upper() in s: refused(s.split(".")[0][:200])
            elif isinstance(e, (ModuleNotFoundError,)): refused(s)
            else: R["crashed"] = f"{t.__name__}: {s[:300]}"; tell(crashed=R["crashed"])
        hook(t, e, tb)
    sys.excepthook = excepthook


def away_patches(torch, real, REAL, dev, virt, T_DEVICE, cpu_gen):
    backend = getattr(torch, real)
    parse = torch._C._nn._parse_to
    def _parse_to(*a, **k):
        d, *rest = parse(*[dev(x) if type(x) in (str, torch.device) else x for x in a], **{n: dev(v) for n, v in k.items()})
        return (dev(d) if d is not None else d, *rest)
    torch._C._nn._parse_to = _parse_to

    if not CHECK:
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
        if SRC == "mps" and str(device).startswith("cuda"): k["enabled"] = False      # its default is NVIDIA, which an Apple program does without
        ginit(self, real if str(device).startswith(SRC) else device, *a, **k)
    torch.amp.grad_scaler.GradScaler.__init__ = sinit

    # Programs choose between ways to the same answer by these, such as transformers for a mixture of experts. An ordinary card's will do.
    CARD = dict(is_integrated=0, is_multi_gpu_board=0, max_threads_per_multi_processor=2048, max_threads_per_block=1024, gcnArchName="", warp_size=32, uuid="", pci_bus_id=0, pci_device_id=0, pci_domain_id=0,
                L2_cache_size=6 << 20, clock_rate=1500, memory_clock_rate=1500, memory_bus_width=256, shared_memory_per_block=48 << 10, shared_memory_per_multiprocessor=164 << 10, shared_memory_per_block_optin=163 << 10, regs_per_multiprocessor=65536)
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
        get_device_properties=lambda *a, **k: types.SimpleNamespace(name=f"any-gpu ({real})", total_memory=total(), major=8, minor=0, multi_processor_count=1, **CARD),
    )
    here = lambda n: isinstance(getattr(backend, n, None), types.FunctionType)          # same call exists on the real GPU: use it
    for n in ("memory_allocated", "max_memory_allocated", "memory_reserved", "max_memory_reserved", "reset_peak_memory_stats", "mem_get_info",
              "get_device_properties", "memory_stats", "synchronize"):
        if here(n): ok[n] = lambda *a, _f=getattr(backend, n), **k: _f()
    if SRC == "mps":
        ok.update(current_allocated_memory=mem, driver_allocated_memory=ok["memory_reserved"], recommended_max_memory=lambda: ok["mem_get_info"]()[1],
                  set_per_process_memory_fraction=lambda fraction: None)
    if not CHECK:
        s = lambda x: was.manual_seed(int(x))
        ok.update(manual_seed=s, manual_seed_all=s, seed=lambda: was.seed(), seed_all=lambda: was.seed(), initial_seed=torch.initial_seed,
                  get_rng_state=lambda *a, **k: was.get_rng_state(), set_rng_state=lambda st, *a, **k: was.set_rng_state(st))
    else:
        ok.update({n: getattr(c, n) for n in ("manual_seed", "manual_seed_all") if hasattr(c, n)})
        ok.update(get_rng_state=lambda *a, **k: cpu_gen.get_state(), set_rng_state=lambda st, *a, **k: cpu_gen.set_state(st) and None)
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
    elif SRC == "xpu": torch.__version__ = type(torch.__version__)(str(torch.__version__).split("+")[0] + "+xpu")   # as Intel's own build says
    caller = lambda: sys._getframe(2).f_globals.get("__name__", "").split(".")[0]
    hide = lambda f, answer: functools.wraps(f)(lambda *a, **k: f(*a, **k) if caller() in ("torch", *NATIVE) else answer)
    c.is_available = lambda: caller() not in NATIVE
    if SRC == "mps":                                                    # a program asks here, not in torch.mps, whether it has a GPU
        home = torch.backends.mps
        home.is_available = home.is_built = functools.wraps(home.is_available)(c.is_available)      # torch itself reads what the first one wraps
        for n, v in dict(is_macos_or_newer=lambda *a: True, is_macos13_or_newer=lambda *a: True, get_name=lambda: f"any-gpu ({real})", get_core_count=lambda: 10).items():
            if hasattr(home, n): setattr(home, n, v)
    owner = torch.backends.mps if real == "mps" else backend            # as at home: no other maker's GPU here
    owner.is_available = hide(owner.is_available, False)
    if hasattr(torch, "accelerator"):
        torch.accelerator.current_accelerator = hide(torch.accelerator.current_accelerator, torch.device(SRC))
    if real == "mps" and not CHECK:
        import warnings
        show = warnings.showwarning
        def sw(m, *a, **k):
            s = str(m)
            if "fall back to run on the CPU" in s: R["cpu_ops"][s.split("'")[1]] = 1
            show(m, *a, **k)
        warnings.showwarning = sw
