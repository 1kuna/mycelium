"""Run a PyTorch program written for one maker's GPU on the GPU this machine has, and say so when it can't.

The program keeps seeing the GPU it was written for (its name on tensors and in saved files, its torch.cuda, torch.xpu or
torch.mps, no other GPU present). Torch underneath gets the real one: cuda, xpu or mps.

ANYGPU_FROM    the GPU the program was written for: cuda (default), xpu or metal.

ANYGPU=run     translate, and the first time each kind of operation runs on the GPU, run it on the CPU too and compare. A wrong
               one stops the program. Once nothing new comes it looks no more, until the program calls something new.
ANYGPU=check   also: draw random numbers the same way on every machine, compare to the end, and go on after a wrong operation.
               Works on the original CUDA machine as well.
ANYGPU_JITTER  (check only) add noise the size of right rounding on this GPU, to learn how much the program's answer moves by itself.
ANYGPU_LOG     folder for one JSON report per process.
ANYGPU_FAULT   (test only) "name=0.01": make operations with that in their name 1% wrong on the GPU, to prove the check catches it.
"""
import atexit, collections, functools, itertools, json, math, os, sys, threading, time, types

MODE = os.environ.get("ANYGPU", "run")
CHECK = MODE == "check"
JITTER = float(os.environ.get("ANYGPU_JITTER", 0))
SRC = os.environ.get("ANYGPU_FROM", "cuda").replace("metal", "mps")      # PyTorch's name for it
FAULT, _, FAULT_BY = os.environ.get("ANYGPU_FAULT", "").partition("=")
FAULT_BY = float(FAULT_BY or .05)
LOG = os.environ.get("ANYGPU_LOG")
R = {"mode": MODE, "jitter": JITTER, "argv": sys.argv[:1], "refused": [], "cpu_ops": {}, "checked": 0, "check_skipped": {},
     "mismatch": [], "cpu64": {}, "random_ops": 0, "notes": [], "errors": [], "gpu_ops": 0}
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
            if not CHECK: look(f)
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
    seen, lock = set(), threading.Lock()
    if real == "cuda" and SRC != "cuda":                           # NVIDIA's shorter number format: the settings do nothing on the GPU this was written for
        torch.backends.cudnn.allow_tf32 = torch.backends.cuda.matmul.allow_tf32 = False
        torch.set_float32_matmul_precision("highest")
        ignore = lambda *_: note("a request for NVIDIA's shorter number format was ignored, as at home")
        type(torch.backends.cudnn).__dict__["allow_tf32"].setter = ignore
        torch._C._set_cudnn_allow_tf32 = torch._C._set_cublas_allow_tf32 = torch._C._set_float32_matmul_precision = ignore
    NO_VALUE = ("empty", "new_empty", "resize", "set_", "record_stream", "_local_scalar_dense", "copy_", "_to_copy", "_pin", "is_pinned", "_unsafe_view",
                "_has_compatible_shallow", "_amp_update")
    NOT_UNIQUE = ("svd", "eigh", "linalg_qr", "lstsq", "geqrf", "linalg_lu_factor")     # equally right answers differ (signs, order)
    TIES = ("sort", "topk", "argmax", "argmin", "max.dim", "min.dim", "median", "mode", "unique")
    NOISY = ("mm", "conv", "attention", "matmul", "linear", "softmax", "layer_norm", "batch_norm", "lstm", "gru")
    EPS = {torch.float32: 2**-24, torch.float16: 2**-11, torch.bfloat16: 2**-8,
           torch.complex64: 2**-24, torch.complex32: 2**-11}                              # one rounding step, relative
    amp = R.setdefault("noise", {})                                                       # operation: the rounding each output of a right one has here, relative
    def rms(x): return x.square().mean().sqrt().item() if x.numel() else 0.0
    def outputs(out, args):                                         # what an operation gave: its result, or what it wrote in place
        return [x for x in tree_flatten(out)[0] if is_t(x)] or [x for x in tree_flatten(args)[0] if is_t(x)]
    def exact(call, args, kw, step=0, to=torch.float64, seed=1):
        """call's outputs from its arguments in a longer number format, as good as exact, or in their own (to=None); with step,
        every value moved by up to that much first. None where the CPU can't."""
        memo, gen = {}, torch.Generator().manual_seed(seed)
        longer = {d: d if to is None else torch.complex128 if d.is_complex else to for d in EPS}
        def one(x):
            y = x.to(longer.get(x.dtype, x.dtype), copy=True)
            return (y * (1 + step * (2 * torch.rand(y.shape, dtype=torch.float64, generator=gen) - 1))).to(y.dtype) if step and x.dtype in longer else y
        def once(x):
            if is_t(x): return memo.setdefault(id(x), one(x)) if id(x) not in memo else memo[id(x)]
            return longer.get(x, x) if isinstance(x, torch.dtype) else x
        a, k = tree_map(once, args), tree_map(once, kw)
        try: return outputs(call(*a, **k), a)
        except Exception: return None
    # This GPU measures its own rounding, in steps, on ordinary operations with made-up numbers. What counts as ordinary
    # is Tukey's fence, on ratios: 1.5 times the middle half's spread above its top. A few wrong operations can't move it. A
    # new kind of GPU therefore needs nothing.
    A = torch.ops.aten
    KNOWN = [(A.mm, (64, 256), (256, 96)), (A.bmm, (4, 32, 64), (4, 64, 32)), (A.addmm, (32, 48), (32, 128), (128, 48)), (A.conv2d, (2, 16, 28, 28), (16, 16, 3, 3)),
             (A.conv1d, (2, 40, 200), (32, 40, 3)), (A.scaled_dot_product_attention, (2, 4, 32, 32), (2, 4, 32, 32), (2, 4, 32, 32)), (A.softmax, (32, 500), -1),
             (A.log_softmax, (32, 500), -1), (A.layer_norm, (32, 200), [200]), (A.group_norm, (2, 32, 14, 14), 8), (A.mean, (32, 2000), [1]), (A.sum, (32, 2000), [1]),
             (A.cumsum, (32, 200), 1), (A.var, (32, 1000), [1]), (A.gelu, (64, 200)), (A.silu, (64, 200)), (A.tanh, (64, 200)), (A.sigmoid, (64, 200)), (A.exp, (64, 200)),
             (A.sin, (64, 200)), (A.erf, (64, 200)), (A.mul, (64, 200), (64, 200)), (A.add, (64, 200), (64, 200)), (A.div, (64, 200), (64, 200)), (A.mse_loss, (64, 200), (64, 200)),
             (A.avg_pool2d, (2, 16, 28, 28), [7]), (A.upsample_bilinear2d, (2, 8, 14, 14), [25, 25], False), (A.gelu_backward, (64, 200), (64, 200)),
             (A.silu_backward, (64, 200), (64, 200)), (A.sigmoid_backward, (64, 200), (64, 200)), (A.tanh_backward, (64, 200), (64, 200)),
             (A.mse_loss_backward, (64, 200), (64, 200), (64, 200), 1), (A.upsample_bilinear2d_backward, (2, 8, 25, 25), [25, 25], [2, 8, 14, 14], False),
             (A.upsample_bicubic2d_backward, (2, 8, 41, 41), [41, 41], [2, 8, 20, 20], False)]
    level = {}
    def steps(dtype):
        """(typical, worst) rounding of a right operation here, in steps: against the size of the whole answer and its largest value."""
        if dtype in level: return level[dtype]
        gen, typical, worst = torch.Generator().manual_seed(0), [], []
        for (f, *shape), far in itertools.product(KNOWN, (0, 10)):  # numbers around zero, and far from it
            x = [(torch.randn(a, generator=gen) + far).to(dtype) if type(a) is tuple else a for a in shape]
            try: got = faulty(f._qualified_op_name, f(*(a.to(REAL) if is_t(a) else a for a in x))).cpu()
            except Exception: continue
            ref = exact(f, x, {})
            if ref is None: continue
            fin = got.isfinite() & ref[0].isfinite()
            off, ref = got.double()[fin] - ref[0][fin], [ref[0][fin]]
            if not ref[0].any(): continue
            typical.append(rms(off) / rms(ref[0]) / EPS[dtype]); worst.append(off.abs().max().item() / ref[0].abs().max().item() / EPS[dtype])
        def q(xs):
            xs = sorted(xs); low, high = (max(xs[len(xs) * k // 4], .1) for k in (1, 3)) if xs else (1, 1)
            return high * (high / low) ** 1.5
        level[dtype] = q(typical), q(worst)
        R.setdefault("rounding", {})[str(dtype)[6:]] = [round(x, 3) for x in level[dtype]]
        return level[dtype]
    def faulty(name, out): return tree_map(lambda x: x.mul(1 + FAULT_BY) if is_t(x) and x.is_floating_point() else x, out) if FAULT and FAULT in name else out
    def apart(got, ref, insize):
        worst = 0.0
        for g, r in zip(tree_flatten(got)[0], tree_flatten(ref)[0]):
            if not is_t(g) or not is_t(r) or not g.is_floating_point() or g.dtype not in EPS or not g.numel(): continue
            g, r = g.detach().float().cpu(), r.detach().float().cpu()
            ok = g.isfinite() & r.isfinite(); size = r[ok].square().mean().sqrt().item() if ok.any() else 0
            if size > 1e-3 * insize:                                # an answer that nearly cancels out says nothing about the others
                worst = max(worst, (g[ok] - r[ok]).square().mean().sqrt().item() / size)
        return worst
    def home_error(f, name, args, kw, ref, insize):
        """NVIDIA rounds the inputs of convolutions to TF32 unless told not to, and of matrix products when told to. The known-good answer has that error in it."""
        if SRC != "cuda" or not (("conv" in name and torch.backends.cudnn.allow_tf32) or (("mm" in name or "linear" in name or "attention" in name) and (torch.backends.cuda.matmul.allow_tf32 or torch.get_float32_matmul_precision() != "highest"))): return 0
        short = lambda x: (x.view(torch.int32) + 0x1000 & ~0x1FFF).view(torch.float32) if is_t(x) and x.dtype is torch.float32 and x.numel() else x
        try: return apart([f(*tree_map(short, args), **tree_map(short, kw))], ref, insize)
        except Exception as e: note(f"could not measure TF32 for {name} ({type(e).__name__})"); return 0
    MAX = 2**30                                                    # bytes copied for one check

    def is_t(x): return isinstance(x, Tensor)
    def on_gpu(x): return is_t(x) and T_DEVICE(x).type == real
    def cpu(x): return x.detach().cpu().clone() if is_t(x) else (Device("cpu") if type(x) is Device else x)

    def sig(f, flat):
        o = [str(f)]
        for x in flat:
            if is_t(x):
                n = x.numel()
                o.append((x.dtype, x.dim(), x.is_contiguous(), n.bit_length() // 4, T_DEVICE(x).type))
            elif isinstance(x, (bool, str)) or x is None: o.append(x)
        return tuple(o)

    MARGIN = 3                                                      # as for a whole answer: how far past right rounding is too far
    def compare(name, got, wants, ref, moved, insize):
        """(what differs or '', the relative rounding of each right output). got is this GPU's answer, wants the CPU's in the same number
        format, ref the exact one, and moved the exact ones for inputs a step away. A right answer may be off by what this GPU
        loses on ordinary operations, by what the CPU loses on this one, or by what such a step does, whichever is most. Where
        that step does much, because large numbers nearly cancel, this GPU loses as much more there as on other operations. What
        the CPU loses is a whole loss already: over a long list it can be a hundred times the GPU's."""
        room, want = [0.0] * len(got), wants[0]
        for i, (a, w) in enumerate(zip(got, want)):
            if i and not (a.numel() and w.numel()): continue        # room to work in, which only one of them needs
            if a.shape != w.shape: return f"output {i} shape {tuple(a.shape)} vs {tuple(w.shape)}", room
            if a.numel() == 0 or any(t in name for t in TIES) and not w.is_floating_point(): continue
            kind = a.dtype; a, w = a.detach().cpu(), w.detach()
            if not (kind.is_floating_point or kind.is_complex):
                bad = (a != w).sum().item()
                if bad: return f"output {i}: {bad} of {w.numel()} integers differ", room
                continue
            eps, tiny = EPS.get(kind, 2**-24), torch.finfo(kind).tiny
            typical, worst = steps(kind.to_real() if kind in EPS else torch.float32)
            r = ref[i].detach() if ref else w
            fin = torch.isfinite(r.to(kind))
            if (torch.isfinite(a) != fin).any() and (torch.isfinite(a) != torch.isfinite(w)).any(): return f"output {i}: infinities or NaNs in different places", room
            fin = fin & torch.isfinite(a) & torch.isfinite(w)
            if not fin.any(): continue
            a, w, r = (x[fin].to(torch.complex128 if kind.is_complex else torch.float64) for x in (a, w, r))
            others = [(x[i].detach()[fin].to(r.dtype) - r) * k for xs, k in ((wants, 1), (moved, max(1, typical))) for x in xs]
            most = lambda x: x.abs().max().nan_to_num(0, 0).item()
            size, big, off = rms(r.abs()), most(r), a - r
            others += [r * (r.abs() < tiny), torch.full_like(r, tiny * eps)]           # a GPU may turn the smallest numbers, and only those, into zero
            fair = max([typical * eps * size] + [rms(x.abs().nan_to_num(0, 0)) for x in others]), max([worst * eps * big] + [most(x) for x in others])
            if size > 1e-3 * insize: room[i] = fair[0] / size                          # an answer that nearly cancels out says nothing about the others
            had = rms(off.abs()), most(off)
            seen_off = R.setdefault("off", {}); key = name[6:] + " " + str(kind)[6:]
            seen_off[key] = max(seen_off.get(key, 0), round(max(had[0] / fair[0], had[1] / fair[1]), 3))
            if had[0] > MARGIN * fair[0] or had[1] > MARGIN * fair[1]:
                size, big = max(size, tiny), max(big, tiny)
                return f"output {i}: off by {had[0] / size:.2g} of its size, {had[1] / big:.2g} at worst; right rounding here is {fair[0] / size:.2g} and {fair[1] / big:.2g}", room
        return "", room

    def linear_backward(x, grad, weight, mask):                     # only Apple's GPU has it as one operation
        flat = lambda t: t.reshape(-1, t.shape[-1])
        return [g() if y else None for g, y in zip((lambda: grad @ weight, lambda: flat(grad).T @ flat(x), lambda: flat(grad).sum(0)), (mask[0], mask[1] or mask[2], mask[2]))]
    def plain(schema, args, kw):                                    # each GPU has its own fused attention; the CPU's plain one is the reference
        n = dict(zip([a.name for a in schema.arguments], args)) | kw
        if "backward" in schema.name:                               # the gradients of query, key and value, where asked for
            q, k, v, bias = n["query"], n["key"], n["value"], n.get("attn_mask", n.get("attn_bias"))
            scale = n.get("scale") or q.shape[-1] ** -.5
            w = q @ k.mT * scale
            if n.get("is_causal"): w = w.masked_fill(torch.ones(w.shape[-2:], dtype=torch.bool).triu(1), -math.inf)
            if bias is not None: w = w.masked_fill(~bias, -math.inf) if bias.dtype is torch.bool else w + bias
            w, to_v = w.softmax(-1), args[0] @ v.mT
            to_w = w * (to_v - (w * to_v).sum(-1, keepdim=True)) * scale
            return [g if y else None for g, y in zip((to_w @ k, to_w.mT @ q, w.mT @ args[0]), n.get("grad_input_mask", (True,) * 3))]
        return torch.nn.functional.scaled_dot_product_attention(n["query"], n["key"], n["value"], n.get("attn_mask", n.get("attn_bias")),
                                                                0.0, n.get("is_causal", False), scale=n.get("scale"))

    if JITTER:                      # its own stream: the program's seed must neither repeat the noise nor be used up by it
        noise = torch.Generator(REAL); noise.manual_seed(int(os.environ.get("ANYGPU_NOISE_SEED", 0)))
    def own_noise(x, draw): return draw(x.shape, dtype=torch.float32, device=x.device, generator=noise)

    def skipped(name): R["check_skipped"][name] = R["check_skipped"].get(name, 0) + 1

    # A run looks at its first operations only. Every one it looks at costs the program some microseconds, for good.
    QUIET, PATIENCE = 2000, 60                                     # operations without a new kind; seconds of checking in one run
    calls, mine, calm, spent = set(), threading.local(), 0, 0.0
    def look(f):
        nonlocal calm
        new, w = f not in calls, getattr(mine, "watch", None)
        if new: calls.add(f); calm = 0
        if new and not w and spent < PATIENCE and not _len_torch_dispatch_stack():     # never between the program's own modes
            mine.watch = Watch(); mine.watch.__enter__()
        elif w and (calm > QUIET or spent > PATIENCE) and _get_current_dispatch_mode() is w:
            mine.watch = None; w.__exit__(None, None, None)

    class Watch(TorchDispatchMode):
        def __torch_dispatch__(self, f, types_, args=(), kw=None):
            with torch._C.DisableTorchFunction():          # in here devices are the real ones
                return self.each(f, args, kw or {})

        def each(self, f, args, kw):
            nonlocal calm, spent
            flat = tree_flatten((args, kw))[0]
            gpu = any(on_gpu(x) for x in flat) or any(type(x) is Device and x.type == real for x in flat)
            if not gpu: return f(*args, **kw)
            R["gpu_ops"] += 1
            name = f._schema.name
            att = "scaled_dot_product" in name             # tagged random only because it can take dropout; check runs never pass any
            if torch.Tag.nondeterministic_seeded in f.tags and not att:
                return self.random(f, args, kw)
            s = f._schema
            view = any(a.alias_info is not None and not a.alias_info.is_write for a in s.arguments)
            key = None
            if not view and not any(n in name for n in NO_VALUE):
                key = sig(f, flat)
                with lock:
                    key = None if key in seen else (seen.add(key) or key)
            calm = calm + 1 if key is None else 0
            if key is None or not CHECK and spent > PATIENCE: return self.jit(name, self.go(f, args, kw), s)
            began = time.time()
            size = sum(x.numel() * x.element_size() for x in flat if is_t(x))
            if size > MAX or any(n in name for n in NOT_UNIQUE):
                skipped(name)
                return self.go(f, args, kw)
            memo = {}
            def once(x):                      # keep "same tensor twice" the same on the CPU
                if not is_t(x): return cpu(x)
                return memo.setdefault(id(x), cpu(x))
            cargs, ckw = tree_map(once, args), tree_map(once, kw)
            out = self.go(f, args, kw)
            fit = (lambda *a, **k: plain(s, a, k)) if att else linear_backward if name == "aten::linear_backward" else f
            brief = sum(x.numel() for x in flat if is_t(x)) * 8 > 2 * MAX      # too much to hold in 64 bits
            ref = None if brief and any(is_t(x) and x.dtype is torch.float32 for x in flat) else exact(fit, cargs, ckw, to=torch.float32 if brief else torch.float64)
            # Every maker works out answers in 32 bits, and Apple gradients in the program's own format. One number needs more
            # than one try: by chance a step can do nothing to it.
            kinds = [EPS[x.dtype] for x in flat if is_t(x) and x.dtype in EPS]
            step = max(kinds, default=0) if "backward" in name else 2**-24
            tries = range(0 if not ref or brief else 1 if ref[0].numel() > 64 else 4)
            moved = [m for m in (exact(fit, cargs, ckw, step, seed=k) for k in tries) if m]
            again = [m for m in (exact(fit, cargs, ckw, 2**-24, None, k) for k in tries) if m]
            got = outputs(out, args)
            try:
                want = outputs(fit(*cargs, **ckw), cargs)
            except Exception as e:
                if not ref:
                    skipped(name)
                    note(f"no CPU version to check {name} ({type(e).__name__})"); return out
                want = [r.to(g.dtype) for g, r in zip(got, ref)]    # only in a longer format, as for layer norm's 16-bit gradient
            if att: got = got[:len(want)]                           # the rest is working room, or the gradient of a mask
            if name == "aten::_linalg_solve_ex": got = got[:1]      # the rest is how it got there, which differs
            insize = max([torch.nan_to_num(x.detach(), 0, 0, 0).abs().max().item() for x in tree_flatten((cargs, ckw))[0] if is_t(x) and x.is_floating_point() and x.numel()] or [0])
            if name == "aten::topk" and dict(zip([a.name for a in s.arguments], args)).get("sorted", kw.get("sorted", True)) is False:
                d = dict(zip([a.name for a in s.arguments], args)).get("dim", kw.get("dim", -1))   # any order is right: compare the values as a set
                order = lambda o: [o[0].detach().cpu().sort(d).values] if o else None
                got, want, ref, moved, again = order(got), order(want), order(ref), [order(m) for m in moved], [order(m) for m in again]
            bad, room = compare(name, got, [want] + again, ref, moved, insize)
            R["checked"] += 1
            spent += time.time() - began
            if JITTER and not any(n in name for n in TIES):
                least = home_error(f, name, cargs, ckw, want, insize)
                amp[name] = [max(x, y, least) for x, y in itertools.zip_longest(amp.get(name, []), room, fillvalue=0)]
            if bad:
                R["mismatch"].append({"op": str(f), "what": bad, "inputs": [str((tuple(x.shape), str(x.dtype), x.is_contiguous())) for x in flat if is_t(x)][:4]})
                sys.stderr.write(f"any-gpu: {f} gave a different answer from the CPU: {bad}\n")
                if not CHECK: refuse(f"{f} gives a wrong answer here: {bad}")
            return self.jit(name, out, s)

        def go(self, f, args, kw):
            out = self.run(f, args, kw)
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
            if not JITTER or not (name in amp or any(n in name for n in NOISY)): return out
            for x, known in itertools.zip_longest([x for x in tree_flatten(out)[0] if is_t(x)], amp.get(name, []), fillvalue=0):
                if is_t(x) and x.is_floating_point() and x.dtype in EPS and on_gpu(x):
                    a = JITTER * max(known, steps(x.dtype)[0] * EPS[x.dtype])
                    x.detach().copy_(x.detach().float() * (1 + a * own_noise(x, torch.randn).clamp_(-3, 3)))
            return out

        def random(self, f, args, kw):
            """Drawn on the CPU from one stream, so every machine gets the same numbers."""
            if not CHECK: return self.go(f, args, kw)
            R["random_ops"] += 1
            g = kw.get("generator"); kw2 = {k: v for k, v in kw.items()}
            if any(a.name == "generator" for a in f._schema.arguments): kw2["generator"] = g if g is not None else cpu_gen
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
    if away:
        away_patches(torch, real, REAL, dev, virt, T_DEVICE, cpu_gen)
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
        home.is_available = home.is_built = c.is_available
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


def report(torch, real):
    R["seconds"] = round(time.time() - T0, 2)
    if LOG and (R["gpu_ops"] or R["refused"] or R.get("crashed") or not CHECK):
        os.makedirs(LOG, exist_ok=True)
        with open(os.path.join(LOG, f"{os.getpid()}.json"), "w") as f: json.dump(R, f, indent=1)
