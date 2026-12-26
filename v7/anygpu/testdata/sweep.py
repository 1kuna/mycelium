"""Errors of every size planted in every operation, on numbers that make them easy to miss: small ones beside large ones, zeros,
whole numbers, and terms that cancel. An error must be called one, or the operation must not count as judged.

It works out for itself which errors nobody could tell from rounding: those no larger than what the answer moves by when the
program's inputs do by some steps of it. sweep.py [PART OF]; prints what passed, and ends with 1 if anything did."""
import collections, re, sys, traceback, torch, torch.nn.functional as F
torch.manual_seed(0); layer = sys.modules["anygpu_torch"]; part, parts = map(int, sys.argv[1:3] or (0, 1))
f32, f16, bf16, i64 = torch.float32, torch.float16, torch.bfloat16, torch.int64
EPS = {f32: 2**-24, f16: 2**-11, bf16: 2**-8}

# ---- the numbers
n = torch.randn
def wide(*s): return n(*s) * 10 ** (torch.rand(*s) * 8 - 6)                 # small beside large
def zeros(*s): x = n(*s); x[..., ::2] = 0; x[0] = 0; return x
def whole(*s): x = torch.randint(-20, 20, s).float(); x[..., -1] = 3000; return x
def cancels(*s): x = n(*s); h = s[-1] // 2; x[..., h:2 * h] = -x[..., :h] * (1 + 1e-6 * n(*x[..., :h].shape)); return x
def like(*s): return 3 + 1e-3 * n(*s)                                        # much alike: what is left after their average is taken away is small
def large(*s): return 3e6 * n(*s)                                             # whose rounding alone is more than 1
KINDS = dict(plain=n, large=large, wide=wide, zeros=zeros, whole=whole, cancels=cancels, like=like)

# ---- the operations: a program, and the shapes of its tables. back also runs its gradients
stir = [False]                                                                 # moves the inputs by some rounding steps
def moved(x): return (x.cpu().double() * (1 + 2 * EPS[x.dtype] * stir[0] * torch.randn(x.shape))).to(x.dtype).to(x.device) if x.dtype in EPS else x.clone()
def pull(y): g = n(tuple(y.shape), generator=torch.Generator().manual_seed(1)).to(y); return moved(g)
def back(f): return lambda *x: torch.autograd.grad((y := f(*[v.requires_grad_() for v in x])), x, pull(y), allow_unused=True)
def table(f, *a, **k): return lambda *x: f(*x, *a, **k)
def inplace(f): return lambda x, *y: f(x.clone(), *y)
one, two, pic, sq = [(16, 24)], [(16, 24), (16, 24)], [(2, 4, 10, 10)], [(12, 12)]
P = {}
for name in "exp expm1 log log1p sqrt rsqrt sigmoid tanh erf erfc sin cos tan atan sinh cosh asinh reciprocal abs neg square sign floor ceil round trunc exp2 log2 log10 logit digamma lgamma".split(): P[name] = getattr(torch, name), one
for name in "relu gelu silu softplus mish elu celu selu leaky_relu logsigmoid hardswish hardsigmoid hardtanh relu6 softsign tanhshrink".split(): P[name] = getattr(F, name), one; P[name + "'"] = back(getattr(F, name)), one
for name in "exp log tanh sigmoid sqrt rsqrt sin atan expm1".split(): P[name + "'"] = back(getattr(torch, name)), one
for name in "add sub mul div true_divide atan2 fmod remainder maximum minimum hypot floor_divide pow eq lt".split(): P[name] = getattr(torch, name), two
for name in "add sub mul div maximum".split(): P[name + "'"] = back(getattr(torch, name)), two
for name in "sum mean var std logsumexp prod cumsum amax amin norm argmax cumprod median sort softmax log_softmax".split():
    P[name] = (lambda name: lambda x: getattr(torch, name)(x, dim=-1))(name), one
    if name not in ("argmax", "sort", "median"): P[name + " across'"] = back((lambda name: lambda x: getattr(torch, name)(x, dim=0))(name)), one
P |= {
    "sum of all": (torch.sum, one), "mean of all": (torch.mean, one), "std of all": (torch.std, one), "norm of all": (torch.linalg.vector_norm, one), "a number": (lambda x: x.sum().item(), one),
    "mm": (torch.mm, [(16, 32), (32, 16)]), "bmm": (torch.bmm, [(3, 8, 32), (3, 32, 8)]), "addmm": (lambda a, b, c: torch.addmm(c, a, b), [(16, 32), (32, 16), (16, 16)]), "mv": (torch.mv, [(16, 32), (32,)]), "dot": (torch.dot, [(32,), (32,)]),
    "mm'": (back(torch.mm), [(16, 32), (32, 16)]), "linear'": (back(F.linear), [(16, 32), (8, 32), (8,)]), "einsum": (lambda a, b: torch.einsum("ij,kj->ik", a, b), two), "outer": (torch.outer, [(16,), (24,)]),
    "conv": (F.conv2d, [(2, 4, 10, 10), (8, 4, 3, 3), (8,)]), "conv'": (back(F.conv2d), [(2, 4, 10, 10), (8, 4, 3, 3), (8,)]), "conv in groups'": (back(table(F.conv2d, groups=4)), [(2, 4, 10, 10), (8, 1, 3, 3), (8,)]), "conv1d'": (back(F.conv1d), [(2, 4, 30), (8, 4, 3), (8,)]),
    "conv transposed'": (back(F.conv_transpose2d), [(2, 8, 6, 6), (8, 4, 3, 3), (4,)]), "conv then batch norm": (lambda x, w, b: torch.autograd.grad((y := F.batch_norm(F.conv2d(x, w.requires_grad_(), b.requires_grad_()), None, None, training=True)), (w, b), pull(y)), [(4, 4, 10, 10), (8, 4, 3, 3), (8,)]),
    "attention": (F.scaled_dot_product_attention, [(2, 2, 8, 16)] * 3), "attention'": (back(F.scaled_dot_product_attention), [(2, 2, 8, 16)] * 3), "attention, causal'": (back(table(F.scaled_dot_product_attention, is_causal=True)), [(2, 2, 8, 16)] * 3),
    "layer norm": (table(F.layer_norm, (24,)), one), "layer norm'": (back(lambda x, w, b: F.layer_norm(x, (24,), w, b)), [(16, 24), (24,), (24,)]), "group norm'": (back(lambda x, w, b: F.group_norm(x, 2, w, b)), [(2, 4, 10, 10), (4,), (4,)]),
    "batch norm'": (back(lambda x, w, b: F.batch_norm(x, None, None, w, b, training=True)), [(4, 4, 10, 10), (4,), (4,)]), "batch norm, used": (lambda x, m, v: F.batch_norm(x, m, v.abs()), [(4, 4, 10, 10), (4,), (4,)]), "normalize'": (back(F.normalize), one), "rms norm": (table(F.rms_norm, (24,)) if hasattr(F, "rms_norm") else torch.abs, one),
    "max pool": (table(F.max_pool2d, 2), pic), "max pool'": (back(table(F.max_pool2d, 2)), pic), "average pool": (table(F.avg_pool2d, 2), pic), "average pool'": (back(table(F.avg_pool2d, 2)), pic), "adaptive pool'": (back(table(F.adaptive_avg_pool2d, 3)), pic),
    "nearest": (table(F.interpolate, scale_factor=2), pic), "bilinear": (table(F.interpolate, size=(15, 15), mode="bilinear"), pic), "bicubic": (table(F.interpolate, size=(15, 15), mode="bicubic"), pic), "bilinear'": (back(table(F.interpolate, size=(15, 15), mode="bilinear")), pic),
    "grid sample": (lambda x, g: F.grid_sample(x, g.tanh(), align_corners=False), [(2, 4, 10, 10), (2, 5, 5, 2)]), "pad, reflecting": (table(F.pad, (2, 2, 2, 2), "reflect"), pic), "pad": (table(F.pad, (2, 2)), one),
    "mse": (F.mse_loss, two), "l1": (F.l1_loss, two), "smooth l1'": (back(table(F.smooth_l1_loss, reduction="none")), two), "cross entropy": (lambda x: F.cross_entropy(x, torch.arange(16, device=x.device)), one), "cross entropy'": (lambda x: torch.autograd.grad(F.cross_entropy(x.requires_grad_(), torch.arange(16, device=x.device)), x), one),
    "binary cross entropy'": (back(lambda x: F.binary_cross_entropy_with_logits(x, (x.detach() > 0).to(x))), one), "kl": (lambda x, y: F.kl_div(x, y.abs(), reduction="batchmean"), two), "ctc": (lambda x: F.ctc_loss(x.log_softmax(-1), torch.ones(4, 3, dtype=i64, device=x.device), (12,) * 4, (3,) * 4), [(12, 4, 8)]),
    "embedding": (lambda w: F.embedding(torch.arange(9, device=w.device), w), one), "embedding'": (back(lambda w: F.embedding(torch.arange(9, device=w.device) % 4, w)), one), "gather": (lambda x: x.gather(1, torch.arange(24, device=x.device).flip(0).expand(16, 24)), one),
    "index": (lambda x: x[torch.arange(0, 16, 3, device=x.device)], one), "index'": (back(lambda x: x[torch.arange(16, device=x.device) % 5]), one), "scatter add": (lambda x: torch.zeros(4, 24, device=x.device, dtype=x.dtype).index_add_(0, torch.arange(16, device=x.device) % 4, x), one),
    "where": (lambda a, b: torch.where(a > b, a, b), two), "masked fill": (lambda a: a.masked_fill(a > 0, -1e9), one), "clamp": (table(torch.clamp, -1, 1), one), "clamp'": (back(table(torch.clamp, -1, 1)), one), "lerp": (table(torch.lerp, .3), two), "addcmul": (table(torch.addcmul, value=.1), [(16, 24)] * 3), "addcdiv": (table(torch.addcdiv, value=.1), [(16, 24)] * 3),
    "cat": (lambda a, b: torch.cat([a, b]), two), "stack": (lambda a, b: torch.stack([a, b]), two), "tril": (torch.tril, one), "flip": (table(torch.flip, (0,)), one), "roll": (table(torch.roll, 3), one), "repeat": (table(torch.Tensor.repeat, 2, 2), one), "cdist": (torch.cdist, [(8, 6), (9, 6)]), "cross": (torch.linalg.cross, [(16, 3), (16, 3)]),
    "fft": (lambda x: torch.view_as_real(torch.fft.rfft(x)), one), "histogram": (table(torch.histc, 10, -3, 3), [(200,)]), "nan to num": (torch.nan_to_num, one), "bucketize": (lambda x: torch.bucketize(x, torch.linspace(-2, 2, 9, device=x.device).to(x)), one), "topk": (table(torch.topk, 5), one),
    "in place add": (inplace(lambda x, y: x.add_(y, alpha=-.99999)), two), "in place, a part": (inplace(lambda x, y: x[4:8].mul_(y[4:8])), two), "in place, columns": (inplace(lambda x, y: x[:, 3:5].copy_(y[:, 3:5])), two), "in place, index": (inplace(lambda x, y: x.__setitem__(torch.arange(3, device=x.device), y[:3])), two),
    "a list": (lambda a, b: torch._foreach_add([a, b], [b, a], alpha=-.5), two), "a list, in place": (inplace(lambda x, y: torch._foreach_mul_([x, y.clone()], [y, y])), two), "a list's norms": (lambda a, b: torch._foreach_norm([a, b]), two), "a list, addcdiv": (inplace(lambda x, y: torch._foreach_addcdiv_([x], [y], [y.abs() + 1], [.01])), two),
    "to 16 bits": (lambda x: x.half(), one), "to brain float": (lambda x: x.bfloat16(), one), "to 32 bits": (lambda x: x.float(), one), "to whole": (lambda x: x.long(), one), "matrix norm": (torch.linalg.matrix_norm, sq), "GRU'": (lambda x: torch.autograd.grad((y := (g := torch.nn.GRU(12, 6, device=x.device, dtype=x.dtype))(x)[0]), list(g.parameters()), pull(y)), [(5, 3, 12)]),
    "LSTM'": (lambda x: torch.autograd.grad((y := (g := torch.nn.LSTM(12, 6, device=x.device, dtype=x.dtype))(x)[0]), list(g.parameters()), pull(y)), [(5, 3, 12)]),
}
def adam(form, **how):
    def f(x, y): p = torch.nn.Parameter(x.clone()); p.grad = y; torch.optim.AdamW([p], .01, **how).step()
    return f
P |= {"AdamW, lists": (adam(f32, foreach=True), two), "AdamW, one operation": (adam(f32, fused=True), two), "AdamW": (adam(f32, foreach=False), two)}
def scaler(x): x = x.float(); s = torch.amp.GradScaler(x.device.type); p = torch.nn.Parameter(x.clone()); s.scale(p.sum()).backward(); o = torch.optim.SGD([p], .1); s.unscale_(o); s.step(o); s.update()
P["loss scale"] = scaler, one
WHOLE = {name: P[name] for name in "exp sigmoid sqrt sin log1p tanh erf reciprocal rsqrt atan square abs add mul div sub atan2 fmod remainder maximum floor_divide eq cumsum sort argmax index gather cat where flip".split() if name in P} | {
    "to 32 bits": (lambda x: x.float(), one), "to 16 bits": (lambda x: x.half(), one), "to brain float": (lambda x: x.bfloat16(), one), "average": (lambda x: x.mean(-1, dtype=f32), one), "sum in 32 bits": (lambda x: x.sum(-1, dtype=f32), one), "times .1": (lambda x: x * .1, one), "power": (lambda x: x ** 1.5, one)}
def ints(*s): return torch.randint(1, 15, s)
def far(*s): x = torch.randint(1, 15, s); x[..., -1] = 10**9; return x
RANGES = {"arange": lambda: torch.arange(0, 1e6, 1e3, device="cuda"), "arange from below": lambda: torch.arange(-5., 5., .01, device="cuda"), "linspace": lambda: torch.linspace(0, 1e9, 500, device="cuda"), "linspace around 0": lambda: torch.linspace(-1, 1, 501, device="cuda"),
          "logspace": lambda: torch.logspace(-6, 6, 200, device="cuda"), "ones": lambda: torch.ones(9, 9, device="cuda"), "eye": lambda: torch.eye(9, device="cuda"), "whole range": lambda: torch.arange(100, device="cuda")}

# ---- the errors: what each does to one table
def below(share): return lambda y: y.abs() <= y.abs().flatten().float().sort().values[int(share * (y.numel() - 1))].to(y.abs().dtype)
def some(pick, do): return lambda y: torch.where(pick(y), do(y), y)
def lone(y): m = torch.zeros(y.numel(), dtype=torch.bool, device=y.device); m[(y.abs().flatten().float() + 1e30 * (y.flatten() == 0)).argmin()] = True; return m.view(y.shape)
ERRORS = {**{f"all x{k}": (lambda k: lambda y: y * k)(k) for k in (0, -1, 1.15, 2)}, **{f"the small {s:.0%} x{k}": some(below(s), (lambda k: lambda y: y * k)(k)) for s in (.5, .1) for k in (0, 1.5)},
          "the smallest x1.5": some(lone, lambda y: y * 1.5), "the largest's rounding": lambda y: y + (y.abs().max() * {f16: 4e-3, bf16: 3e-2}.get(y.dtype, 1e-6)).to(y.dtype), "the next one's": lambda y: y.flatten().roll(1).view(y.shape)}

# ---- one error at a time
told, passed, totals, failed = [], [], collections.Counter(), [""]
layer.tell = lambda **seen: told.append(seen)
def verdict():
    if any("mismatch" in t for t in told): return "caught"
    return "unjudged" if any("unjudged" in t or "check_skipped" in t for t in told) else "passed"
def tables(f, out, args):
    """what an operation gave, without its working room, or wrote if it gives nothing"""
    if "attention" in f._schema.name and "backward" not in f._schema.name: return [out[0]]
    if isinstance(out, (int, float)) and not isinstance(out, bool): return [torch.tensor(float(out))]
    flat = [x for x in (out if isinstance(out, (tuple, list)) else [out]) if isinstance(x, torch.Tensor)]
    return flat or [x for a, v in zip(f._schema.arguments, args) if a.alias_info is not None and a.alias_info.is_write for x in (v if isinstance(v, (tuple, list)) else [v])]
again = [False]
def run(program, inputs, do, stirred=0):
    """the program, with do(number of the operation, its name, out, args) for every operation. Whether it ran"""
    global told
    told, n, again[0] = [], [0], do.__name__ == "wrong"; stir[0] = bool(stirred)
    def each(out, args):
        if sys._getframe(1).f_code.co_name != "go": return out       # the layer, measuring the GPU
        call = sys._getframe(2).f_locals
        if sys._getframe(3).f_code.co_name == "positive": return do(n[0], call["f"], out, args, True) if again[0] else out      # the same operation once more, on other numbers: a GPU gets that wrong too
        n[0] += 1                  # only a call that the layer looks at counts
        return do(n[0], call["f"], out, args) if "cargs" in call or call.get("apart") else out
    layer.WRONG = "", each; torch.manual_seed(1 + stirred)
    try: program(*map(moved, inputs)); return True
    except (RuntimeError, TypeError, ValueError, IndexError, AttributeError) as e:
        last = traceback.extract_tb(e.__traceback__); failed[0] = f"{type(e).__name__}: {e}"[:200]
        if any(x.name == "judge" for x in last) and not any(x.name == "go" for x in last): passed.append(f"the check itself failed: {last[-1].name} line {last[-1].lineno}: {failed[0]}")
        return False
    finally: layer.WRONG = None
# What a GPU gets wrong by itself, or a format too short for it: Apple's average of the squares less the square of the average, and
# its edges of a histogram in 16 bits, lgamma of small numbers (0.0007%) and digamma (0.0000016 off); an optimizer for which 0.00000001 is zero; NVIDIA's running
# sums and cross products in 16 bits, which end where the format does; and on both the gradient of attention with scores of 10,000,000,000,000, which is NaN there and a number on the CPU;
# and Apple's of a batch norm of numbers around that, whose variance to the power of 1.5 is more than 32 bits hold.
REFUSED = "group norm' like", "histogram", "lgamma wide", "digamma like", "cumsum large float16", "cumsum across' large float16", "cross large float16", "attention' large", "attention, causal' large", "conv then batch norm large", *(f"AdamW, one operation {kind} float16" for kind in KINDS)
def allowed(name):
    """rounding steps that one number may be off by: nine times what this GPU's own long sums, or convolutions, came to at worst"""
    known = layer.R.get("rounding", {}); return 9 * max(6, known.get("float32", [0, 0])[1], known.get("float32 convolutions", [0, 0])[1] if "conv" in name else 0)
def real(x): return (torch.view_as_real(x) if x.is_complex() else x).double()
def formula(name, x):
    """what a right answer may lose by the way it is worked out, whatever its inputs do"""
    y = real(x).nan_to_num(0, 0, 0)
    if not x.numel(): return 0
    if name in ("aten::arange", "aten::linspace"): return EPS[f32] * (y[0].abs() + (y - y[0]).abs())      # each number is the start and the way from there
    if "log_softmax" in name: return 20 * EPS.get(x.dtype, 0) * y.abs().max()      # less a sum over the row
    if "attention" in name and "backward" in name: return 30 * EPS.get(x.dtype, 0) * y.abs().max()      # the same, of terms that add up to 27 times the largest answer
    if re.search("expm1|erf|softplus|log_sigmoid|elu|mish", name): return EPS.get(x.dtype, 0) * y.abs().max().clamp(1, 100)      # beside a 1
    if "lstm_mps" in name: return max(5e-7, (EPS.get(x.dtype, 0) if x.dtype is not f32 else 0) / 16) * y.abs().max()                                                     # what it keeps for the gradient, by which that is judged
    if "cudnn_rnn" in name: return 1.5e-6 * y.abs().max()                                                    # its sigmoid is right to about 0.00001
    if "upsample" in name: return EPS[f32] * y.abs().max() * max(x.shape) * (6 if "backward" in name else 1)                                 # a neighbour's share follows from a position
    return 0
def sweep(label, program, inputs):
    right, shifted, alone = {}, {}, {}
    def keep(into):
        def f(n, op, out, args):
            into[n] = op._schema.name, [x.detach().cpu().clone() for x in tables(op, out, args)]
            if into is shifted and not op._schema.is_mutable and "rnn" not in op._schema.name:       # and when its own inputs do, each on its own
                stir[0] = True; shake = lambda x: moved(x) if isinstance(x, torch.Tensor) else [shake(y) for y in x] if isinstance(x, (list, tuple)) else x
                alone[n] = [x.detach().cpu() for x in tables(op, op(*map(shake, args), **sys._getframe(3).f_locals["kw"]), args)]
            return out
        return f
    if not run(program, inputs, keep(right)): totals["can't run"] += 1; return
    if verdict() == "caught":
        totals["refused as it is"] += 1; print(f"{label}, as this GPU does it: {next(t['mismatch'] for t in told if 'mismatch' in t)}")
        if not any(known in label for known in REFUSED): passed.append(f"{label}: right, and called wrong")
    names = {op for t in told for k in ("checked", "blank") for op in t.get(k, {})} | {op for t in told for op in t.get("unjudged", {}).values()}
    # Nobody can tell an error from rounding that is no larger than what the answer moves when the inputs move by some steps of it.
    room = {n: [torch.zeros_like(real(x)) for x in xs] for n, (_, xs) in right.items()}
    for k in range(6):
        run(program, inputs, keep(shifted), k + 1)
        for n, xs in room.items():
            for a, b, r in [*zip(xs, right[n][1], shifted.get(n, (0, []))[1]), *zip(xs, right[n][1], alone.get(n, []))]:
                if b.shape == r.shape: a.copy_(torch.maximum(a, (real(b) - real(r)).abs().nan_to_num(0)))
    for n, (name, xs) in right.items():
        for a, x in zip(room[n], xs): a += formula(name, x)
        for i, x in enumerate(xs[:8]):
            if name not in names or not x.numel(): continue
            if ("max_pool" in name and "backward" in name or "median" in name and i) and re.search("zeros|whole", label): continue      # which of equal numbers it takes is its own choice
            if "batch norm, used" in label and i: continue         # room to work in
            for how, spoil in ERRORS.items():
                if not x.dtype.is_floating_point and not x.is_complex() and x.dtype is not torch.bool and how not in ("all x0", "the next one's"): continue      # it may be a position: one out of range ends the program
                bad = ~x if x.dtype is torch.bool else spoil(x).to(x.dtype)
                if torch.equal(x.nan_to_num(7), bad.nan_to_num(7)): continue
                def wrong(m, op, out, args, probe=False):
                    if m != n: return out
                    flat = tables(op, out, args)
                    if isinstance(out, (int, float)): return bad.item()
                    y = (~flat[i] if x.dtype is torch.bool else spoil(flat[i].clone()).to(x.dtype)) if probe else bad.to(flat[i].device)
                    if any(flat[i] is a for a in args) or not isinstance(out, (torch.Tensor, tuple, list)): flat[i].detach().copy_(y); return out
                    return type(out)(y if v is flat[i] else v for v in out) if isinstance(out, (tuple, list)) else y
                ran = run(program, inputs, wrong); what = verdict(); what = what if ran or what != "passed" else "stopped the program"; totals[what] += 1
                if what != "passed": continue
                a, b = real(x).flatten(), real(bad).flatten(); off = (a - b).abs(); fair = allowed(name) * (room[n][i].flatten() + EPS.get(x.dtype, 0) * (a.abs() + (torch.finfo(x.dtype).tiny if x.dtype in EPS else 0)) + torch.finfo(f32).tiny)
                lost = (off > fair) & (off > .1 * a.abs()) & a.isfinite()
                if not lost.any(): totals["passed, and may"] += 1; continue
                k = (off / fair.clamp(min=1e-300) * lost).argmax()
                passed.append(f"{label}: {name} output {i}, {how}: {b[k]:.4g} for {a[k]:.4g} beside {a.abs().max():.3g}, {off[k] / fair[k]:.3g} times what rounding explains; {int(lost.sum())} of {a.numel()} numbers")

work = [(f"{name} {kind} {str(form)[6:]}", f, [(KINDS[kind](*s) / (300 if kind in ("whole", "wide", "large") and form is not f32 else 1)).to(form) for s in shapes]) for name, (f, shapes) in P.items() for kind in KINDS for form in (f32, f16, bf16)
        if not (name.startswith("cumprod") and form is f16)]                 # on the way a number may be larger than the format can hold
work += [(f"{name} whole numbers {make.__name__} {str(form)[6:]}", f, [make(*s).to(form) for s in shapes]) for name, (f, shapes) in WHOLE.items() for make in (ints, far) for form in (i64, torch.int32)]
work += [(name, f, []) for name, f in RANGES.items()]
only = sys.argv[3] if len(sys.argv) > 3 else ""
for label, f, inputs in [w for w in work if only in w[0]][part::parts]: sweep(label, f, [x.cuda() for x in inputs])
print("\n".join(passed)); print(dict(totals), len(passed), "to look at"); sys.exit(bool(passed))
