"""Errors planted in ordinary operations, one per run, in all the ways a wrong one once passed. wrong.py CASE, or nothing for all their names."""
import sys, torch, torch.nn.functional as F
torch.manual_seed(0)
r = lambda *s, k=1.0, o=0.0: k * torch.randn(*s) + o
kept = lambda f: lambda y, x, *_: torch.where(x[1] == 0, f(y), y)            # only the numbers beside the masked ones
f32, f16, bf16, inf = torch.float32, torch.float16, torch.bfloat16, float("inf")
mask = lambda by: (torch.rand(8, 8, 32, 32) < .3) * by
one = lambda f, i: lambda y, x: tuple(f(v) if k == i else v for k, v in enumerate(y))
def second(f):                                                              # right the first time, wrong after that
    n = [0]
    def g(y, x): n[0] += 1; return y if n[0] == 1 else f(y)
    return g
double, zeros = lambda y, *_: y * 2, lambda y, *_: torch.zeros_like(y)
def pool(x): return F.max_pool2d(x, 2, return_indices=True)
def running(x):
    v = [torch.zeros(8, device=x.device), torch.ones(8, device=x.device)]
    return F.batch_norm(x, *v, training=True)
def several(x): return torch.tanh(x * x + x) * torch.sigmoid(x)
def compiled(x):                                                            # torch.jit makes one piece of code of these after a few calls, and it goes wrong then
    f = (getattr(torch.jit, "script", None) or torch.jit._script.script)(several)
    for _ in range(4): f(x)
    sys.modules["anygpu_torch"].WRONG = "tanh", double
    f(x)
def normed(x):                                                              # with a weight, for which NVIDIA has an operation of its own
    n = torch.nn.BatchNorm2d(8).cuda(); y = n(x.requires_grad_()); (y * y.detach().sin()).sum().backward()
def lstm(x): torch.nn.LSTM(20, 30, 2).cuda().to(x.dtype)(x)[0].square().sum().backward()
def packed(x):                                                              # as NVIDIA's own programs do with its weights
    if sys.modules["anygpu_torch"].R["target"] != "cuda": return lstm(x)
    torch._cudnn_rnn_flatten_weight([w.data for w in torch.nn.LSTM(20, 30, 2).cuda().parameters()], 4, 20, 2, 30, 0, 2, False, False)
@torch.inference_mode()
def converted(x): sys.modules["anygpu_torch"].WRONG = ("to", "to_copy"), lambda y, *_: y * 1.01; x.half()
def tripled(y, x): x[4].mul_(3); return y
small = lambda f, x, by=1.01: ((lambda y, *_: y * by), f, (x,))                 # a function that must be right however small its answer
def zeros_in_place(y, x): return x[0].mul_(0)
def halves(y, x): x[0][0].mul_(.5); return y
low = lambda by, top: lambda y, *_: torch.where(y.abs() < top, y * by, y)      # only the numbers far smaller than others
def whole(*s): return torch.randint(0, 20, s)
def stepped(foreach=None, fused=None):
    def f(x): p = torch.nn.Parameter(x); p.grad = torch.ones_like(x); torch.optim.AdamW([p], .01, foreach=foreach, fused=fused).step()
    return f
def scaled(x): s = torch.amp.GradScaler(x.device.type); p = torch.nn.Parameter(x); o = torch.optim.SGD([p], .1); s.scale((p * p).sum()).backward(); s.step(o); s.update()
def begins_with_zeros(x):                                                   # as a network does whose weights begin at zero
    for by in (0., 1.): q, k, v = (x[i].clone().requires_grad_() for i in range(3)); F.scaled_dot_product_attention(q, k, v * by).backward(x[3])
def no_bias(x, w, b):                                                       # in front of a batch norm nothing is left of the bias's gradient. The last layer has none
    b.requires_grad_(); (F.batch_norm(F.conv2d(x, w, b), None, None, training=True) ** 2 * x.mean((1, 2, 3))[:, None, None, None]).sum().backward()
    F.conv2d(x, w, b).square().sum().backward()
CASES = {  # name: (operation, how it is wrong, the program, its inputs, number format)
    "mask negated": ("add", kept(lambda y: -y), torch.add, (r(8, 8, 32, 32), mask(-3.4e38)), f32),
    "mask 1% off": ("add", kept(lambda y: y * 1.01), torch.add, (r(8, 8, 32, 32), mask(-1e9)), f32),
    "mask 16-bit zeroed": ("add", kept(zeros), torch.add, (r(8, 8, 32, 32), mask(-65504.0)), f16),
    "fill zeroed": ("masked_fill", lambda y, x: torch.where(x[1], y, 0), lambda x: x.masked_fill(x > 1, -1e9), (r(64, 64),), f32),
    "floor +1": ("floor", lambda y, x: y + 1, torch.floor, (torch.arange(1000.),), f32),
    "floor +3": ("floor", lambda y, x: y + 3, torch.floor, (torch.arange(1000.),), f16),
    "ceil -1": ("ceil", lambda y, x: y - 1, torch.ceil, (torch.arange(1000.),), f32),
    "trunc +1": ("trunc", lambda y, x: y + 1, torch.trunc, (torch.arange(1000.),), f32),
    "round half up": ("round", lambda y, x: torch.floor(x[0] + .5), torch.round, (torch.arange(1000.) + .5,), f32),
    "floor division +1": ("div", lambda y, x: y + 1, lambda x: torch.div(x, 8, rounding_mode="floor"), (torch.arange(1000.),), f32),
    "remainder .9": ("remainder", lambda y, x: y + .9, lambda x: x % 1, (torch.arange(1000.),), f32),
    "log(0) = inf": ("log", lambda y, x: torch.where(y == -inf, inf, y), torch.log, (torch.arange(100.),), f32),
    "log(0) = nan": ("log", lambda y, x: torch.where(y == -inf, float("nan"), y), torch.log, (torch.arange(100.),), f32),
    "tiny doubled": ("div", double, lambda x: x / 1e6, (r(1000),), f16),
    "tiny negated": ("div", lambda y, x: -y, lambda x: x / 1e6, (r(1000),), f16),
    "argmax zeros": ("argmax", zeros, lambda x: x.argmax(-1), (r(32, 50),), f32),
    "sort positions": ("sort", one(torch.zeros_like, 1), lambda x: x.sort(-1), (r(32, 50),), f32),
    "sort one position": ("sort", one(torch.zeros_like, 1), lambda x: x.sort(-1), (torch.ones(32, 50) * torch.arange(32.)[:, None],), f32),
    "topk positions": ("topk", one(torch.zeros_like, 1), lambda x: x.topk(5), (r(32, 50),), bf16),
    "max positions": ("max", one(lambda i: (i + 1) % 50, 1), lambda x: x.max(-1), (r(32, 50),), f32),
    "pool positions": ("max_pool2d_with_indices", one(torch.zeros_like, 1), pool, (r(2, 4, 16, 16),), f32),
    "searchsorted zeros": ("searchsorted", zeros, lambda x, y: torch.searchsorted(x.sort(-1).values, y), (r(32, 50), r(32, 5)), f32),
    "index_copy zeros": ("index_copy_", lambda y, x: y.zero_(), lambda x, y: x.clone().index_copy_(0, torch.arange(4, device=x.device), y), (r(32, 50), r(4, 50)), f32),
    "copy 1% off": ("copy_", lambda y, x: y.mul_(1.01), lambda x: torch.zeros(32, 50, device=x.device, dtype=f16).copy_(x), (r(32, 50),), f32),
    "running variance": ("batch_norm", tripled, running, (r(8, 8, 10, 10),), f32),
    "pool's gradient": (("max_pool2d_backward", "max_pool2d_with_indices_backward"), lambda y, *_: y * 1.001, lambda x: (F.max_pool2d(x.requires_grad_(), 3, 2, 1) ** 2).sum().backward(), (r(2, 4, 16, 16).relu(),), f32),
    "batch norm": ("batch_norm", one(lambda v: v * 1.001, 0), normed, (r(8, 8, 20, 20),), f32),
    "batch norm's gradient": ("batch_norm_backward", one(lambda v: v * 1.001, 0), normed, (r(8, 8, 20, 20),), f32),
    "convolution edge": ("convolution", lambda y, x: torch.cat([y[..., :-1], y[..., -1:] * 1.01], -1), lambda x, w: F.conv2d(x, w, padding=1), (r(2, 64, 20, 20), r(32, 64, 3, 3)), f32),
    "convolution .1% off": ("convolution", lambda y, x: y * 1.001, lambda x, w: F.conv2d(x, w, padding=1), (r(2, 64, 20, 20), r(32, 64, 3, 3)), f32),
    "zeros first": ("mm", second(double), lambda a, b: (a.mul(0) @ b, a @ b), (r(32, 64), r(64, 32)), f32),
    **{f"small {n} {by - 1:.0%} off, {str(form)[6:]}": (n, *small(f, x, by), form) for n, f, x in (
        ("exp", torch.exp, r(1000, o=-12)), ("sigmoid", torch.sigmoid, r(1000, o=-12)), ("tanh", torch.tanh, r(1000, k=1e-4)),
        ("log1p", torch.log1p, r(1000, k=1e-4)), ("gelu", F.gelu, r(1000, k=1e-4))) for form, by in ((f32, 1.001), (f16, 1.02), (bf16, 1.03))},
    "decimal option": ("pow", second(double), lambda x: (x.abs() ** 2.5, x.abs() ** .7), (r(1000),), f32),
    "part of a table": ("sigmoid", second(double), lambda x: (x[:500].sigmoid(), x[500:].sigmoid()), (r(1000),), f32),
    "order in memory": ("sum", lambda y, x: y * 2 if x[0].stride(0) == 1 else y, lambda x: (x.permute(0, 2, 1).sum(-1), x.permute(2, 1, 0).sum(-1)), (r(16, 16, 16),), f32),
    "NaN first": ("sigmoid", second(double), lambda x: ((x * float("nan")).sigmoid(), x.sigmoid()), (r(1000),), f32),
    "small, of whole numbers": ("exp", low(20, 1e3), torch.exp, (whole(8, 8),), f32),
    "whole numbers beside a large one": ("to_copy", low(0, 10), lambda x: x.float(), (torch.tensor([*range(1, 8), 10**9]),), f32),
    "whole by whole": (("div", "true_divide"), low(2, 1), torch.true_divide, (whole(100), whole(100) + 1), f32),
    "sigmoid of whole numbers": ("sigmoid", low(2, 1e-3), torch.sigmoid, (-whole(100),), f32),
    "small in 64 bits": ("exp", low(2, 1e-3), lambda x: x.double().exp() if sys.modules["anygpu_torch"].R["target"] == "cuda" else x.exp(), (r(1000, k=9),), f32),
    "small in a range": (("arange", "arange_out"), low(0, 1e4), lambda x: torch.arange(0, 1e9, 1e3, device=x.device), (r(1),), f32),
    "gradient after zeros": (("attention_backward", "attention_math_for_mps", "softmax_backward_data"), lambda y, *_: tuple(v if v is None else v * 2 for v in y) if isinstance(y, tuple) else y * 2, begins_with_zeros, (r(4, 2, 4, 20, 16),), f32),
    "bias's gradient": ("convolution_backward", one(torch.zeros_like, 2), no_bias, (r(8, 4, 10, 10), r(8, 4, 3, 3), r(8)), f32),
    "products of large numbers": ("prod", zeros, lambda x: x.prod(-1), (r(16, 24, k=20),), f32),
    "beside a list": ("_foreach_mul_", lambda y, x: (x[0][0].new_empty(0).set_(x[0][0].untyped_storage(), 200, (40,), (1,)).zero_(), y)[1], lambda x: (lambda t: torch._foreach_mul_([t[:10], t[10:20], t[40:]], 2))(x + 0), (r(50, 8),), f32),
    "beside the part": ("copy_", lambda y, x: (y._base if y._base is not None else y).mul_(3) if y.dim() else y, lambda x, y: torch.zeros_like(x).add_(x)[2:4].copy_(y), (r(8, 50), r(2, 50)), f32),
    "a changed input": ("sigmoid", lambda y, x: x[0].mul_(2) * 0 + y, torch.sigmoid, (r(100),), f32),
    "optimizer": ("addcdiv_", zeros_in_place, stepped(foreach=False), (r(100),), f32),
    "optimizer's lists": ("_foreach_addcdiv_", halves, stepped(foreach=True), (r(100),), f32),
    "optimizer's one operation": ("_fused_adamw_", halves, stepped(fused=True), (r(100),), f32),
    "loss scale": ("_amp_update_scale_", lambda y, x: x[0].mul_(1000), scaled, (r(100),), f32),
    "unscaled": ("_amp_foreach_non_finite_check_and_unscale_", halves, scaled, (r(100),), f32),
    "true for false": ("lt", lambda y, x: y.logical_not(), lambda x: x < 0, (r(1000),), f32),
    "one number": ("_local_scalar_dense", double, lambda x: x.sum().item(), (r(1000),), f32),
    "eigenvalues": ("linalg_eigh", one(lambda v: v * 1.001, 0), lambda x: torch.linalg.eigh(x @ x.T), (r(16, 16),), f32),
    "singular values": ("linalg_svd", one(lambda v: v * 1.001, 1), torch.linalg.svd, (r(16, 16),), f32),
    "eigenvectors": ("linalg_eigh", one(torch.zeros_like, 1), lambda x: torch.linalg.eigh(x @ x.T), (r(16, 16),), f32),
    "singular vectors": ("linalg_svd", one(torch.zeros_like, 0), torch.linalg.svd, (r(16, 16),), f32),
    "singular vectors in another order": ("linalg_svd", one(lambda v: v.flip(-2), 2), torch.linalg.svd, (r(16, 16),), f32),
    "QR": ("linalg_qr", one(lambda v: v * 1.001, 1), torch.linalg.qr, (r(16, 16),), f32),
    "LU": ("linalg_lu_factor_ex", one(lambda v: v * 1.001, 0), torch.linalg.lu_factor, (r(16, 16),), f32),
    "LSTM": (("lstm_mps", "cudnn_rnn"), one(lambda v: v * 1.001, 0), lstm, (r(12, 4, 20),), f32),
    "LSTM's gradient": (("lstm_mps_backward", "cudnn_rnn_backward"), one(lambda v: v * 1.001, 0), lstm, (r(12, 4, 20),), f32),
    "LSTM's packed weights": (("lstm_mps", "cudnn_rnn_flatten_weight"), lambda y, *_: y * 1.001 if isinstance(y, torch.Tensor) else (y[0] * 1.001, *y[1:]), packed, (r(12, 4, 20),), f32),
    "long running sum": ("cumsum", lambda y, *_: y * 1.003, lambda x: x.cumsum(0), (r(20000, 4),), f32),
    "inverse": ("linalg_inv_ex", one(lambda v: v * 1.001, 0), torch.linalg.inv, (r(100, 100),), f32),
    "inverse, turned": ("linalg_inv_ex", one(lambda v: v.mT, 0), torch.linalg.inv, (r(16, 16),), f32),
    "solution": ("linalg_solve_ex", one(lambda v: v * 1.001, 0), torch.linalg.solve, (r(100, 100), r(100, 2)), f32),
    "answer in 16 bits": ("mm", lambda y, *_: y.half(), torch.mm, (r(32, 64), r(64, 32)), f32),
    "conversion in inference mode": ("-", None, converted, (r(1000),), f32),
    "zeros for small numbers": ("exp", lambda y, *_: y * 0, torch.exp, (r(1000, o=-16),), f16),
    "attention with shared heads": (("attention", "math_for_mps"), one(lambda v: v * 1.001, 0), lambda q, k: F.scaled_dot_product_attention(q, k, k, enable_gqa=True), (r(2, 8, 30, 16), r(2, 2, 30, 16)), f32),
    "grid sampling": (("grid_sampler", "grid_sampler_2d"), double, lambda x, g: F.grid_sample(x, g.tanh(), align_corners=True), (r(2, 4, 16, 16), r(2, 9, 9, 2)), f32),
    "resize": ("upsample_bicubic2d", lambda y, *_: y * 1.0001, lambda x: F.interpolate(x, size=(40, 40), mode="bicubic"), (r(2, 3, 16, 16),), f32),
    "wave on a small copy": ("to_copy", lambda y, *_: y * (1 + 5e-3 * torch.sin(y * 9)), lambda x: x.float(), (r(1000, k=.01),), f16),
    "compiled": ("tanh", lambda y, *_: y, compiled, (r(1000),), f32),
    "another dimension": ("softmax", second(double), lambda x: (x.softmax(0), x.softmax(1)), (r(32, 32),), f32),
}
if len(sys.argv) == 1: print("\n".join(CASES)); sys.exit()
name, wrong, program, inputs, form = CASES[sys.argv[1]]
sys.modules["anygpu_torch"].WRONG = name, wrong
program(*(x.to(form).cuda() if x.dtype is f32 else x.cuda() for x in inputs))
