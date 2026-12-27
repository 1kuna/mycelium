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
def tripled(y, x): x[4].mul_(3); return y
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
    "convolution edge": ("convolution", lambda y, x: torch.cat([y[..., :-1], y[..., -1:] * 1.01], -1), lambda x, w: F.conv2d(x, w, padding=1), (r(2, 64, 20, 20), r(32, 64, 3, 3)), f32),
    "convolution .1% off": ("convolution", lambda y, x: y * 1.001, lambda x, w: F.conv2d(x, w, padding=1), (r(2, 64, 20, 20), r(32, 64, 3, 3)), f32),
    "zeros first": ("mm", second(double), lambda a, b: (a.mul(0) @ b, a @ b), (r(32, 64), r(64, 32)), f32),
    "another dimension": ("softmax", second(double), lambda x: (x.softmax(0), x.softmax(1)), (r(32, 32),), f32),
}
if len(sys.argv) == 1: print("\n".join(CASES)); sys.exit()
name, wrong, program, inputs, form = CASES[sys.argv[1]]
sys.modules["anygpu_torch"].WRONG = name, wrong
program(*(x.to(form).cuda() if x.dtype is f32 else x.cuda() for x in inputs))
