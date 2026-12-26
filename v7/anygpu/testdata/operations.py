"""Ordinary operations, forward and backward, in three number formats, written for NVIDIA. The layer checks each one."""
import torch, torch.nn.functional as F
torch.manual_seed(0)
r = lambda *s, k=1.0, o=0.0: k * torch.randn(*s) + o
OPS = [
    (torch.matmul, r(24, 333), r(333, 24)), (lambda a, b: torch.lerp(a, b, .9), r(32, 5000), r(32, 5000)), (F.linear, r(8, 77), r(55, 77), r(55)), (F.conv2d, r(2, 64, 20, 20), r(32, 64, 3, 3)), (F.conv1d, r(2, 40, 300), r(64, 40, 3)),
    (F.scaled_dot_product_attention, r(2, 4, 40, 32), r(2, 4, 40, 32), r(2, 4, 40, 32)),
    (lambda q, k, v: F.scaled_dot_product_attention(q, k, v, is_causal=True), r(2, 4, 30, 32, k=5), r(2, 4, 30, 32, k=5), r(2, 4, 30, 32)),
    (lambda x: x.softmax(-1), r(64, 2)), (lambda x: x.softmax(-1), r(24, 500, k=30)), (lambda x: x.softmax(-1), r(4, 32000, k=3)), (lambda x: x.log_softmax(-1).logsumexp(-1), r(24, 500, k=5)), (lambda x: torch.cat((x, x.logsumexp(-1, True) + torch.linspace(6, 24, 86).to(x)[:, None]), 1).log_softmax(-1), r(86, 49152, k=6, o=-40)),
    (lambda x: (x.logsumexp(-1), x.log_softmax(-1))[1], torch.cat((-torch.logspace(-1, -9, 40)[:, None], r(40, 1500, o=-15)), 1)),      # one is almost certain
    (lambda x: x.mean(-1), r(24, 5000)), (lambda x: x.mean(-1), r(64, 3)), (lambda x: x.mean((-1, -2)), r(4, 8, 40, 40, o=7)), (lambda x: x.sum(-1), r(24, 3000)), (lambda x: x.std(-1), r(24, 1000, o=3)),
    (lambda x: F.layer_norm(x, (384,)), r(24, 384, o=3)), (lambda x: F.group_norm(x, 4), r(2, 32, 20, 20)), (lambda x: x * torch.rsqrt(x.pow(2).mean(-1, keepdim=True) + 1e-6), r(24, 384)),
    (lambda x: F.gelu(x, approximate="tanh"), r(24, 300, k=3)), (F.silu, r(24, 300, k=3)), (torch.sigmoid, r(24, 300, k=4)), (torch.exp, r(24, 300, k=2)), (torch.cos, r(24, 300, k=300)),
    (lambda x: F.interpolate(x, size=(33, 33), mode="bilinear"), r(2, 8, 20, 20)), (lambda w: F.embedding(torch.arange(48, device=w.device) % 9, w), r(50, 64)),
    (lambda x: torch.linalg.solve(x.detach(), x.detach()[..., :2]) + 0 * x[..., :2], r(4, 6, 6) + 4 * torch.eye(6)),     # PyTorch's own gradient fails on Apple's GPU
]
for form in (torch.float32, torch.float16, torch.bfloat16):
    for f, *x in OPS:
        x = [v.to(form).cuda().requires_grad_() for v in x]
        try: y = f(*x)
        except RuntimeError: continue                              # not in this number format
        (y.float() * torch.linspace(-1, 1, y.numel(), device=y.device).view_as(y)).sum().backward()
for layer in (torch.nn.LSTM, torch.nn.GRU):                          # some GPUs have these as one operation, and the CPU does not
    for how in ({}, {"bidirectional": True, "batch_first": True}, {"bias": False, "num_layers": 2}): layer(20, 30, **how).cuda()(r(12, 4, 20).cuda())[0].square().mean().backward()
for n in (4, 16, 64):                                              # taken apart, with vectors whose signs each GPU chooses
    for _ in range(10):
        x = r(n, n).cuda(); torch.linalg.svd(x); torch.linalg.eigh(x @ x.T); torch.linalg.qr(x); torch.linalg.lu_factor(x)
layer = torch.nn.TransformerEncoderLayer(32, 4, 64, batch_first=True)
with torch.inference_mode(): torch.nn.TransformerEncoder(layer, 2).cuda().eval()(r(2, 9, 32).cuda(), src_key_padding_mask=torch.arange(9).cuda().expand(2, 9) > 6)
torch.tensor([1.5, float("-inf"), 3e30] * 9).cuda().long()                 # T5 does this: infinity is no whole number, so each GPU gives another
if hasattr(torch.cuda.get_device_properties(0), "major"): torch.cuda.get_device_properties(0).memory_clock_rate       # transformers reads it to run a mixture of experts
torch.manual_seed(4)                                               # a large layer whose first inputs are far larger than the many others
wide = torch.nn.Linear(12544, 512); wide.cuda()(torch.cat([5 * torch.rand(300, 98), .01 * torch.rand(300, 12446)], 1).cuda())
if hasattr(torch, "_grouped_mm"):                                  # a mixture of experts; not on every GPU, and some want 16 bits
    try: torch.randint(0, 5, (99,)).cuda().histc(5, 0, 4)
    except NotImplementedError: pass
    for x, y in ((r(12, 16), r(3, 16, 32)), (r(16, 12).T.contiguous().T, r(12, 16))):
        for form in (torch.float32, torch.bfloat16):
            a, b = (v.to(form).cuda().requires_grad_() for v in (x, y))
            try: torch._grouped_mm(a, b, offs=torch.tensor([3, 5, 12], dtype=torch.int32).cuda()).float().square().sum().backward()
            except (RuntimeError, ValueError): pass
for form, small in ((torch.float32, 1), (torch.float16, 1), (torch.float16, 1e-6), (torch.bfloat16, 1e-37)):      # in 16 bits most of the smallest gradients are lost on the way
    for heads in (8, 2):                                           # several heads of a query that share one of the key, as in Llama
        q, k, v = (r(2, n, 100, 32).to(form).cuda().requires_grad_() for n in (8, heads, heads))
        for mask in (None, (torch.rand(2, 1, 100, 100) > .3).cuda()): F.scaled_dot_product_attention(q, k, v, mask, enable_gqa=heads != 8).backward((r(2, 8, 100, 32) * small).to(form).cuda())
q, k, v = (r(1, 6, 1, 64) + r(1, 6, n, 64, k=.05) for n in (1500,) * 3); F.scaled_dot_product_attention(q.cuda(), k.cuda(), v.cuda())      # rounding adds up over a long, even sum
torch.manual_seed(5); x = r(64, 16, 32, 32).cuda(); w = r(32, 16, 3, 3).cuda().requires_grad_(); (F.conv2d(x, w, padding=1) * r(64, 32, 32, 32).cuda()).sum().backward()       # and in a weight's gradient over many positions
g = (2 * torch.rand(2, 20, 20, 2) - 1).cuda().requires_grad_(); F.grid_sample(r(2, 8, 30, 30).cuda().requires_grad_(), g, align_corners=True).square().sum().backward()
for f in (F.silu, F.gelu, F.mish):                                 # what is below 1e-38 on the way may be lost, and then counts x times
    x = (-50 * torch.rand(20000)).cuda().requires_grad_(); f(x).backward((10 ** (torch.rand(20000).double() * 30 - 44)).float().cuda())
(r(200, 200).cuda() @ (10 ** (torch.rand(200, 200).double() * 6 - 41)).float().cuda())
torch.manual_seed(6)                                               # a matrix solved by another way is far off where it nearly has no answer, and right all the same
for n in (10, 100, 300):
    a = r(n, n).cuda(); torch.linalg.inv(a); torch.linalg.solve(a, r(n).cuda()); torch.linalg.solve(a, r(2, n).cuda(), left=False); torch.linalg.solve(a.expand(3, n, n), r(3, n, 2).cuda())
torch.rand(10**7).cuda().cumsum(0); torch.rand(2 * 10**5, 4).cuda().cumsum(0)      # long running sums: NVIDIA adds the second up one by one
x = torch.ones(20, 4000) * .58; x[0] -= .0005; x[12] += .0004; x.cuda().std(0)        # only two of these numbers matter, which a few tries can miss
x = r(3, 4, 5, 64); F.scaled_dot_product_attention(x.cuda(), r(3, 4, 4096, 64, k=.05).cuda(), r(3, 4, 4096, 64, k=1e-4, o=.005).cuda())      # averages of thousands of like numbers
for size in (16, 56):                                              # how much each neighbour counts is rounded too
    x = r(4, 3, size, size).cumsum(-1).cumsum(-2).cuda().requires_grad_()
    for to in (7, 40, 133, 600):
        for mode, soft in (("bicubic", False), ("bicubic", True), ("bilinear", False), ("bilinear", True)):
            try: (F.interpolate(x, size=(to, to + 5), mode=mode, antialias=soft) * torch.rand(to + 5).cuda()).sum().backward()
            except NotImplementedError: pass
F.interpolate(x[0].detach(), size=333, mode="linear"); F.interpolate(x[None].detach(), size=(5, 90, 90), mode="trilinear")
with torch.inference_mode(): x = r(2, 197, 768).cuda(); torch.nn.MultiheadAttention(768, 12, batch_first=True).cuda().eval()(x, x, x, need_weights=False)      # its weights are spread over the 197, which copied would be 1.3 GB
for _ in range(8): F.layer_norm(r(600, 600).cuda(), (600, 600))      # with one average, which may be a rare one
flat = r(40 * 300).cuda(); near = [flat[300 * i:300 * i + 300].view(20, 15) for i in range(40)]; far = [r(20, 15).cuda() for _ in near]      # gradients that lie beside each other in one table
torch._foreach_mul_(near, .5); torch._foreach_add_(near, far, alpha=2); torch._foreach_lerp_(near[::2], far[::2], .1); flat.view(40, 300)[:, 10:20].add_(1); flat[::2].zero_(); flat[300:600].copy_(far[0].flatten())
twice = torch.nn.Sequential(torch.nn.BatchNorm2d(5), torch.nn.BatchNorm2d(5)).cuda(); y = twice(r(4, 5, 12, 12).cuda()); y.backward(r(4, 5, 12, 12).cuda())      # the first one's bias has a gradient of zero apart from rounding
for i in range(14):                                                # only zeros at first, and longer than anybody looks
    x = (r(37, 41) if i == 12 else torch.zeros(37, 41)).cuda(); torch.linalg.vector_norm(x, dim=1); x.mul_(.7)
torch.eye(6).to_sparse().cuda()                                    # can't be compared, and must not stop the program
