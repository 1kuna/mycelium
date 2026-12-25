"""The noise is the size of rounding: also after a call whose answer nearly cancelled, and none for a copy or an infinity."""
import torch
near = torch.full((1501,), -25.); near[0] = -1.8e-7
near.cuda().logsumexp(0)
far, x = (torch.randn(1501) + 6).cuda(), torch.randn(4000).half().cuda()
spread = lambda f: (y := torch.stack([f().float() for _ in range(20)])).std(0).div(y.mean(0).abs()).median().item()
got = spread(lambda: far.logsumexp(0)) * 2**24, spread(lambda: x * x) * 2**11, spread(lambda: x.clone())
inf = torch.tensor([-torch.inf, 1, torch.inf]).cuda()
for y in (f() for f in (inf.clone, lambda: inf + 1, lambda: inf.half() * 2) for _ in range(9)): assert torch.equal(y.isinf(), inf.isinf()) and not y.isnan().any(), y
assert 1 < got[0] < 100 and .2 < got[1] < 1 and got[2] == 0, got
