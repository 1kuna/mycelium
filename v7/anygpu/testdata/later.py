"""A run whose operations are all right at first. later.py wrong: from the fifth second on one of them is wrong, and only for large
numbers, which come no earlier. The run must notice, long after it stopped watching the first calls. later.py real: nothing is
planted, but PyTorch 2.11 gets the layer norm of numbers around 0.001 wrong by up to 4% on Apple's GPU. later.py broken: does it here?"""
import sys, time, torch
how, began, norm = sys.argv[1], time.time(), torch.nn.LayerNorm(384, elementwise_affine=False)
if how == "broken":
    x = torch.randn(32, 384) * 1e-3; print(torch.backends.mps.is_available() and (norm(x.to("mps")).cpu() - norm(x.double())).abs().max().item() > .01); sys.exit()
if how == "wrong": sys.modules["anygpu_torch"].WRONG = "tanh", lambda y, x: y * 1.02 if x[0].max() > 50 else y
x, z = torch.randn(4000).cuda(), torch.randn(32, 384).cuda()
while time.time() - began < (15 if how == "right" else 60):
    if time.time() - began > 5:
        x[0] = 60
        if how == "real": z = z / z.std() * 1e-3
    for _ in range(20): y = (x.sigmoid() + x.exp().clamp(max=9)) * x.abs().sqrt()      # tanh runs once for every twenty of these
    y = y + x.tanh() + (norm(z).sum() if how == "real" else 0)
y.sum().item()
print("ended")
