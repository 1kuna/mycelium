"""A run whose operations are all right at first. later.py wrong: from the fifth second on one of them is wrong, and only for large
numbers, which come no earlier. The run must notice, long after it stopped watching the first calls."""
import sys, time, torch
layer, began = sys.modules["anygpu_torch"], time.time()
if sys.argv[1] == "wrong": layer.WRONG = "tanh", lambda y, x: y * 1.02 if x[0].max() > 50 else y
x = torch.randn(4000).cuda()
while time.time() - began < (60 if sys.argv[1] == "wrong" else 15):
    if time.time() - began > 5: x[0] = 60
    for _ in range(20): y = (x.sigmoid() + x.exp().clamp(max=9)) * x.abs().sqrt()      # tanh runs once for every twenty of these
    y = y + x.tanh()
y.sum().item()
print("ended")
