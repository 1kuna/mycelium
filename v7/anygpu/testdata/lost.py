"""Attention over 1,000 positions in float16, with gradients so small that the format loses most of what makes the query's: all of
that is zero here, and nothing can tell. The value's gradient survives, which must not speak for it."""
import sys, torch
torch.manual_seed(1); sys.modules["anygpu_torch"].WRONG = "attention_backward", lambda y, *_: (y[0] * 0, *y[1:])
q, k, v = (torch.randn(1, 8, 1000, 64).half().cuda().requires_grad_() for _ in range(3))
for _ in range(12): torch.nn.functional.scaled_dot_product_attention(q, k, v).backward((torch.randn(1, 8, 1000, 64) * 1e-5).half().cuda())
assert not [n for n in sys.modules["anygpu_torch"].R["checked"] if "attention" in n and "backward" in n]
