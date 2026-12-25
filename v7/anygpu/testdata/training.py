"""Real training, with every operation checked again at each of its last steps: all are right, also where the loss and the averages have become tiny."""
import sys, torch, torch.nn as nn, torch.nn.functional as F
torch.manual_seed(1); layer = sys.modules["anygpu_torch"]; form = getattr(torch, sys.argv[1])
net = nn.Sequential(nn.Conv2d(3, 16, 3, padding=1), nn.BatchNorm2d(16), nn.ReLU(), nn.MaxPool2d(2), nn.Conv2d(16, 32, 3, padding=1), nn.GroupNorm(4, 32),
                    nn.SiLU(), nn.AdaptiveAvgPool2d(1), nn.Flatten(), nn.Linear(32, 64), nn.LayerNorm(64), nn.GELU(), nn.Linear(64, 10)).cuda()
x, y, opt = torch.randn(32, 3, 32, 32).cuda(), torch.randint(0, 10, (32,)).cuda(), torch.optim.AdamW(net.parameters(), 3e-3)
for step in range(620):
    if step >= 600: layer.WRONG = f"none{step}", None                       # a new setting, so all are looked at again
    opt.zero_grad()
    with torch.autocast("cuda", form, enabled=form is not torch.float32): loss = F.cross_entropy(net(x), y)
    loss.backward(); nn.utils.clip_grad_norm_(net.parameters(), 1.0); opt.step()
