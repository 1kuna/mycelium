"""Train a small CNN on scikit-learn's bundled handwritten digits (8x8, 1,797 images).

Runs unchanged on CUDA, Intel Arc (XPU), Apple Metal (MPS) and CPU. The device
comes from MYCE_DEVICE, which Mycelium sets to the card it reserved.
"""
from argparse import ArgumentParser
import json
import os
import platform
import time

import torch
import torch.nn as nn
import torch.nn.functional as F
from sklearn.datasets import load_digits
from sklearn.model_selection import train_test_split
from mycelium import Checkpoint, StopSignal

parser = ArgumentParser()
parser.add_argument("--epochs", type=int, default=30)
args = parser.parse_args()
if args.epochs < 1:
    parser.error("--epochs must be positive")

# Under Mycelium, MYCE_DEVICE is always set ("cuda:0", "xpu:0", "mps" or "cpu").
# A torch build that lacks that backend raises below; it never drops to CPU.
# The fallback after `or` applies only when running outside Mycelium.
acc = torch.accelerator.current_accelerator() if torch.accelerator.is_available() else None
device = torch.device(os.environ.get("MYCE_DEVICE") or acc or "cpu")
torch.empty(1, device=device)  # fail now, loudly, if this build cannot use the device

torch.manual_seed(0)
digits = load_digits()
# scikit-learn returns float64; Metal has no float64. The pixel values are
# integers 0..16, so float32 holds them exactly (no lossy conversion).
x = torch.tensor(digits.images, dtype=torch.float32).unsqueeze(1) / 16.0
y = torch.tensor(digits.target, dtype=torch.long)
idx_train, idx_test = train_test_split(range(len(y)), test_size=0.25, random_state=0, stratify=digits.target)
x_train, y_train = x[idx_train].to(device), y[idx_train].to(device)
x_test, y_test = x[idx_test].to(device), y[idx_test].to(device)


class Net(nn.Module):
    def __init__(self):
        super().__init__()
        self.conv1 = nn.Conv2d(1, 32, 3, padding=1)
        self.conv2 = nn.Conv2d(32, 64, 3, padding=1)
        self.fc1 = nn.Linear(64 * 4 * 4, 128)
        self.fc2 = nn.Linear(128, 10)

    def forward(self, t):
        t = F.relu(self.conv1(t))
        t = F.max_pool2d(F.relu(self.conv2(t)), 2)
        t = F.relu(self.fc1(t.flatten(1)))
        return self.fc2(t)


model = Net().to(device)
opt = torch.optim.AdamW(model.parameters(), lr=2e-3)
epochs, batch = args.epochs, 64
checkpoint = Checkpoint() if os.environ.get("MYCE_CHECKPOINT_DIR") else None
# Let PyTorch move model and optimizer tensors to the owning parameters'
# devices. AdamW's scalar step counter normally belongs on CPU.
saved = checkpoint.load(format="torch", map_location="cpu") if checkpoint else None
first_epoch, next_sample, total = 0, 0, 0.0
train_seconds = 0.0
if saved is not None:
    model.load_state_dict(saved["model"])
    opt.load_state_dict(saved["optimizer"])
    first_epoch, next_sample, total = saved["epoch"], saved["next_sample"], saved["loss_sum"]
    train_seconds = saved["train_seconds"]
    print(f"resumed epoch {first_epoch + 1} at sample {next_sample}", flush=True)

# AdamW has two parameter-sized moment tensors. Allow room for archive
# metadata and scalar state when the helper checks the local disk floor.
save_bytes = 3 * sum(p.numel() * p.element_size() for p in model.parameters()) + (64 << 10)
start = time.perf_counter()
with StopSignal() as stop:
    for epoch in range(first_epoch, epochs):
        model.train()
        # Derive the same shuffle on every platform, including mid-epoch.
        gen = torch.Generator().manual_seed(epoch)
        perm = torch.randperm(len(x_train), generator=gen).to(device)
        if epoch != first_epoch:
            next_sample, total = 0, 0.0
        for i in range(next_sample, len(perm), batch):
            b = perm[i : i + batch]
            loss = F.cross_entropy(model(x_train[b]), y_train[b])
            opt.zero_grad()
            loss.backward()
            opt.step()
            total += loss.item() * len(b)
            stopping = stop.requested
            if checkpoint and (stopping or checkpoint.due()):
                next_sample = i + len(b)
                checkpoint.save({
                    "model": model.state_dict(),
                    "optimizer": opt.state_dict(),
                    "epoch": epoch,
                    "next_sample": next_sample,
                    "loss_sum": total,
                    "train_seconds": train_seconds + time.perf_counter() - start,
                }, format="torch", expected_bytes=save_bytes)
                print(f"saved epoch {epoch + 1} at sample {next_sample}", flush=True)
            if stopping:
                raise SystemExit(0 if checkpoint else 1)
        if epoch in (0, epochs - 1):
            print(f"epoch {epoch + 1}: train loss {total / len(perm):.4f}", flush=True)
if device.type != "cpu":
    torch.accelerator.synchronize()
seconds = train_seconds + time.perf_counter() - start

model.eval()
with torch.no_grad():
    accuracy = (model(x_test).argmax(1) == y_test).float().mean().item()

metrics = {
    "device": str(device),
    "device_name": (
        torch.cuda.get_device_name(device) if device.type == "cuda"
        else torch.xpu.get_device_name(device) if device.type == "xpu"
        else device.type
    ),
    "torch": torch.__version__,
    "os_arch": f"{platform.system().lower()}/{platform.machine().lower()}",
    "final_train_loss": round(total / len(perm), 6),
    "test_accuracy": round(accuracy, 4),
    "train_seconds": round(seconds, 2),
    "peak_accelerator_mib": (
        round(torch.accelerator.max_memory_allocated() / 2**20, 1) if device.type != "cpu" else None
    ),
}
print(json.dumps(metrics), flush=True)
with open("metrics.json", "w") as f:
    json.dump(metrics, f, indent=2)
