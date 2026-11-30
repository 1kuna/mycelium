"""Two-phase fixture. Write on darwin/arm64, read the same files on linux/amd64."""
from argparse import ArgumentParser
import os
from pathlib import Path
import platform

import torch

from mycelium import Checkpoint


parser = ArgumentParser(description=__doc__)
parser.add_argument("phase", choices=["write", "read"])
parser.add_argument("directory", type=Path)
args = parser.parse_args()

expected_platform = {"write": ("Darwin", "arm64"), "read": ("Linux", "x86_64")}
actual_platform = (platform.system(), platform.machine())
assert actual_platform == expected_platform[args.phase], actual_platform

os.environ["MYCE_CHECKPOINT_PROTOCOL"] = "checkpoint-local-files-v1"
os.environ["MYCE_DEVICE"] = "cpu"
checkpoint = Checkpoint(args.directory)
model = torch.nn.Linear(3, 2)
optimizer = torch.optim.AdamW(model.parameters(), lr=0.01)
if args.phase == "write":
    with torch.no_grad():
        model.weight.fill_(2.0)
        model.bias.fill_(1.0)
    model(torch.ones(3)).sum().backward()
    optimizer.step()
    checkpoint.save({
        "model": model.state_dict(),
        "optimizer": optimizer.state_dict(),
        "expected": model(torch.tensor([2.0, -1.0, 1.0])).detach(),
        "step": 1,
    }, format="torch", expected_bytes=64 << 10)
else:
    restored = checkpoint.load(format="torch")
    assert restored["step"] == 1
    model.load_state_dict(restored["model"])
    optimizer.load_state_dict(restored["optimizer"])
    torch.testing.assert_close(model(torch.tensor([2.0, -1.0, 1.0])), restored["expected"])
    assert all(state["step"].item() == 1 for state in optimizer.state.values())
    assert all(torch.count_nonzero(state["exp_avg"]) for state in optimizer.state.values())
    model(torch.ones(3)).sum().backward()
    optimizer.step()
    assert all(state["step"].item() == 2 for state in optimizer.state.values())
print(f"{args.phase}: {'/'.join(actual_platform)}")
