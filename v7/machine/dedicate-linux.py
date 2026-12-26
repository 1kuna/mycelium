"""One-shot Ubuntu setup under sudo, or read-only APT inspection as the worker."""
import fcntl
import os
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile

os.environ.update(PATH="/usr/sbin:/usr/bin:/sbin:/bin", LC_ALL="C")
action = sys.argv[1]
apt = Path("/etc/apt/apt.conf.d/99zz-myce-dedicate")
sysctl = Path("/etc/sysctl.d/99-zz-myce-dedicate.conf")
units = Path("/etc/systemd/system")
mask = "/dev/./null"  # Distinguish our links from systemctl's /dev/null.
targets = [units / name for name in sys.argv[2:]]


def read(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


def publish(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".myce-", suffix=".disabled", delete=False) as f:
        f.write(data.encode())
        os.fchmod(f.fileno(), 0o644)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)


if action != "status":
    fcntl.flock(os.open(units, os.O_DIRECTORY), fcntl.LOCK_EX)
if action == "undo":
    found = False
    for target in targets:
        if target.is_symlink() and os.readlink(target) == mask:
            target.unlink()
            found = True
        elif os.path.lexists(target):
            print("Preserved existing", target.name)
    if not os.path.lexists(apt) and not os.path.lexists(sysctl) and not found:
        sys.exit()
    print("Restoring system policy. Check whether automatic updates are disabled.", flush=True)
    read("systemctl", "daemon-reload")
    sysctl.unlink(missing_ok=True)
    Path("/proc/sys/kernel/panic").write_text("0")
    read("/usr/lib/systemd/systemd-sysctl", "--prefix=/kernel/panic")
    apt.unlink(missing_ok=True)
    sys.exit()

import apt_pkg

vendor = Path("/etc/dgx-release").exists() or Path("/etc/dgx").exists()
patterns = (
    "^linux-(?!.*-(?:cloud-tools|tools|lib-rust|source)-)(image|signed|unsigned|modules|objects|signatures|headers|generic|virtual|lowlatency|oem|nvidia|firmware|aws|azure|gcp|kvm|raspi|ibm|oracle|gke)(-|$)",
    "^(nvidia|libnvidia|xserver-xorg-video-nvidia|cuda|libcuda|libcublas|libcufft|libcurand|libcusolver|libcusparse|libnvrtc|libnvvm|libnvblas|libnvtoolsext|libaccinj64|libcuinj64|libnvjitlink|libcudnn|libcufile|libcupti|libnvjpeg|libnpp|libnccl|nsight-|gds-tools$|libxnvctrl[0-9-]|libcg(gl)?$|nouveau-firmware$)",
    "^i965-va-driver-shaders$|^intel-(gpu-runtime|opencl|level-zero|media|igc|compute|ocloc|oneapi)|^level-zero|^lib(ze[0-9-]|igc[0-9-]|igfxcmrt[0-9-]|igdfcl|igdgmm|mfx|vpl|intel-)",
    "^(amdgpu|amd-opencl|amdhip|rocm|hip|hipcc|hsa-rocr|hsakmt|libamdhip64|libhsa-runtime64|libhsa-runtime|rocminfo|rocblas|rocfft|rocsolver|rocsparse|rocrand|rccl|miopen-hip|amd-smi-lib|xserver-xorg-video-amdgpu)(-|$)",
    "^lib(amd-comgr|oam|hsakmt|hip(blas|cub|fft|rand|rtc|solver|sparse)|roc(alution|blas|fft|rand|solver|sparse|prim|thrust|m-smi))([0-9-]|$)",
)
policy = 'Unattended-Upgrade::Automatic-Reboot "false";\n'
policy += "".join(f'Unattended-Upgrade::Package-Blacklist:: "{p}";\n' for p in patterns)
# Reconstruct the base schedule without our own overrides, even on a rerun.
base = apt_pkg.Configuration()
for path in sorted(apt.parent.iterdir()) + [Path("/etc/apt/apt.conf")]:
    if path != apt and re.fullmatch(r"[\w-]+(?:\.conf)?", path.name) and path.is_file():
        apt_pkg.read_config_file(base, str(path))
keys = ("Enable", "Update-Package-Lists", "Unattended-Upgrade")
for key in keys:
    if not vendor and base.find("APT::Periodic::" + key, "1" if key == "Enable" else "0") == "0":
        policy += f'APT::Periodic::{key} "1";\n'

if action == "install":
    for line in read("loginctl", "list-sessions", "--no-legend").splitlines():
        try:
            session = read("loginctl", "show-session", line.split()[0], "-p", "Remote", "-p", "Seat", "-p", "State")
        except subprocess.CalledProcessError:
            if line.split()[0] in {s.split()[0] for s in read("loginctl", "list-sessions", "--no-legend").splitlines()}:
                raise
            continue
        if "Remote=no" in session and "State=active" in session and re.search(r"Seat=\S", session):
            sys.exit("A local seat is active")
    desktop = read("systemctl", "show", "display-manager.service", "-p", "LoadState", "--value")
    if desktop != "masked" and (desktop != "not-found" or os.path.lexists(units / "display-manager.service")):
        sys.exit("A desktop login is configured")
    if "crypt" in read("lsblk", "-nr", "-o", "TYPE"):
        sys.exit("Check encrypted boot first")
    if not vendor and not Path("/usr/bin/unattended-upgrade").exists():
        sys.exit("Install unattended-upgrades first")
    publish(apt, policy)
    publish(sysctl, "kernel.panic=10\n")
    Path("/proc/sys/kernel/panic").write_text("10")
    for target in targets:
        if not os.path.lexists(target):
            target.symlink_to(mask)
    read("systemctl", "daemon-reload")
    sys.exit()


def held_security(packages, blacklist, match, compare):
    active = set(patterns).intersection(blacklist)
    if not active:
        return []
    # A newer non-security candidate can hide an intermediate security fix.
    held = []
    for pkg in packages:
        current = pkg.current_ver
        if not current or not match(pkg.name, active):
            continue
        if any(compare(v.ver_str, current.ver_str) > 0 and
               any((f.archive or "").endswith("-security") for f, _ in v.file_list)
               for v in pkg.version_list):
            held.append(pkg.name)
    return sorted(held)


if vendor:
    print("fact vendor-managed updates")
if apt.is_symlink() or not apt.is_file() or apt.read_text() != policy:
    print("update policy missing or changed")
apt_pkg.init_config()
config = apt_pkg.config
blacklist = config.value_list("Unattended-Upgrade::Package-Blacklist")
if config.find_b("Unattended-Upgrade::Automatic-Reboot", True) or not set(patterns).issubset(blacklist):
    print("check automatic reboot and package exclusions")
print("interval=" + config.find("APT::Periodic::Unattended-Upgrade", "0"))
if not Path("/usr/bin/unattended-upgrade").exists() or any(
        config.find("APT::Periodic::" + k, "1" if k == "Enable" else "0") == "0" for k in keys):
    print("automatic updates disabled")
if Path("/usr/bin/unattended-upgrade").exists():
    uu = runpy.run_path("/usr/bin/unattended-upgrade")
    origins = uu["get_allowed_origins"]()
    apt_pkg.init_system()
    cache = apt_pkg.Cache(None)
    security = [f for f in cache.file_list if (f.archive or "").endswith("-security")]
    if not origins or (security and not any(uu["match_whitelist_string"](p, f) for p in origins for f in security)):
        print("no security origin allowed")
    if not security:
        print("held security updates unknown (no local security index)")
    else:
        print("refresh=" + config.find("APT::Periodic::Update-Package-Lists", "0"))
        held = held_security(cache.packages, blacklist, uu["is_pkgname_in_blacklist"], apt_pkg.version_compare)
        if held:
            print(f"{len(held)} security updates held for maintenance: " + ", ".join(held))
else:
    print("held security updates unknown (unattended-upgrades unavailable)")
