"""Run with Ubuntu's isolated system Python under sudo or the check timer."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import pwd
import subprocess
import sys
import tempfile
from datetime import datetime

import apt_pkg

state = Path("/var/lib/myce-dedicate")
record, report = state / "original", state / "status"
units = Path("/etc/systemd/system")
panic = Path("/proc/sys/kernel/panic")
apt = Path("/etc/apt/apt.conf.d/99zz-myce-dedicate")
targets = {units / (name + ".target") for name in (
    "sleep", "suspend", "hibernate", "hybrid-sleep", "suspend-then-hibernate")}
patterns = ("^linux-", ".*nvidia", "^cuda", "^libcuda", "^intel-(gpu|opencl|level-zero|media)",
            "^libze", "^libig", ".*mesa", "^xserver-xorg-video", "^amdgpu", "^rocm")
os.environ.update(PATH="/usr/sbin:/usr/bin:/sbin:/bin", LC_ALL="C")


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def read(*cmd):
    return subprocess.check_output(cmd, text=True).strip()


def active(*cmd):
    return subprocess.run(cmd, stdout=subprocess.DEVNULL).returncode == 0


def write(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        f.write(data.encode())
        os.fchmod(f.fileno(), 0o644)
        f.flush()
        os.fsync(f.fileno())
    os.replace(f.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def headless():
    for line in read("loginctl", "list-sessions", "--no-legend").splitlines():
        require(read("loginctl", "show-session", line.split()[0], "-p", "Remote", "--value") == "yes",
                "A local session is present")
    require(not os.path.lexists(units / "display-manager.service") and
            read("systemctl", "show", "display-manager.service", "-p", "LoadState", "--value") in ("not-found", "masked"),
            "A display manager is configured")
    require("crypt" not in read("lsblk", "-nr", "-o", "TYPE"), "Check encrypted boot first")


def services(user):
    if not any(active("systemctl", "is-enabled", u) and active("systemctl", "is-active", u)
               for u in ("ssh.service", "ssh.socket")):
        yield "check SSH at boot"
    uid = pwd.getpwnam(user).pw_uid
    if not (read("loginctl", "show-user", user, "-p", "Linger", "--value") == "yes" and
            all(active("runuser", "-u", user, "--", "env", f"XDG_RUNTIME_DIR=/run/user/{uid}",
                       "systemctl", "--user", cmd, "myce-worker.service") for cmd in ("is-enabled", "is-active"))):
        yield "check worker and user lingering"


def settings(source, masks, enable):
    policy = 'Unattended-Upgrade::Automatic-Reboot "false";\n'
    policy += "".join(f'Unattended-Upgrade::Package-Blacklist:: "{p}";\n' for p in patterns)
    for key in enable:
        policy += f'APT::Periodic::{key} "1";\n'
    return {
        state / "helper": source,
        units / "myce-care.service": f"""[Service]
Type=oneshot
ExecStart=/usr/bin/python3 -I {state}/helper check
""",
        units / "myce-care.timer": """[Timer]
OnActiveSec=0
OnUnitActiveSec=5min
""",
        units / "timers.target.wants/myce-care.timer": units / "myce-care.timer",
        Path("/etc/sysctl.d/99-zz-myce-dedicate.conf"): "kernel.panic=10\n",
        **{units / mask: Path("/dev/null") for mask in masks},
        apt: policy,
    }


def matches(path, expected):
    st = path.lstat()
    if st.st_uid != 0:
        return False
    if isinstance(expected, Path):
        return path.is_symlink() and path.readlink() == expected
    return not path.is_symlink() and path.is_file() and st.st_mode & 0o7777 == 0o644 and path.read_bytes() == expected.encode()


def updates():
    apt_pkg.init_config()
    config = apt_pkg.config
    if vendor:
        yield "vendor-managed security update policy: use the supported dashboard"
    if (not Path("/usr/bin/unattended-upgrade").exists() or not config.find_b("APT::Periodic::Enable", True) or
            any(config.find("APT::Periodic::" + k, "0") == "0" for k in keys[1:]) or
            not all(active("systemctl", "is-active", t) for t in ("apt-daily.timer", "apt-daily-upgrade.timer"))):
        yield "security updates disabled or timer inactive"
    if config.find_b("Unattended-Upgrade::Automatic-Reboot", True) or not set(patterns).issubset(
            config.value_list("Unattended-Upgrade::Package-Blacklist")):
        yield "check automatic reboot and package exclusions"
    # apt.systemd.daily updates this stamp only on unattended-upgrade success.
    stamp = Path("/var/lib/apt/periodic/upgrade-stamp")
    last = stamp.stat().st_mtime if stamp.exists() else 0
    yield "last automatic update: " + (datetime.fromtimestamp(last).astimezone().isoformat() if last else "unknown")
    timer = Path("/var/lib/systemd/timers/stamp-apt-daily-upgrade.timer")
    triggered = timer.stat().st_mtime if timer.exists() else 0
    period = config.find("APT::Periodic::Unattended-Upgrade")
    if triggered > last and not active("systemctl", "is-active", "apt-daily-upgrade.service"):
        if period == "always" or (period.isdigit() and int(period) > 0 and
                (datetime.fromtimestamp(triggered).date() - datetime.fromtimestamp(last).date()).days >= int(period)):
            yield "security updates overdue"
    pending = Path("/run/reboot-required")
    if pending.exists():
        yield "restart pending" + (" (overdue since next APT cycle)" if triggered > pending.stat().st_mtime else "")


def health(user):
    yield from services(user)
    yield from updates()
    hardware = any((w / "state").read_text().strip() == "active" and
                   "Software Watchdog" not in (w / "identity").read_text()
                   for w in Path("/sys/class/watchdog").glob("watchdog[0-9]*"))
    yield "hardware watchdog " + ("active" if hardware else "inactive")
    boots = read("last", "-x", "-F", "reboot", "shutdown").splitlines()
    if len(boots) < 2 or not boots[0].startswith("reboot"):
        yield "restart history unavailable"
    elif boots[1].startswith("reboot"):
        yield "unexpected restart: " + boots[0].split("running")[0].strip()


keys = ("Enable", "Update-Package-Lists", "Unattended-Upgrade")
vendor = Path("/etc/dgx-release").exists() or Path("/etc/dgx").exists()
action = sys.argv[1]
require(os.geteuid() == 0 and action in ("check", "install", "undo"), "Invalid invocation")
os.umask(0o022)
lock = open("/run/myce-dedicate.lock", "w")
fcntl.flock(lock, fcntl.LOCK_EX)
machine = Path("/etc/machine-id").read_text().strip()
require(machine and machine.isalnum(), "Missing machine ID")
source = Path(__file__).read_text() if action == "check" else sys.argv[2]
if action == "install":
    headless()
    user = os.environ["SUDO_USER"]
    require(not list(services(user)), "Enable SSH, the worker service and lingering first")
    require(vendor or Path("/usr/bin/unattended-upgrade").exists(), "Install unattended-upgrades first")
    state.mkdir(exist_ok=True)
if not state.exists() and action == "undo":
    sys.exit()
require(state.is_dir() and not state.is_symlink() and state.stat().st_uid == 0 and
        not state.stat().st_mode & 0o022, "Unsafe dedication directory")

if not record.exists():
    if action == "undo":
        sys.exit()
    require(action == "install", "Missing dedication record")
    masks = sorted(p.name for p in targets if not os.path.lexists(p))
    # NVIDIA documents dashboard and manual updates only. Preserve vendor policy.
    apt_pkg.init_config()
    enable = [] if vendor else [k for k in keys if apt_pkg.config.find("APT::Periodic::" + k, "1" if k == "Enable" else "0") == "0"]
    for path in settings(source, masks, enable):
        require(not os.path.lexists(path), f"Already exists: {path}")
    data = json.dumps([machine, user, int(panic.read_text()), masks, enable])
    write(record, hashlib.sha256(data.encode()).hexdigest() + "\n" + data)

require(record.is_file() and not record.is_symlink() and record.stat().st_uid == 0 and
        record.stat().st_mode & 0o7777 == 0o644, "Unsafe dedication record")
checksum, data = record.read_text().split("\n", 1)
require(hashlib.sha256(data.encode()).hexdigest() == checksum, "Damaged dedication record")
saved, user, previous, masks, enable = json.loads(data)
require(saved == machine and isinstance(user, str) and pwd.getpwnam(user).pw_uid != 0 and
        (action == "check" or user == os.environ["SUDO_USER"]) and
        type(previous) is int and -(2**31) <= previous < 2**31 and
        isinstance(masks, list) and set(masks) <= {p.name for p in targets} and
        isinstance(enable, list) and set(enable) <= set(keys), "Invalid dedication record")
files = settings(source, masks, enable)
timer = units / "myce-care.timer"
undoing = state / "undoing"
if action == "undo":
    write(undoing, "undo interrupted: check automatic updates and rerun myce dedicate --undo")
    if enable:
        print("Restoring previous APT policy. Check whether automatic updates are disabled.", flush=True)
    if timer.exists() and matches(timer, files[timer]):
        subprocess.run(["systemctl", "stop", timer.name], check=True)
elif undoing.exists():
    raise SystemExit("Finish myce dedicate --undo first")
else:
    headless()
    if action == "install":
        write(report, "setup incomplete: rerun myce dedicate")

notes = []
reload_units = False
for path, expected in files.items():
    if os.path.lexists(path):
        if not matches(path, expected):
            notes.append(f"changed externally, left untouched: {path.name}")
            continue
        if action != "undo":
            continue
        path.unlink()
    elif action == "undo":
        continue
    elif isinstance(expected, Path):
        path.symlink_to(expected)
    else:
        write(path, expected)
    reload_units |= units in path.parents

if reload_units or action != "check":
    subprocess.run(["systemctl", "daemon-reload"], check=True)
if action == "undo":
    if int(panic.read_text()) == 10:
        panic.write_text(str(previous))
    elif int(panic.read_text()) != previous:
        notes.append("kernel.panic changed externally, left untouched")
    print(*notes, sep="\n", flush=True)
    report.unlink(missing_ok=True)
    undoing.unlink()
    record.unlink()
else:
    if int(panic.read_text()) != 10:
        panic.write_text("10")
    if action == "install" and not notes:
        subprocess.run(["systemctl", "start", timer.name], check=True)
    if not active("systemctl", "is-active", timer.name):
        notes.append("machine checks inactive")
    notes.extend(health(user))
    write(report, "; ".join(notes))
    print(*notes, sep="\n")
