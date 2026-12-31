#!/usr/bin/env python3
"""Run one disposable Windows guest and its test driver inside a Mycelium job."""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import platform
import select
import shutil
import signal
import subprocess
from tempfile import TemporaryDirectory, TemporaryFile
import time

from qmp import QMP

GIB = 1024**3
MEMORY = 22 * GIB
OVERLAY_BUDGET = 12 * GIB
CORES = 4


def sealed_files(image: Path) -> tuple[Path, Path, Path]:
    """Check the operator's read-only seal and the inputs it covers."""
    marker, disk, variables, tpm = (
        image / name for name in ("sealed", "os.qcow2", "vars.fd", "tpm")
    )
    if not tpm.is_dir() or not (tpm / "tpm2-00.permall").is_file():
        raise ValueError("sealed image is missing TPM 2.0 state")
    for path in (image, marker, disk, variables, tpm, *tpm.iterdir()):
        if path.is_symlink() or path.stat().st_mode & 0o222:
            raise ValueError(f"sealed image contains a writable file or symlink: {path.name}")
        if path not in (image, tpm) and not path.is_file():
            raise ValueError(f"sealed image contains a non-regular file: {path.name}")
    info = json.loads(subprocess.check_output(
        ["qemu-img", "info", "-f", "qcow2", "--output=json", str(disk)],
        text=True, timeout=15,
    ))
    if info.get("backing-filename") or info["format-specific"]["data"].get("data-file"):
        raise ValueError("sealed image must be a self-contained QCOW2 disk")
    return disk, variables, tpm


def stop(process: subprocess.Popen) -> None:
    """Reap only a child of this launcher."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def wait_for_socket(path: Path, process: subprocess.Popen, worker: select.poll) -> None:
    deadline = time.monotonic() + 15
    while process.poll() is None and time.monotonic() < deadline:
        check_worker(worker)
        if path.is_socket():
            return
        time.sleep(0.05)
    raise RuntimeError(f"{path.name} socket did not appear (child exit {process.poll()})")


def worker_fd() -> tuple[int, Path]:
    """Pin the worker identity and locate the supervisor outside the job."""
    pid = os.getppid()
    while pid > 1:
        proc = Path("/proc") / str(pid)
        command = (proc / "cmdline").read_bytes().split(b"\0")
        parent = parent_pid(proc)
        if command[1:3] in (
            [b"__myce_runtime", b"supervise"], [b"__myce_runtime", b"supervise-dev"],
        ):
            if parent <= 1:
                break
            fd = os.pidfd_open(parent)
            try:
                if parent_pid(proc) == parent:
                    return fd, proc
            except OSError:
                pass
            os.close(fd)
            break
        pid = parent
    raise RuntimeError("could not find the live Mycelium attempt owner")


def parent_pid(proc: Path) -> int:
    return next(
        int(line.split()[1])
        for line in (proc / "status").read_text().splitlines()
        if line.startswith("PPid:")
    )


def check_worker(worker: select.poll, timeout_ms: int = 0) -> None:
    if worker.poll(timeout_ms):
        raise RuntimeError("Mycelium worker exited; discarding the Windows guest")


def private_shm(supervisor: Path) -> Path:
    """Require the attempt's tmpfs so state disappears even after a hard kill."""
    shm = Path("/dev/shm")
    device = shm.stat().st_dev
    ours = f"{os.major(device)}:{os.minor(device)}"
    mounts = (supervisor / "mountinfo").read_text().splitlines()
    for line in mounts:
        fields = line.split()
        if fields[2] == ours:
            raise RuntimeError("Windows requires Mycelium's private /dev/shm (bubblewrap)")
    return shm


def group_io() -> int | None:
    """Read cumulative I/O for this attempt when cgroup counters are visible."""
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            group = Path("/sys/fs/cgroup") / line[3:].lstrip("/")
            if group.name == "limit" and group.parent.name.startswith("attempt-"):
                group = group.parent  # the I/O controller is at the attempt boundary
            if not group.name.startswith("attempt-"):
                return None
            try:
                written = sum(
                    int(field.split("=", 1)[1])
                    for field in (group / "io.stat").read_text().split()
                    if field.startswith("wbytes=")
                )
            except OSError:
                break
            return written
    return None


def log(event: str, **data: object) -> None:
    print(json.dumps({
        "event": event, "utc": datetime.now(timezone.utc).isoformat(), **data,
    }), flush=True)


def run(args: argparse.Namespace) -> int:
    """Boot a guest, give its private QMP socket to the driver, and discard it."""
    started = time.monotonic()
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        raise ValueError("Windows x64 requires an x86-64 Linux KVM worker")
    if not os.environ.get("MYCE_ATTEMPT"):
        raise ValueError("run this launcher inside a Mycelium attempt")
    scratch = Path(os.environ["MYCE_SCRATCH_DIR"])
    memory = int(os.environ.get("MYCE_MEMORY_LIMIT_BYTES", "0"))
    cores = int(os.environ.get("MYCE_CPUS", "0"))
    if memory < MEMORY or cores < CORES:
        raise ValueError("Windows requires a Mycelium grant of 22 GiB and four CPU cores")

    disk, variables, tpm_state = sealed_files(args.image.absolute())
    # The device inode is common across runs, even with different image versions.
    # QEMU inherits the lock so a killed launcher cannot admit a second guest early.
    with ExitStack() as cleanup:
        worker = select.poll()
        owner, supervisor = worker_fd()
        cleanup.callback(os.close, owner)
        worker.register(owner, select.POLLIN)
        shm = private_shm(supervisor)
        slot = cleanup.enter_context(open("/dev/kvm", "rb"))
        try:
            fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("this worker's shared Windows slot is occupied") from exc

        available = next(
            int(line.split()[1]) * 1024
            for line in Path("/proc/meminfo").read_text().splitlines()
            if line.startswith("MemAvailable:")
        )
        use_ram = (
            not args.disk_overlay
            and shutil.disk_usage(shm).free >= OVERLAY_BUDGET
            and available >= MEMORY
        )
        location = shm if use_ram else scratch
        if shutil.disk_usage(location).free < OVERLAY_BUDGET:
            raise ValueError("12 GiB of free overlay space is required")
        # The overlay has no directory entry. Even SIGKILL cannot leave it behind.
        overlay = cleanup.enter_context(TemporaryFile(dir=location))
        fd = overlay.fileno()
        work = Path(cleanup.enter_context(TemporaryDirectory(prefix="windows-", dir=shm)))
        socket_path = work / "qmp"
        writes_before = group_io()

        def report() -> None:
            writes_after = group_io()
            log(
                "windows-stopped", overlay_bytes=os.fstat(fd).st_blocks * 512,
                device_write_bytes=None if writes_before is None or writes_after is None
                else writes_after - writes_before,
            )

        cleanup.callback(report)
        subprocess.run(
            ["qemu-img", "create", "-f", "qcow2", "-F", "qcow2", "-b", str(disk),
             f"/proc/self/fd/{fd}"],
            pass_fds=(fd,), check=True, timeout=15,
        )
        # QEMU probes an image read-only before opening its writable layer.
        overlay_reader = os.open(f"/proc/self/fd/{fd}", os.O_RDONLY)
        cleanup.callback(os.close, overlay_reader)
        shutil.copyfile(variables, work / "vars.fd")
        shutil.copytree(tpm_state, work / "tpm", copy_function=shutil.copyfile)
        (work / "tpm").chmod(0o700)

        # Use paths relative to the state directory for the UNIX socket length limit.
        tpm = subprocess.Popen([
            args.swtpm, "socket", "--tpm2", "--tpmstate", "dir=tpm",
            "--ctrl", "type=unixio,path=tpm.sock", "--terminate",
        ], cwd=work)
        cleanup.callback(stop, tpm)
        wait_for_socket(work / "tpm.sock", tpm, worker)
        nic = "none"
        if args.bridge_port:
            nc = shutil.which("nc")
            if not nc:
                raise ValueError("--bridge-port requires nc")
            nic = (f"user,model=e1000e,restrict=on,ipv6=off,"
                   f"guestfwd=tcp:10.0.2.100:80-cmd:{nc} 127.0.0.1 {args.bridge_port}")
        firmware = str(args.firmware.absolute()).replace(",", ",,")
        boot_env = dict(os.environ)
        if args.rtc_zone:
            boot_env["TZ"] = args.rtc_zone
        vm = subprocess.Popen([
            "qemu-system-x86_64", "-no-user-config", "-machine", "q35,accel=kvm,smm=on",
            "-cpu", "host", "-smp", str(CORES), "-m", "8192",
            "-rtc", "base=localtime,clock=host" if args.rtc_zone else "base=utc,clock=host",
            "-global", "driver=cfi.pflash01,property=secure,value=on",
            "-drive", f"if=pflash,format=raw,readonly=on,file={firmware}",
            "-drive", "if=pflash,format=raw,file=vars.fd",
            "-add-fd", f"fd={fd},set=1", "-add-fd", f"fd={overlay_reader},set=1",
            "-drive", "file=/dev/fdset/1,format=qcow2,if=none,id=osdisk",
            "-device", "ide-hd,drive=osdisk,bus=ide.0",
            "-chardev", "socket,id=chrtpm,path=tpm.sock", "-tpmdev",
            "emulator,id=tpm0,chardev=chrtpm", "-device", "tpm-tis,tpmdev=tpm0",
            "-nic", nic, "-device", "qemu-xhci", "-device", "usb-tablet",
            "-vnc", "unix:display", "-qmp", "unix:qmp,server=on,wait=off",
            "-monitor", "none", "-serial", "none",
        ], cwd=work, env=boot_env, pass_fds=(fd, overlay_reader, slot.fileno()))
        cleanup.callback(stop, vm)
        wait_for_socket(socket_path, vm, worker)
        log("windows-started", seconds=round(time.monotonic() - started, 3),
            overlay="ram" if use_ram else "scratch", qemu_pid=vm.pid, tpm_pid=tpm.pid,
            state=str(work))
        env = dict(os.environ, MYCE_WINDOWS_QMP=str(socket_path),
                   MYCE_WINDOWS_START=str(started))
        driver = subprocess.Popen(args.driver, env=env)
        cleanup.callback(stop, driver)
        while driver.poll() is None:
            if vm.poll() is not None:
                raise RuntimeError(f"Windows exited during the test ({vm.returncode})")
            if os.fstat(fd).st_blocks * 512 >= OVERLAY_BUDGET:
                raise RuntimeError("Windows overlay reached its 12 GiB budget")
            check_worker(worker, 200)
        return driver.returncode if driver.returncode >= 0 else 128 - driver.returncode


def main() -> int:
    """Parse the run and private console commands."""
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="command", required=True)
    boot = sub.add_parser("run")
    boot.add_argument("--image", type=Path, required=True)
    boot.add_argument("--firmware", type=Path, required=True)
    boot.add_argument("--swtpm", default="swtpm")
    boot.add_argument("--rtc-zone", help="zone used by an image set up with a local RTC")
    boot.add_argument("--bridge-port", type=int, metavar="PORT",
                      help="forward guest 10.0.2.100:80 to this loopback port")
    boot.add_argument("--disk-overlay", action="store_true")
    boot.add_argument("driver", nargs=argparse.REMAINDER)

    sub.add_parser("key").add_argument("codes", nargs="+")
    sub.add_parser("type").add_argument("text")
    sub.add_parser("screenshot").add_argument("file", type=Path)
    mouse = sub.add_parser("click")
    mouse.add_argument("x", type=int)
    mouse.add_argument("y", type=int)
    args = cli.parse_args()
    os.umask(0o077)
    try:
        if args.command == "run":
            if args.driver[:1] == ["--"]:
                args.driver.pop(0)
            if not args.driver:
                cli.error("run requires a test driver after --")
            if args.bridge_port is not None and not 1 <= args.bridge_port <= 65535:
                cli.error("--bridge-port must be between 1 and 65535")
            for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
                signal.signal(signum, terminate)
            return run(args)
        with QMP(os.environ["MYCE_WINDOWS_QMP"]) as qmp:
            if args.command == "key":
                qmp.keys(*args.codes)
            elif args.command == "type":
                qmp.type_text(args.text)
            elif args.command == "screenshot":
                qmp.screenshot(args.file)
            else:
                qmp.click(args.x, args.y)
    except (KeyError, OSError, RuntimeError, subprocess.SubprocessError, ValueError) as exc:
        cli.exit(1, f"windows-guest: {exc}\n")
    return 0


def terminate(signum: int, _frame: object) -> None:
    # Once cleanup begins, let it finish even if the supervisor sends another TERM.
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    raise SystemExit(main())
