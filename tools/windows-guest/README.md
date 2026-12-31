# Disposable Windows tests

A Mycelium job can boot a private Windows desktop on a Linux x86-64 worker
with KVM. Put this launcher and its QMP client in your project's job inputs.
A saved entry then runs the test and returns its declared files.

```sh
myce run --summary --entry windows-smoke --out ./windows-results
```

## Worker and image

The worker needs QEMU with KVM, PNG screendump support, Secure Boot OVMF,
`swtpm`, Python 3.10 or newer, Linux pidfds, and Mycelium's private
`/dev/shm` mount through bubblewrap. The worker's account needs
access to `/dev/kvm` and the private image. A test that forwards a loopback
fixture also needs `nc`. Keep the baseline on local storage. Use a separate
sealed directory for each image version and supply the absolute paths to its
firmware and image when you configure the entry.

Prepare the guest from media you are entitled to use. Shut it down completely
at a clean signed-in desktop before sealing. The launcher expects IDE storage
with a single self-contained QCOW2 file and a flat TPM 2.0 state directory.
Verify the disk with `qemu-img check`, then make the directory, all files,
and a `sealed` marker read-only. Keep credentials out of shared images.
A seal contains:

- `os.qcow2` for the Windows disk
- `vars.fd` for the matching UEFI variables
- `tpm/tpm2-00.permall` and any other matching TPM state files
- `sealed` as the operator's marker

Microsoft offers Windows 11 Enterprise media for a time-limited evaluation.
Register and download a fresh ISO for a permitted evaluation, install from
scratch in a new image directory, and verify its activation and expiry in the
guest using `slmgr.vbs /xpr`. Follow the terms supplied with the image. Use
properly licensed media for ongoing Windows use and keep all Windows images,
including the evaluation image, out of the repository and Mycelium inputs.
[Microsoft Evaluation Center](https://www.microsoft.com/en-us/evalcenter/evaluate-windows-11-enterprise)

## Job and console

Define a Linux x86-64 CPU test entry with low priority and allow it to restart.
Request and require 22 GiB and four cores. The grant needs a 22 GiB runtime
memory limit. Reserve 12 GiB of scratch in case the overlay needs disk.
Use a reasoned host pin if only one worker has the image and KVM. This
launcher runs in a trusted unsandboxed job so it can read the local image,
access KVM, and track its worker's process lifetime. It uses a nonblocking
KVM lock across launcher instances. Provision the worker to run trusted
tests and keep its test image free of project credentials.

From the entry's command, run:

```sh
python3 windows-guest.py run --image "$WINDOWS_IMAGE" \
  --firmware "$WINDOWS_FIRMWARE" -- ./smoke.sh
```

When the private monitor is listening, the launcher starts `smoke.sh` and
sets `MYCE_WINDOWS_QMP` for it. The driver waits for the screen or app it
needs and invokes the same tool for the console:

```sh
python3 windows-guest.py key meta_l r
python3 windows-guest.py type 'notepad.exe'
python3 windows-guest.py key ret
python3 windows-guest.py click 420 250
python3 windows-guest.py screenshot desktop.png
```

One console client uses QMP at a time. Coordinates are pixels in the current
desktop. Typing supports printable ASCII with a US keyboard layout. The
QEMU and TPM sockets, UEFI variables and TPM state sit in the attempt's
private tmpfs. Linux drops that mount when the attempt processes exit.
The anonymous QCOW2 overlay uses RAM when available and attempt scratch
otherwise. A guest that used a local RTC during setup can pass the same
zone via `--rtc-zone`.

To stage files or collect guest logs, a project's entry can start a
loopback-only fixture and pass its port as `--bridge-port PORT`. Windows
sees it at `http://10.0.2.100/`. Use the Run dialog to execute a staged
bootstrap command. Windows' `curl.exe` or PowerShell can download the
staged inputs and post results to the fixture. The fixture writes the
results into the job workspace for Mycelium to return. Guest networking
is off by default and the optional forwarding route reaches only that
one loopback port. Keep fixture routes and their file mappings scoped to
the test. The driver and any fixture should publish only the files the
project needs.

For example, add an entry like this under `entries` in your adapter and
use paths appropriate for your worker and checkout:

```yaml
windows-smoke:
  class: test
  job_priority: low
  targets:
    - {os: linux, arch: amd64, platform: cpu}
  needs:
    platform: cpu
    cpu_cores: 4
    min_cpu_cores: 4
    host_memory_gb: 22
    min_host_memory_gb: 22
  advanced:
    preemptible: true
    isolation: unsandboxed
    reason: The trusted test needs the worker's KVM device and sealed local image.
    memory_limit_gb: 22
    wall_time: 10m
    requirement_reasons:
      min_cpu_cores: Four Windows vCPUs.
      min_host_memory_gb: Guest memory and the RAM overlay.
    disk:
      scratch_bytes: 12884901888
      min_scratch_bytes: 12884901888
  run:
    command: [sh, run-windows-smoke.sh]
    env:
      WINDOWS_IMAGE: /path/to/sealed-image
      WINDOWS_FIRMWARE: /path/to/OVMF_CODE.secboot.fd
  outputs:
    desktop.png: results
```

The driver exit code is the job result. When it exits or the worker dies,
the launcher stops its guest and TPM and clears its private state. If the
launcher itself is killed, Mycelium's attempt cleanup reaps its children
and removes the attempt tree. One attempt never resumes another attempt's
Windows state.
