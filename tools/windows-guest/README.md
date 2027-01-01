# Disposable Windows tests

A Mycelium job can boot a private Windows desktop on a Linux x86-64 worker
with KVM. A saved entry runs the installed launcher and returns its declared
files.

## Worker and image

The worker needs QEMU with KVM, PNG screendump support, Secure Boot OVMF,
`swtpm`, Python 3.10 or newer, Linux pidfds, and Mycelium's private
`/dev/shm` mount through bubblewrap. The worker's account needs
access to `/dev/kvm` and the private image. A fixture needs `nc` with Unix
socket support. Keep each image version in its own sealed directory on local
storage.

On the KVM worker, install the launcher and its console module together
from the Mycelium checkout:

```sh
sudo install -d /usr/local/lib/myce-windows
sudo install -m 0644 tools/windows-guest/windows-guest.py tools/windows-guest/qmp.py \
    /usr/local/lib/myce-windows/
```

Save this wrapper as `myce-windows`. Fill in the absolute paths to the
sealed image and firmware. If the worker uses a separate `swtpm` install,
add `--swtpm /path/to/swtpm`. For an image set up with a local RTC, add
`--rtc-zone` with its time zone.

```sh
#!/bin/sh
set -eu
launcher=/usr/local/lib/myce-windows/windows-guest.py
if [ "$1" = run ]; then
    shift
    exec python3 "$launcher" run --image /path/to/sealed-image \
        --firmware /path/to/OVMF_CODE.secboot.fd "$@"
fi
exec python3 "$launcher" "$@"
```

Install the wrapper in a directory on the worker service's PATH. If that
includes `/usr/local/bin`, run:

```sh
sudo install -m 0755 myce-windows /usr/local/bin/myce-windows
```

The entry below declares `myce-windows` as a required tool so Mycelium
can place the test on a worker with that command.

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
memory limit. This launcher runs in a trusted unsandboxed job so it can read
the local image, access KVM, and track its worker's process lifetime.
Mycelium can admit multiple guests when the worker has room for their grants.
Keep the test image free of project credentials.

From the entry's command, run:

```sh
myce-windows run -- ./smoke.sh
```

When the private monitor is listening, the launcher starts `smoke.sh` and
sets `MYCE_WINDOWS_QMP` for it. Once the driver sees that Windows is ready,
it creates the file named by `MYCE_WINDOWS_READY`. The launcher stops the
guest if the driver has not done this within 150 seconds of starting the VM.

```sh
myce-windows key meta_l r
printf '%s' 'notepad.exe' | myce-windows type
myce-windows key ret
myce-windows click 420 250
myce-windows screenshot desktop.png
```

One console client uses QMP at a time. Coordinates are pixels in the current
desktop. `type` reads printable ASCII from stdin using a US keyboard layout.
The QEMU and TPM sockets, UEFI variables and TPM state sit in the attempt's
private tmpfs. Linux drops that mount when the attempt processes exit.
The launcher checks the anonymous QCOW2 overlay every 200 ms while the
driver runs and once more before accepting success. At 12 GiB of allocated
blocks it stops the test. The overlay can grow between samples. Mycelium's
22 GiB job memory limit bounds overall memory use.

For staging files or collecting guest logs, pass `--fixture` to `run` and
have the driver bind its HTTP fixture to the Unix socket named by
`MYCE_WINDOWS_FIXTURE`. QEMU forwards requests for
`http://10.0.2.100/` to that socket in the attempt's private tmpfs.
The fixture writes results into the job workspace so Mycelium can return
them. The guest has no other network route.

Add this entry under `entries` in the project's `.mycelium/adapter.yaml`.
Use your own driver path and declared outputs.

```yaml
windows-smoke:
  class: test
  job_priority: low
  targets:
    - {os: linux, arch: amd64, platform: cpu}
  needs:
    platform: cpu
    tools: [myce-windows]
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
  run:
    command: [myce-windows, run, --, ./smoke.sh]
  outputs:
    desktop.png: results
```

From the project's checkout, run the entry to collect the declared output.

```sh
myce run --summary --entry windows-smoke --out ./windows-results
```

The launcher accepts a zero driver exit only after checking the ready
marker, VM and overlay. A nonzero driver exit is returned as the job result.
When the driver exits or the worker dies, the launcher stops the guest
and TPM and clears their private state. If the
launcher itself is killed, Mycelium's attempt cleanup reaps its children
and removes the attempt tree. One attempt never resumes another attempt's
Windows state.

The launcher fault tests use process doubles and need no guest image.

```sh
myce run -- python3 -B -m unittest discover -v -s tools/windows-guest
```
