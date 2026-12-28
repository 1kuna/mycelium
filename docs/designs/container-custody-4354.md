# Container custody for issue 4354

Status: implementation on branch `fix/container-custody-4354`. Independent review is required before merge because this changes resource accounting and cleanup boundaries.

## Current paths

On Linux, an attempt created with cgroup v2 has a cgroup under the worker jobs hierarchy. `v7/runtime/cgroup_linux.go` reads `memory.stat` and charges `anon + shmem + kernel`. The same cgroup supplies CPU time, CPU pressure, I/O counters and the member PID list. `v7/runtime/process.go` turns that into `AttemptReading.Footprint`, `CPUSeconds` and `Disk`.

`v7/runtime/gpu_linux.go` samples accelerator processes from the member PID list. CUDA memory comes from CUDA process accounting. DRM/XPU memory comes from process DRM files. In `process.go`, unified devices are added to the `ram` footprint. Discrete devices remain separate pools. The planner in `v7/room/room.go` uses the measured footprint and high water as the job charge. `v7/contract/device_memory.go` applies the same unified-memory rule to declared demand.

A process started by a container daemon is absent from the attempt cgroup. Its RAM, CPU, I/O and GPU memory therefore appear as other-machine use or are invisible to the attempt's device sample. The booking remains in the attempt's expected charge. This is the double charge in the report.

The job memory limit has the same boundary. Linux cgroup enforcement applies to descendants in the attempt cgroup. A daemon-created container in another cgroup does not inherit that limit. The current fallback sampler can enforce the attempt cap only for the group it can read, so it cannot safely enforce it on a foreign container.

## Attribution options

* A direct Docker or Podman `run` can receive `--cgroup-parent`. This is strong when the engine accepts the attempt cgroup and the daemon has permission to create below it. It covers direct `run`, `create` and detached operation. It does not cover an absolute engine path, a separately invoked engine, or Compose's daemon API requests.
* Docker labels identify a container after creation, but an ordinary client cannot make a daemon-created container inherit the caller's cgroup. Labels also need a trusted injection path. A user-supplied label cannot be treated as proof.
* Process ancestry is not proof. The client exits after sending the request and the daemon creates the container in its own service.
* A Docker socket proxy that injects a private label and cgroup parent is the only client-side approach found that covers Docker API clients such as Compose. The proxy must authenticate the job endpoint, restrict the API, inject immutable custody, and expose only the job's engine socket. `Tecnativa/docker-socket-proxy` is maintained, but it restricts API verbs and does not inject or sign per-request custody, so it cannot provide this guarantee by itself.
* Slurm's OCI integration delegates container setup to the job cgroup and its `oci.conf` hook. Nomad's Docker driver talks to the daemon and relies on daemon/container configuration. Kubernetes with Docker-in-Docker adds a second daemon boundary. None supplies a drop-in proof for a shared host Docker socket.

## Design decision

The implementation uses a per-attempt Unix socket proxy in the supervisor. The proxy accepts requests only from the attempt session, forwards them to the existing engine, and keeps the exact IDs returned by successful container-create responses. Compose therefore uses the same path as direct Docker clients. The worker samples those proven container cgroups alongside the attempt cgroup. Unverified engine or build activity is surfaced in the job reason as outside use.

This keeps foreign containers foreign, makes RAM, CPU, I/O and memory limits line up, and gives Compose the same path as direct Docker clients. It also works without changing the user's command. A PATH wrapper that merely appends `--cgroup-parent` is insufficient because Compose and absolute engine paths bypass it. A shared daemon socket with labels is insufficient because labels alone do not control cgroup accounting.

No live daemon or host configuration was changed. Containers without a restart policy receive a best-effort shutdown request after the attempt ends. Containers with an explicit restart policy are left running. The implementation does not remove an unproven container. The change needs independent review because it changes admission and cleanup safety.

## Verification

The repository code paths were read on Linux. A Linux fleet probe confirmed cgroup v2 and systemd as the cgroup driver. The development environment has no usable local Docker daemon. A disposable Linux VM with Docker, Compose and Podman was used for the engine tests.

The reported incident supplies the before numbers: a 58 GB booking, about 30 GB of accelerator memory and about 4 GB of RAM in the foreign container, and about 31 GB apparently free while four approximately 0.3 GB jobs waited. The isolated engine test passed direct Docker, Podman and Compose, and worker adoption. The placement fixture reproduced the before case with about 130 MB in a container and a 32 MB job held. With the proxy, the small job succeeded beside it in about 53 ms. The test matrix still needs detached containers, `--rm`, outside containers, two simultaneous jobs, cancellation, and an engine-free host.
