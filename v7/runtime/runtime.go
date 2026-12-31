//go:build darwin || linux

// Package runtime launches and controls the exact process tree of one
// attempt: its command and sidecars, its directories, filtered environment,
// device binding, CPU weight, memory cap, confinement and custody.
//
// One mechanism serves every platform. The worker starts a small supervisor
// (this binary, re-executed through RunChild) as the leader of a new session,
// inside the attempt's cgroup when the host has one. The supervisor stays
// outside the confinement, owns the attempt's log file and exit record, and
// survives a worker restart so the next worker can adopt the tree. It starts
// a launcher through the platform's confiner (Seatbelt on macOS; bubblewrap,
// or Landlock and seccomp where namespaces are refused, on Linux). The
// launcher starts the sidecars in order, waits for their readiness, starts
// the main command, relays the save request to it, and stops the sidecars
// after it exits. Freeze, kill and readings act on the whole tree: the
// cgroup, or the session plus every descendant ever seen in it.
//
// The token file is unreadable from every attempt: hidden by the sandbox for
// sandboxed work, and behind the same kernel boundary for plain commands.
package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

const overlaySetupTimeout = 10 * time.Second

// Config is the runner's installed configuration.
type Config struct {
	Executable string // installed launcher path when checking setup before the service starts
	WorkerDir  string // installed worker control directory, outside its state tree
	StateRoot  string // the worker's state root (custody records are the worker's own)
	Installed  bool   // allow administrator-provisioned host facilities
	// Disposable supervisors must end their attempts if the dev harness dies.
	Disposable bool
	// Slice is the Linux worker's delegated cgroup: a cgroup v2 path, or a
	// systemd user unit (name.service) whose cgroup it is. "" on macOS.
	Slice string
	// Hide is what attempts never read: credentials and the roots that hold
	// them. A hidden root keeps open what attempts use inside it: the state
	// root, their own folders and grants, and this executable.
	Hide []string
	// Enclosing is the folder of the job this worker itself runs in, if any.
	// It stays open inside a hidden root: it is that job's own.
	Enclosing string
	// Credentials are explicit secret files and directories, including
	// legacy paths. Directory exceptions never override their protection.
	Credentials []string
	// PublicImages is read-only in every launched tree, including installers
	// and extension checks. Builds stage outside this directory.
	PublicImages string
	// PrivateWheelCache stays hidden from payloads. An overlay lends only
	// the selected image to its attempt's mount namespace.
	PrivateWheelCache string
	BuildDataRoot     string // worker data that an isolated build may never read
	// EnvironmentCache holds published environments and their shared interpreters.
	EnvironmentCache string
	// EnvironmentEntryParents contain the published environment trees. The
	// cache grants reads on each entry independently of a job launch.
	EnvironmentEntryParents []string
}

// Runner is the platform runner. It implements contract.Runner.
type Runner struct {
	cfg      Config
	exe      string
	once     sync.Once
	again    sync.Mutex
	host     host
	setup    error
	cacheACL sync.Mutex // one Darwin cache ACL writer at a time
	gpu      gpuServers
}

// New returns the runner. Host setup (cgroup delegation, sandbox detection)
// happens on first use; its failure is returned by every Start.
func New(cfg Config) contract.Runner { return &Runner{cfg: cfg} }

// CheckLaunch checks the host facilities needed for a basic command before the
// worker advertises that it can accept jobs. Each job still has its own checks.
func (r *Runner) CheckLaunch(ctx context.Context) error {
	if err := r.initContext(ctx); err != nil {
		return err
	}
	return r.host.admit(&plan{Policy: policy{Sandbox: true, Network: true}})
}

func (r *Runner) init() error {
	return r.initContext(context.Background())
}

func (r *Runner) initContext(ctx context.Context) error {
	r.again.Lock()
	defer r.again.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	initial := false
	r.once.Do(func() {
		initial = true
		r.prepare(ctx)
	})
	if !initial && r.setup != nil {
		r.prepare(ctx) // the service manager may only have been slow to answer
	}
	return r.setup
}

func (r *Runner) prepare(ctx context.Context) {
	exe, err := r.cfg.Executable, error(nil)
	if exe == "" {
		exe, err = os.Executable()
	}
	if err == nil {
		exe, err = filepath.EvalSymlinks(exe)
	}
	if err != nil {
		r.setup = fmt.Errorf("runtime: own executable: %w", err)
		return
	}
	r.exe = exe
	r.host, r.setup = newHost(ctx, r.cfg)
	if r.setup == nil && r.cfg.PublicImages != "" {
		if r.host.protectsPublicImages() {
			// A mount-based policy needs this root before the first job,
			// even if images are published while that job is running.
			r.setup = os.MkdirAll(r.cfg.PublicImages, 0700)
		} else if _, err := os.Lstat(r.cfg.PublicImages); errors.Is(err, os.ErrNotExist) {
			r.cfg.PublicImages = ""
		} else if err != nil {
			r.setup = err
		}
	}
}

func (r *Runner) ProtectsPublicImages() bool {
	return r.init() == nil && r.cfg.PublicImages != "" && r.host.protectsPublicImages()
}

func (r *Runner) ProtectsWheelImages() bool {
	return r.cfg.PrivateWheelCache != "" && r.ProtectsPublicImages()
}

func (r *Runner) IsolatesBuilds() bool {
	return r.init() == nil && r.host.protectsPublicImages()
}

// Sandboxes names the confiners this host's runner uses, for the inventory.
func Sandboxes() []string { return detectSandboxes() }

func busyResource(err error) bool {
	return errors.Is(err, syscall.EBUSY) || errors.Is(err, syscall.ETXTBSY) ||
		errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE)
}

func descriptorCapacityError(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE)
}

func executableSharingError(err error) bool {
	return errors.Is(err, syscall.ETXTBSY)
}

func (r *Runner) start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if err := r.initContext(ctx); err != nil {
		return nil, launchError(err, launchUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dirs := []string{s.Dirs.Root, s.Dirs.Work, s.Dirs.Tmp, s.Dirs.Scratch}
	if s.Dirs.Checkpoint != "" { // environment builds have none
		dirs = append(dirs, s.Dirs.Checkpoint)
	}
	for _, dir := range dirs {
		if !filepath.IsAbs(dir) {
			return nil, fmt.Errorf("runtime: attempt directory %q is not absolute", dir)
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("runtime: attempt directory: %w", err)
		}
	}
	var gpu *gpuServer
	if s.GPUServer {
		var err error
		if gpu, err = r.takeGPUServer(ctx); err != nil {
			return nil, err
		}
		defer func() {
			if gpu != nil {
				r.giveBackGPUServer(gpu)
			}
		}()
	}
	p, err := buildPlan(s, r.cfg, r.exe, r.host.renumbers, gpu)
	if err != nil {
		return nil, err
	}
	if err := r.host.admit(p); err != nil {
		return nil, launchError(err, launchUnavailable)
	}
	// Temporary and scratch files are disposable by contract. Prepare their
	// volatile views before custody is recorded, so a mount refusal can fall
	// back to the existing directories without turning into a job failure.
	temporary := contract.EnvironmentView{Method: "filesystem"}
	if s.IsolatedBuild {
		// Its temporary files must stay within the installer volume's
		// reservation. An upper beside its control records would escape it.
		temporary.Reason = "temporary files stay on the reserved build volume"
	} else if views, err := r.prepareVolatileOverlays(ctx, s.Dirs, s.PreserveScratch); err == nil {
		p.VolatileOverlays = views
		if len(views) > 0 {
			temporary.Method = "overlayfs_volatile"
			if s.PreserveScratch {
				temporary.Reason = "scratch stays on ordinary storage for worker messages and reports"
			}
		}
	} else {
		temporary.Reason = "volatile temporary storage is unavailable on this worker"
	}
	npmReason := r.prepareNPMOverlay(ctx, p, s.NPMModules, s.Isolation)
	cleanupVolatile := len(p.VolatileOverlays) > 0
	defer func() {
		// Leases for shared environments remain with their owner across stages.
		for _, view := range p.VolatileOverlays {
			view.Close()
		}
		if cleanupVolatile {
			cleanupVolatileOverlays(p)
		}
	}()
	views := (&plan{Overlay: s.EnvOverlay, SidecarOverlays: s.SidecarOverlays}).overlays()
	var mounts, leases []*os.File
	for _, view := range views {
		if s.OverlayStage >= contract.OverlayStageCount || view.Mounts[s.OverlayStage] == nil || view.Lease == nil {
			return nil, fmt.Errorf("%w: prepared overlay attachment missing", contract.ErrPublicViewUnavailable)
		}
		mounts = append(mounts, view.Mounts[s.OverlayStage])
		leases = append(leases, view.Lease)
	}
	for _, view := range p.VolatileOverlays {
		if view.Mounts[contract.OverlayMain] == nil || view.Lease == nil {
			return nil, fmt.Errorf("runtime: volatile overlay attachment missing")
		}
		mounts = append(mounts, view.Mounts[contract.OverlayMain])
		leases = append(leases, view.Lease)
	}
	p.PreparedOverlays = len(mounts) > 0
	if p.needsAttachment() {
		// Keep the attempt tree and all its views pinned even if this
		// worker re-execs before the supervisor can record normal custody.
		lease, err := os.Open(s.Dirs.Root)
		if err != nil {
			return nil, err
		}
		defer lease.Close()
		if err := unix.Flock(int(lease.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
			return nil, fmt.Errorf("lease environment attachment: %w", err)
		}
		leases = append(leases, lease)
	}

	g, attr, err := r.host.newGroup(p)
	if err != nil {
		if s.RAMProbe {
			return nil, &contract.CauseError{Cause: contract.Cause{
				Operation: "launch", Class: "host", Code: contract.CauseRAMProbeUnavailable,
			}, Err: err}
		}
		return nil, err
	}
	if s.RAMProbe && !g.contained() {
		g.close()
		return nil, &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "host", Code: contract.CauseRAMProbeUnavailable,
		}}
	}
	p.KernelGroup = g.contained()
	engineEnv(p)
	if p.spoolsLogs() {
		if info, err := os.Stat(logPath(s.Dirs.Root)); err == nil {
			p.LogStart = info.Size() // nothing appends to it until this supervisor runs
		}
	}
	data, err := json.Marshal(p)
	if err == nil {
		err = localfs.WriteDurable(planPath(s.Dirs.Root), data)
	}
	if err == nil && p.Policy.JobUser != "" {
		err = grantLaunchPlan(p)
	}
	if err != nil {
		g.close()
		return nil, err
	}
	os.Remove(exitPath(s.Dirs.Root))
	os.Remove(startedPath(s.Dirs.Root)) // an earlier tree in this root (an environment build step) left its own
	if p.Eval != nil {
		if err := os.Remove(evalPath(p.Dirs.Root)); err != nil && !os.IsNotExist(err) {
			g.close()
			return nil, err
		}
	}
	if p.Policy.JobUser != "" {
		os.Remove(jobMonitorPath(s.Dirs.Root))
	}
	role := "supervise"
	if r.cfg.Disposable {
		role = "supervise-dev"
	}
	cmd := exec.Command(r.exe, childArg, role, planPath(s.Dirs.Root))
	if p.Background && !p.KernelGroup {
		procenv.Background(cmd)
	}
	// No environment at all, the job's or the worker's: the supervisor and
	// the confiner it starts run before any isolation, so a loader or
	// runtime setting there (LD_PRELOAD, DYLD_INSERT_LIBRARIES, GODEBUG)
	// would act outside the sandbox. The launcher gives each member its own
	// environment from the plan, inside the confinement.
	cmd.Env = []string{}
	cmd.Dir = "/"
	cmd.SysProcAttr = attr
	clampJobSupervisor(cmd, "/usr/sbin/taskpolicy")
	out, hold, exitR, diagnostics, err := startSupervisorCommand(cmd, mounts, leases, os.Pipe)
	if err != nil {
		g.close()
		return nil, err
	}
	for _, mount := range mounts {
		_ = mount.Close()
	}
	logs := s.Logs
	if s.DiscardOutput {
		logs = nil
	}
	relayed := make(chan struct{})
	go func() {
		defer close(relayed)
		defer out.Close()
		relay(out, logs)
	}()
	go relaySupervisorDiagnostics(diagnostics)
	abort := func(err error) (contract.Process, error) {
		var attachmentErr error
		if p.needsAttachment() {
			// Keep the supervisor available to prove session membership
			// while draining the launcher. It has no authority to start
			// the command until the worker writes the final go-ahead.
			attachmentErr = g.kill()
		}
		hold.Close()
		cmd.Process.Kill()
		out.Close()
		<-relayed
		cmd.Wait()
		exitR.Close()
		if p.needsAttachment() {
			if attachmentErr != nil {
				if errors.Is(err, contract.ErrImageCopyUnavailable) {
					// A failed copy attachment is a host wait and never
					// triggers another launch on this attempt.
					err = errors.Join(err, fmt.Errorf("confirm environment attachment teardown: %w", attachmentErr))
				} else {
					// Keep overlay errors out of the fallback while
					// attachments may still be in use.
					err = fmt.Errorf("settle failed environment attachment (%v): %w", err, attachmentErr)
				}
			}
		} else if p.Policy.JobUser != "" || s.GPUServer {
			err = errors.Join(err, g.kill())
		}
		g.close()
		return nil, err
	}
	birth, err := birthOf(cmd.Process.Pid)
	g.started(cmd.Process.Pid, birth)
	if err != nil {
		return abort(fmt.Errorf("runtime: supervisor identity: %w", err))
	}
	proc := newProcess(r.host, p, g, cmd.Process.Pid, birth)
	proc.exits = exitR
	if s.Observe != nil {
		s.Observe(proc)
	}
	if p.needsAttachment() {
		if _, err := io.WriteString(hold, attachAhead); err != nil {
			return abort(fmt.Errorf("runtime: begin environment attachment: %w", err))
		}
		stream, err := waitForEnvironmentAttachment(ctx, exitR, &temporary)
		if err != nil {
			return abort(err)
		}
		proc.exits = stream
	}
	if temporary.Reason == temporaryAttachFailure && slices.ContainsFunc(p.VolatileOverlays, func(view contract.EnvironmentOverlay) bool { return view.MemoryUpper }) {
		npmReason = "node_modules stays read-only: the worker could not attach its writable package view"
	}
	temporary.NPMReason = npmReason
	if s.EnvironmentStatus != nil {
		s.EnvironmentStatus(temporary)
	}
	if err := s.ReleaseSupervisor(proc.Custody(), func() error {
		// A launch refused before this leaves the server for the next job.
		if err := gpu.join(g); err != nil {
			return err
		}
		gpu = nil
		_, err := io.WriteString(hold, goLine(s.StartDeadline()))
		return err
	}); err != nil {
		return abort(fmt.Errorf("runtime: authorize supervisor: %w", err))
	}
	// A disposable attempt keeps the write end until exit.
	// A crash closes it in the kernel, even if no cleanup code runs.
	if !r.cfg.Disposable {
		hold.Close()
	}
	// The relay owns its pipe independently of cmd.Wait. Publish tree exit
	// as soon as cleanup completes, but keep Done behind the last log byte.
	proc.drained = relayed
	go proc.watch(func() error {
		if r.cfg.Disposable {
			defer hold.Close()
		}
		return cmd.Wait()
	})
	cleanupVolatile = false
	return proc, nil
}

func relaySupervisorDiagnostics(diagnostics io.ReadCloser) {
	defer diagnostics.Close()
	// Go treats EPIPE on fd 2 as a fatal SIGPIPE. Use a close-on-exec
	// duplicate so a disconnected log reader cannot end the worker.
	fd, err := unix.FcntlInt(os.Stderr.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		relay(diagnostics, nil)
		return
	}
	sink := os.NewFile(uintptr(fd), "supervisor diagnostics")
	defer sink.Close()
	relay(diagnostics, sink)
}

var logSupervisorPolicyFailure sync.Once

func clampJobSupervisor(cmd *exec.Cmd, taskpolicy string) {
	if runtime.GOOS != "darwin" || os.Getenv("XPC_SERVICE_NAME") != "local.mycelium.worker" {
		return
	}
	if info, err := os.Stat(taskpolicy); err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		logSupervisorPolicyFailure.Do(func() {
			log.Printf("runtime: %s unavailable, starting job supervisors without the macOS utility clamp", taskpolicy)
		})
		return
	}
	// taskpolicy execs in place. The worker and its other children keep
	// their launchd priority, while the whole job tree inherits Utility.
	cmd.Args = append([]string{taskpolicy, "-c", "utility"}, cmd.Args...)
	cmd.Path = taskpolicy
}

// The supervisor receives the authorization on stdin and sends the exit on
// a separate pipe. Own all ends until Start so a partial allocation can be
// unwound immediately, without waiting for the file finalizers to free capacity.
func startSupervisorCommand(cmd *exec.Cmd, mounts, leases []*os.File, openPipe func() (*os.File, *os.File, error)) (out, hold, exit, diagnostics *os.File, err error) {
	var pipes [4][2]*os.File
	for i := range pipes {
		r, w, err := openPipe()
		if err != nil {
			for _, earlier := range pipes[:i] {
				earlier[0].Close()
				earlier[1].Close()
			}
			return nil, nil, nil, nil, supervisorDescriptorError(err)
		}
		pipes[i] = [2]*os.File{r, w}
	}
	out, stdout := pipes[0][0], pipes[0][1]
	stdin, hold := pipes[1][0], pipes[1][1]
	exit, exitChild := pipes[2][0], pipes[2][1]
	diagnostics, stderr := pipes[3][0], pipes[3][1]
	// A supervisor can outlive the worker. Relay its diagnostics without
	// passing down the worker's stderr, which its own parent may be draining.
	cmd.Stdout, cmd.Stdin, cmd.Stderr = stdout, stdin, stderr
	cmd.ExtraFiles = append(append([]*os.File{exitChild}, mounts...), leases...)
	err = cmd.Start()
	stdout.Close()
	stdin.Close()
	exitChild.Close()
	stderr.Close()
	if err != nil {
		out.Close()
		hold.Close()
		exit.Close()
		diagnostics.Close()
		return nil, nil, nil, nil, processStartError(fmt.Errorf("runtime: start supervisor: %w", err))
	}
	return out, hold, exit, diagnostics, nil
}

// OverlayViewsIdle checks for mount creators or supervisors in the handoff
// window before a preparation or main process has journaled its custody.
func (r *Runner) OverlayViewsIdle(root string) error {
	dir, err := os.Open(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return fmt.Errorf("environment views may still be attached: %w", err)
	}
	return nil
}

const temporaryAttachFailure = "temporary views could not be attached on this worker"

// The first line for a launch with environment mounts is a readiness marker or the
// supervisor's exit record. Keep the buffered reader for the final exit.
func waitForEnvironmentAttachment(ctx context.Context, pipe interface {
	io.ReadCloser
	SetReadDeadline(time.Time) error
}, temporary *contract.EnvironmentView) (io.ReadCloser, error) {
	if err := pipe.SetReadDeadline(time.Now().Add(overlaySetupTimeout)); err != nil {
		return nil, err
	}
	cancelled := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = pipe.SetReadDeadline(time.Now())
		close(cancelled)
	})
	// Match the launcher's status scanner. Even 1 KiB of captured setup
	// stderr can exceed the default 4 KiB buffer after JSON escaping.
	reader := bufio.NewReaderSize(pipe, bufio.MaxScanTokenSize)
	line, err := reader.ReadSlice('\n')
	if !stop() {
		<-cancelled
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return nil, &contract.CauseError{Cause: contract.Cause{
				Operation: "launch", Class: "host", Code: "launch_unavailable",
				Reason: "the supervisor did not finish attaching the environment",
			}, Err: err}
		}
		return nil, fmt.Errorf("runtime: wait for environment attachment: %w", err)
	}
	if string(line) == attachmentOrdinary && temporary != nil {
		*temporary = contract.EnvironmentView{Method: "filesystem", Reason: temporaryAttachFailure}
	} else if string(line) != attachmentReady {
		var rec exitRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return nil, fmt.Errorf("runtime: read environment attachment status: %w", err)
		}
		// Before readiness the worker logs a refusal instead of settling a
		// process exit. Keep the same public cause and private diagnostic.
		cause := rec.cause()
		if cause == nil {
			switch rec.Fault {
			case faultOverlay:
				return nil, fmt.Errorf("%w: %s", contract.ErrPublicViewUnavailable, rec.Cause)
			case faultCopy:
				return nil, fmt.Errorf("%w: %s", contract.ErrImageCopyUnavailable, rec.Cause)
			}
			cause = &contract.Cause{Operation: "launch", Class: "host", Code: faultSuper}
		}
		detail := fmt.Errorf("runtime: environment launch setup: %s", rec.Cause)
		return nil, &contract.CauseError{Cause: *cause, Err: errors.Join(detail, contract.Exit{Cause: cause}.ResourceError())}
	}
	if err := pipe.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{reader, pipe}, nil
}

// Adopt reattaches to a tree a previous worker process started; from counts
// the bytes of this tree's own output that logs already holds. The leader
// must be the same process (PID and birth identity) to be waited for or
// signalled; a reused PID never is. A tree whose supervisor is gone ends
// at once with the exit its record holds, or as the host's fault
// (contract.CauseExitUnknown) when there is none, so its files and its
// result are never discarded as if the job had not run.
func (r *Runner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	if c.Leader <= 0 || c.Birth == "" {
		return nil, custodyError(errors.New("missing supervisor identity"))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := protectWorker(); err != nil {
		return nil, err
	}
	h := custodyHost(r.cfg)
	data, err := os.ReadFile(planPath(c.Dirs.Root))
	if err != nil {
		return nil, fmt.Errorf("runtime: adopt %s/%d: plan: %w", c.Ref.Job, c.Ref.Attempt, err)
	}
	var p plan
	if err := json.Unmarshal(data, &p); err != nil || p.Ref != c.Ref {
		return nil, fmt.Errorf("runtime: adopt %s/%d: plan does not match custody", c.Ref.Job, c.Ref.Attempt)
	}
	g, err := h.openGroup(c, &p)
	if err != nil {
		return nil, err
	}
	alive, err := sameProcess(c.Leader, c.Birth)
	if err != nil {
		return nil, err
	}
	if !alive {
		if session, ok := g.(*sessionGroup); ok {
			if _, err := session.members(); err != nil {
				return nil, custodyError(err)
			}
		}
	}
	if g, ok := g.(interface{ restore(uint64) error }); ok {
		if err := g.restore(p.MemoryLimit); err != nil {
			log.Printf("worker: %v: its limits may be missing: %v", c.Ref, err)
		}
	}
	proc := newProcess(h, &p, g, c.Leader, c.Birth)
	if logs != nil && p.spoolsLogs() {
		// Done waits for the tail: whoever reads the exit next flushes and
		// closes logs, so every byte the tree printed must be in it by then.
		proc.drained = make(chan struct{})
		go func() {
			defer close(proc.drained)
			proc.tail(logs, p.LogStart+from)
		}()
	}
	go proc.watch(func() error {
		if !alive {
			return nil
		}
		return waitExit(c.Leader, c.Birth)
	})
	return proc, nil
}

// Exited is a read-only custody check for cache retention. Unlike Adopt
// it never starts a watcher or signals a process group.
func (r *Runner) Exited(c contract.Custody) bool {
	if c.Leader <= 0 || c.Birth == "" {
		return false
	}
	data, err := os.ReadFile(planPath(c.Dirs.Root))
	var p plan
	if err != nil || json.Unmarshal(data, &p) != nil || p.Ref != c.Ref || p.Dirs.Root != c.Dirs.Root {
		return false
	}
	alive, err := sameProcess(c.Leader, c.Birth)
	if err != nil || alive {
		return false
	}
	g, err := custodyHost(r.cfg).openGroup(c, &p)
	if err != nil {
		return false
	}
	pids, err := g.members()
	if s, ok := g.(*sessionGroup); ok && s.unsure != 0 {
		return false
	}
	return err == nil && len(pids) == 0
}

func planPath(root string) string    { return filepath.Join(root, ".myce-plan.json") }
func exitPath(root string) string    { return filepath.Join(root, ".myce-exit.json") }
func startedPath(root string) string { return filepath.Join(root, ".myce-started") }
func logPath(root string) string     { return filepath.Join(root, "output.log") }

func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
