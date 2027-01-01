//go:build darwin || linux

package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

// childArg marks a re-execution of this binary as an attempt's supervisor,
// confiner or launcher.
const childArg = "__myce_runtime"

// ChildArg tells an attempt's processes from other uses of the same binary.
const ChildArg = childArg

// goAhead is what Start writes to the supervisor once custody is recorded.
// A worker from before start deadlines sends it bare.
const goAhead = "go\n"

// goLine is goAhead with the reading of contract.SinceBoot from which the
// job may no longer begin. nil sets no limit.
func goLine(before *time.Duration) string {
	if before == nil {
		return goAhead
	}
	return fmt.Sprintf("go %d\n", *before)
}

func parseGo(line string) (before *time.Duration, ok bool) {
	if line == goAhead {
		return nil, true
	}
	text, found := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "go ")
	if !found {
		return nil, false
	}
	before, err := parseDeadline(text)
	return before, err == nil
}

func parseDeadline(text string) (*time.Duration, error) {
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, err
	}
	before := time.Duration(n)
	return &before, nil
}

// Environment mounts attach in confinement before the worker records custody.
// The launcher still waits for goAhead before starting any payload.
const (
	attachAhead        = "attach\n"
	attachmentReady    = "attached\n"
	attachmentOrdinary = "attached-ordinary\n"
)

// RunChild runs this process as an attempt child when it was started as
// one, and never returns in that case. Every binary that uses the runner
// (myce, and test binaries through TestMain) calls it first in main.
func RunChild() {
	runBuildPublicationChild()
	if len(os.Args) >= 4 && os.Args[1] == procenv.BackgroundArg {
		// Linux nice is per thread. Exec on the same thread that changed
		// priority, before Go starts any threads in the target program.
		runtime.LockOSThread()
		err := setBackground(0, true)
		if err == nil {
			err = unix.Exec(os.Args[2], os.Args[3:], os.Environ())
		}
		fmt.Fprintln(os.Stderr, "mycelium runtime: background launch:", err)
		os.Exit(125)
	}
	if len(os.Args) < 4 || os.Args[1] != childArg {
		return
	}
	var err error
	code := 0
	switch os.Args[2] {
	case "supervise", "supervise-dev":
		code = supervise(os.Args[3], os.Args[2] == "supervise-dev")
	case "dev-command":
		code, err = runDevCommand(os.Args[3:])
	case "launch":
		var before *time.Duration
		if len(os.Args) > 4 { // absent from an older supervisor
			before, err = parseDeadline(os.Args[4])
		}
		if err == nil {
			code, err = launch(os.Args[3], false, false, before)
		}
	case "launch-isolated-build":
		code, err = launch(os.Args[3], false, true, nil)
	case "launch-under-job-uid":
		code, err = launch(os.Args[3], true, true, nil)
	case "darwin-job-processes":
		if len(os.Args) < 5 {
			err = errors.New("job process action and UID required")
		} else {
			err = darwinJobProcesses(os.Args[3], os.Args[4], os.Args[5:])
		}
	case "darwin-remove-attempt":
		if len(os.Args) != 4 {
			err = errors.New("one released attempt path required")
		} else {
			err = darwinRemoveAttempt(os.Args[3])
		}
	case "confine":
		err = confine(os.Args[3], os.Args[4:])
	case "overlay-open":
		err = openEnvironmentOverlay(os.Args[3:], int(contract.OverlayStageCount), false)
	case "overlay-open-volatile":
		err = openEnvironmentOverlay(os.Args[3:], 1, false)
	case "overlay-open-npm":
		err = openEnvironmentOverlay(os.Args[3:], 1, true)
	case "overlay-attach":
		err = attachEnvironment(os.Args[3:])
	default:
		err = fmt.Errorf("unknown runtime child %q", os.Args[2])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "mycelium runtime:", err)
		if code == 0 {
			code = 125
		}
	}
	os.Exit(code)
}

func readPlan(path string) (*plan, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var p plan
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	if len(p.Members) == 0 {
		return nil, errors.New("plan has no command")
	}
	return &p, nil
}

// launchStatus is what the launcher reports to the supervisor on fd 3, one
// JSON line each: the moment main began (Started), then how it ended.
type launchStatus struct {
	SidecarFailed     bool          `json:"sidecar_failed,omitempty"`
	GoCacheSeeded     bool          `json:"go_cache_seeded,omitempty"`
	TemporaryFallback bool          `json:"temporary_fallback,omitempty"`
	Detail            string        `json:"detail,omitempty"`
	Eval              *evalProof    `json:"eval,omitempty"`
	Ready             bool          `json:"ready,omitempty"`
	Started           *time.Time    `json:"started,omitempty"`
	MainAt            time.Time     `json:"main_at,omitzero"`
	Code              int           `json:"code"`
	Signaled          bool          `json:"signaled,omitempty"`
	Cause             string        `json:"cause,omitempty"` // private diagnostic for the supervisor
	Fault             string        `json:"fault,omitempty"` // public code when Mycelium, not the command, ended the attempt
	Resource          string        `json:"resource,omitempty"`
	Errno             syscall.Errno `json:"errno,omitempty"` // with Detail, all a host's fault says publicly
}

// Public faults (contract.Exit.Cause).
const (
	faultSidecar  = string(contract.StopSidecar) // a sidecar didn't start, wasn't ready, or exited first: the job's
	faultCommand  = "command_not_started"        // the main command couldn't be executed: the job's
	faultLauncher = "launcher_failed"            // the confined launcher ended without a status: the host's
	faultSuper    = "supervisor_failed"          // the supervisor could not set the attempt up: the host's
	faultOverlay  = "overlay_attach_failed"      // private startup status before custody
	faultCopy     = "image_copy_attach_failed"
)

// The launcher reports a step, never launchctl's output, which can include
// the job's environment and paths.
const (
	detailDarwinServiceHome = "darwin_service_home"
	detailDarwinHomeDirs    = "darwin_service_home_dirs"
	detailDarwinBootstrap   = "darwin_service_home_bootstrap"
	detailDarwinAgentStatus = "darwin_service_home_status"
	detailDarwinAgentExit   = "darwin_service_home_agent_exit"
	detailDarwinSimStatus   = "darwin_simulator_service_status"
	detailDarwinSimStop     = "darwin_simulator_service_stop"
	detailDarwinHomeTimeout = "darwin_service_home_timeout"
)

type darwinServiceHomeError struct{ error }

func (e darwinServiceHomeError) status() launchStatus {
	detail := detailDarwinServiceHome
	var exited *exec.ExitError
	if errors.Is(e.error, context.DeadlineExceeded) {
		detail = detailDarwinHomeTimeout
	} else if errors.As(e.error, &exited) {
		switch exited.ExitCode() {
		case 2:
			detail = detailDarwinHomeDirs
		case 3:
			detail = detailDarwinBootstrap
		case 4:
			detail = detailDarwinAgentStatus
		case 5:
			detail = detailDarwinAgentExit
		case 6:
			detail = detailDarwinSimStatus
		case 7:
			detail = detailDarwinSimStop
		}
	}
	return launchStatus{Code: 125, Fault: faultLauncher, Detail: detail,
		Resource: launchResource(e.error), Errno: launchErrno(e.error)}
}

// The worker may itself have inherited files without FD_CLOEXEC. Go's
// ExtraFiles maps the requested files but doesn't close those other files.
// Sweep only in the fresh supervisor, never in the shared worker. Files
// opened by the Go runtime since exec are close-on-exec and must stay open.
func closeInheritedFiles(first int) error {
	// ReadDir can lstat a descriptor that has already closed on Darwin.
	// We need only the numbers. F_GETFD below checks each live descriptor.
	dir, err := os.Open("/dev/fd")
	if err != nil {
		return err
	}
	defer dir.Close()
	entries, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry)
		if err != nil || fd < first {
			continue
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if errors.Is(err, unix.EBADF) { // The descriptor closed after enumeration.
			continue
		}
		if err != nil {
			return err
		}
		if flags&unix.FD_CLOEXEC == 0 {
			if err := unix.Close(fd); err != nil {
				return err
			}
		}
	}
	return nil
}

// supervise runs outside the confinement as the session leader. It keeps the
// log file, relays the save request, and records the exit for the worker,
// which may have restarted meanwhile. Every way it ends records an exit:
// the launcher's report of the command, or the host's fault.
func supervise(path string, disposable bool) int {
	// Handled, not ignored: an ignored disposition would pass to the job at
	// exec. A write to the worker's stream after it restarts must not end us.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	// fd 3 carries the exit to the worker that started this tree, so a full
	// or unwritable disk never hides it from that worker. After a worker
	// restart nobody reads it, and the record file is what the next one reads.
	syscall.CloseOnExec(3)
	exits := os.NewFile(3, "exit")
	var record *os.File
	var p *plan
	output := &supervisorOutput{spool: io.Discard, live: os.Stdout}
	finish := func(rec exitRecord) int {
		// Publish only the typed cause, to both the live stream and the
		// spool an adopting worker reads. Installer output is private.
		if c := rec.cause(); c != nil && (p == nil || !p.Policy.IsolatedBuild && !p.DiscardOutput) {
			line := "mycelium: " + c.Code
			if c.Reason != "" {
				line += ": " + c.Reason
			}
			fmt.Fprintln(output, line)
		}
		output.mu.Lock()
		if output.dropped != 0 {
			fmt.Fprintf(os.Stderr, "mycelium runtime: dropped %d bytes of output after a log write failed\n", output.dropped)
		}
		output.mu.Unlock()
		rec.At = time.Now()
		data, _ := json.Marshal(rec)
		exits.Write(append(data, '\n'))
		exits.Close()
		if record != nil {
			if err := writeReserved(record, data); err != nil {
				fmt.Fprintln(os.Stderr, "mycelium runtime: record the exit:", err)
			}
			record.Close()
		}
		return rec.Code
	}
	fault := func(err error) int {
		fmt.Fprintf(os.Stderr, "mycelium runtime: supervisor setup: %.1024q\n", err.Error())
		resource := launchResource(err)
		return finish(exitRecord{Code: 125, Cause: err.Error(), Fault: faultSuper, Resource: resource,
			DiskFull: resource == contract.CauseDiskHeadroom, Errno: launchErrno(err)})
	}
	// Nothing of the job runs before the worker has recorded this tree's
	// custody: without it a restarted worker could not adopt or end it.
	worker := bufio.NewReader(os.Stdin)
	line, _ := worker.ReadString('\n')
	before, authorized := parseGo(line)
	if !authorized && line != attachAhead {
		return fault(errors.New("the worker ended before it recorded the attempt"))
	}
	p, err := readPlan(path)
	if err != nil {
		return fault(err)
	}
	defer cleanupVolatileOverlays(p)
	if p.needsAttachment() != (line == attachAhead) {
		return fault(errors.New("the worker and supervisor disagree on environment attachment"))
	}
	if p.Production {
		preferWholeCores(p.Ref)
	}
	// Keep worker control, output, diagnostics and exit (0–3), then one
	// mount and one lease per prepared environment or volatile overlay, and
	// the attempt lease.
	// Only mounts go to the launcher.
	first := 4
	if p.PreparedOverlays {
		first += 2 * len(p.launchOverlays())
	}
	if p.needsAttachment() {
		syscall.CloseOnExec(first)
		first++
	}
	if err := closeInheritedFiles(first); err != nil {
		return fault(fmt.Errorf("close inherited supervisor files: %w", err))
	}
	if p.Policy.JobLease != "" {
		if err := armDarwinJobLease(p); err != nil {
			return fault(err)
		}
	}
	if err := setOOMScore(p.OOMScoreAdj); err != nil {
		return fault(fmt.Errorf("set oom_score_adj: %w", err))
	}
	// The record's room is taken before the job runs, so a job that fills
	// the disk can't take it: the exit is later written over it in place.
	if record, err = reserveRecord(exitPath(p.Dirs.Root)); err != nil {
		return fault(fmt.Errorf("reserve the exit record: %w", err))
	}
	// Installer output belongs in the worker's bounded diagnostics, outside
	// the published environment and its staging budget.
	if p.spoolsLogs() {
		f, err := os.OpenFile(logPath(p.Dirs.Root), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fault(err)
		}
		defer f.Close()
		output.spool = f
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	statusR, statusW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	if p.DiscardOutput {
		output.live = io.Discard
	}
	endEngines := superviseEngines(p, output)
	defer endEngines()
	launchCommand := "launch"
	if p.Policy.IsolatedBuild {
		launchCommand = "launch-isolated-build"
	}
	launcher := []string{p.Exe, childArg, launchCommand, path}
	ready := p.Policy.JobUser == "" && !p.Policy.IsolatedBuild && !p.needsAttachment()
	if ready && before != nil { // the other launchers wait for a line that carries it
		launcher = append(launcher, strconv.FormatInt(int64(*before), 10))
	}
	argv, err := confineArgv(p, launcher)
	if err != nil {
		return fault(err)
	}
	var mounts, leases []*os.File
	if p.PreparedOverlays {
		n := len(p.launchOverlays())
		for i := range n {
			fd := 4 + i
			syscall.CloseOnExec(fd)
			file := os.NewFile(uintptr(fd), "environment mount")
			mounts = append(mounts, file)
		}
		for i := range n {
			fd := 4 + n + i
			syscall.CloseOnExec(fd)
			leases = append(leases, os.NewFile(uintptr(fd), "environment view lease"))
		}
		defer func() {
			for _, mount := range mounts {
				_ = mount.Close()
			}
			for _, lease := range leases {
				_ = lease.Close()
			}
		}()
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = []string{} // members get theirs from the plan, inside the confinement
	// sudo and namespace monitors can outlive the launcher. Only members
	// enter the working directory. Monitors inherit control (0), output (1),
	// diagnostics or sudo status (2), and only the explicit extras below.
	cmd.Dir = "/"
	// The launcher sends both payload streams to stdout. Its own stderr
	// and the confiner's setup diagnostics belong to the worker.
	cmd.Stdout = outW
	var setupStderr sandboxSetupOutput
	var codeHash string
	if p.Policy.JobUser != "" {
		codeHash, err = supervisorCodeHash()
		if err != nil {
			return fault(fmt.Errorf("identify launching supervisor: %w", err))
		}
		// sudo closes extra file descriptors. Its stderr belongs to the
		// launcher. The payload receives its usual combined output stream.
		cmd.Stderr = statusW
	} else {
		cmd.ExtraFiles = append([]*os.File{statusW}, mounts...)
		cmd.Stderr = &setupStderr
		if p.DiscardOutput {
			cmd.Stderr = io.Discard
		}
		cmd.WaitDelay = time.Second
	}
	ctl, err := cmd.StdinPipe()
	if err != nil {
		return fault(err)
	}
	watchSuite := testChild && p.TestScratch != ""
	var suiteEnded atomic.Bool
	if watchSuite {
		done := make(chan struct{})
		defer close(done)
		if err := watchTestSuite(p.TestScratch, ctl, done, &suiteEnded); err != nil {
			return fault(err)
		}
	}
	terms := make(chan os.Signal, 1)
	signal.Notify(terms, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	// The worker tears down cgroups. A test suite may take that worker
	// with it, so its supervisor also collects orphaned children.
	if !p.KernelGroup || watchSuite {
		if err := track(); err != nil {
			return fault(err)
		}
	}
	if err := cmd.Start(); err != nil {
		return fault(err)
	}
	for _, mount := range mounts {
		_ = mount.Close()
	}
	if p.Policy.JobUser != "" {
		if err := recordJobMonitor(p.Dirs.Root, cmd.Process.Pid, codeHash); err != nil {
			ctl.Close()
			cmd.Wait()
			return fault(err)
		}
	}
	outW.Close()
	statusW.Close()
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		defer outR.Close()
		relaySupervisorOutput(outR, output, io.Discard, os.Stderr)
	}()
	go func() {
		for sig := range terms {
			if sig == syscall.SIGTERM {
				io.WriteString(ctl, "term\n")
			}
		}
	}()
	var st launchStatus
	var started *time.Time
	ended := false
	// After the final go-ahead the dev harness keeps this pipe open for
	// its lifetime. Relay EOF to the launcher's owned-group teardown.
	watchHarness := func() {
		if disposable {
			go func() {
				_, _ = worker.ReadByte()
				ctl.Close()
			}()
		}
	}
	var attachPermit <-chan bool
	if p.needsAttachment() {
		permit := make(chan bool, 1)
		attachPermit = permit
		// The worker may re-exec while confinement is still preparing.
		// Losing the control pipe before the handoff ends this launch.
		go func() {
			line, _ := worker.ReadString('\n')
			limit, ok := parseGo(line)
			if ok {
				before = limit // read only after the permit
			} else {
				ctl.Close()
				_ = cmd.Process.Kill()
			}
			permit <- ok
		}()
	} else {
		watchHarness()
	}
	attachment := attachmentReady
	lines := bufio.NewScanner(statusR)
	for lines.Scan() {
		var line launchStatus
		switch {
		case json.Unmarshal(lines.Bytes(), &line) != nil:
		case line.TemporaryFallback && !ready:
			attachment = attachmentOrdinary
		case line.Ready && !ready:
			ready = true
			if p.needsAttachment() {
				if _, err := io.WriteString(exits, attachment); err != nil {
					ctl.Close()
					continue
				}
				if !<-attachPermit {
					ctl.Close()
					continue
				}
				watchHarness()
			}
			// The launcher has finished confinement. No payload has run.
			io.WriteString(ctl, goLine(before))
		case line.Started != nil:
			// The worker reports this moment as the command's start. The exit
			// record carries it too, for a worker that couldn't read this file.
			started = line.Started
			if line.GoCacheSeeded {
				fmt.Fprintf(os.Stderr, "worker: %s attempt %d started with a private Go standard library cache\n", p.Ref.Job, p.Ref.Attempt)
			}
			if p.Eval != nil && line.Eval != nil {
				if err := p.recordEval(line.Eval); err != nil {
					fmt.Fprintln(os.Stderr, "mycelium runtime: record eval sidecar:", err)
				}
			}
			if err := writeFileAtomic(startedPath(p.Dirs.Root), []byte(line.Started.Format(time.RFC3339Nano))); err != nil {
				fmt.Fprintln(os.Stderr, "mycelium runtime: record the command's start:", err)
			}
		case line.SidecarFailed:
			if p.ManageSidecarStop && started != nil && line.Cause != "" {
				data, _ := json.Marshal(exitRecord{Pending: true, Fault: faultSidecar, Cause: line.Cause})
				if err := writeReserved(record, data); err != nil {
					fmt.Fprintln(os.Stderr, "mycelium runtime: record the sidecar failure:", err)
				}
				exits.Write(append(data, '\n'))
			}
		default:
			st, ended = line, true
		}
	}
	waitErr := cmd.Wait()
	endEngines()
	// A live worker owns cgroup teardown. Waiting here would prevent it
	// from receiving the exit it needs to start that teardown.
	if !p.KernelGroup || suiteEnded.Load() {
		if err := reapOrphans(p.hasDevice("xpu")); err != nil {
			return fault(err)
		}
	}
	rec := exitRecord{Started: started}
	if ended {
		rec.Code, rec.Signaled, rec.Cause, rec.Fault = st.Code, st.Signaled, st.Cause, st.Fault
		rec.MainAt = st.MainAt
		rec.Resource, rec.DiskFull = st.Resource, st.Resource == contract.CauseDiskHeadroom
		rec.Errno, rec.Detail = st.Errno, st.Detail
	} else {
		rec.Code, rec.Cause, rec.Fault = exitCode(waitErr), "the confined launcher ended without a status", faultLauncher
		rec.Detail = "no_status"
		if !ready && len(p.Policy.ImageCopies) > 0 {
			// Bubblewrap exits before invoking the launcher when it cannot
			// install the private cache mask or a copy's bind mount.
			rec.Cause, rec.Fault = "the confiner could not start with the protected environment copy", faultCopy
		}
		if len(setupStderr) > 0 {
			rec.Cause = string(setupStderr)
		}
		if rec.Code == 0 {
			rec.Code = 125
		}
		if p.RAMProbe && started == nil && rec.Fault == faultLauncher {
			rec.Fault = contract.CauseRAMProbeUnavailable
		}
	}
	if p.Policy.IsolatedBuild && rec.Fault != "" {
		if !ready && len(setupStderr) > 0 {
			fmt.Fprintf(os.Stderr, "worker: isolated build sandbox setup: %q\n", setupStderr)
		} else {
			fmt.Fprintf(os.Stderr, "worker: isolated build sandbox setup: %.1024q\n", rec.Cause)
		}
	}
	// Output still buffered from main reaches the log; a holder that escaped
	// the launcher cannot keep the record from being written.
	outR.SetReadDeadline(time.Now().Add(time.Second))
	<-copied
	return finish(rec)
}

// The supervisor's copy and the worker pipe see the same prefix even when
// an engine and the command print concurrently. The pipe can disappear
// during an upgrade, in which case the next worker reads from the file.
type supervisorOutput struct {
	mu          sync.Mutex
	spool, live io.Writer
	dropped     int64
}

func (w *supervisorOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dropped != 0 {
		note := fmt.Appendf(nil, "\nmycelium: %d bytes of log output dropped after a write failed\n", w.dropped)
		n, err := w.spool.Write(note)
		w.live.Write(note[:n])
		if err != nil {
			w.dropped += int64(len(p))
			return 0, err
		}
		w.dropped = 0
	}
	n, err := w.spool.Write(p)
	w.live.Write(p[:n])
	w.dropped += int64(len(p) - n)
	return n, err
}

func relaySupervisorOutput(out io.Reader, spool, live, diagnostics io.Writer) {
	buf := make([]byte, 32<<10)
	reported := false
	for {
		n, err := out.Read(buf)
		if n > 0 {
			if _, writeErr := spool.Write(buf[:n]); writeErr != nil && !reported {
				fmt.Fprintln(diagnostics, "mycelium runtime: could not write the attempt log")
				reported = true
			}
			live.Write(buf[:n]) // the worker's stream; gone after a worker restart
		}
		if err != nil {
			return
		}
	}
}

type sandboxSetupOutput []byte

func (b *sandboxSetupOutput) Write(p []byte) (int, error) {
	*b = append(*b, p[:min(len(p), 1024-len(*b))]...)
	return len(p), nil
}

type jobMonitor struct {
	PID                int
	Birth              string
	SupervisorVersion  string
	SupervisorCodeHash string
	MonitorIsolated    bool
}

func recordJobMonitor(root string, pid int, codeHash string) error {
	birth, err := birthOf(pid)
	if err != nil {
		return err
	}
	// Only reached after the descriptor sweep and successful exec in /.
	data, err := json.Marshal(jobMonitor{
		PID: pid, Birth: birth, SupervisorVersion: Version,
		SupervisorCodeHash: codeHash, MonitorIsolated: true,
	})
	if err != nil {
		return err
	}
	return writeFileAtomic(jobMonitorPath(root), data)
}

func jobMonitorPath(root string) string { return filepath.Join(root, ".myce-job-monitor") }

// recordRoom is the room reserved for the exit record: far more than any
// record takes.
const recordRoom = 4096

// reserveRecord creates the exit record file holding a pending record
// padded to recordRoom, and keeps it open for writeReserved.
func reserveRecord(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	data, _ := json.Marshal(exitRecord{Pending: true})
	if err := writeReserved(f, data); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// writeReserved writes a record over the reserved room in place, padded
// with spaces (JSON allows them). An overwrite of blocks already held needs
// no free space where the filesystem writes in place (ext4, xfs, APFS for an
// unshared file); a full copy-on-write filesystem can still refuse it, and
// then only the worker that started the tree learns the exit.
func writeReserved(f *os.File, data []byte) error {
	if len(data) < recordRoom {
		data = append(data, bytes.Repeat([]byte(" "), recordRoom-len(data))...)
	}
	_, err := f.WriteAt(data, 0)
	return err
}

// sidecarGrace bounds how long sidecars may flush after main exits.
const sidecarGrace = 5 * time.Second

// A direct child left waitable reserves its PID and hence its PGID. Observe
// exits without reaping until the launcher has sent its last group signal.
// Linux also holds the pidfd returned at launch for the entire interval.
type launchMember struct {
	name       string
	cmd        *exec.Cmd
	done       chan struct{}
	observeErr error
	startedAt  time.Time
	exitedAt   time.Time
	checkExit  bool
	termSent   bool
	pidfd      int
}

func (r *launchMember) observeAsync() {
	r.done = make(chan struct{})
	go func() {
		r.observeErr = r.observe()
		r.exitedAt = time.Now()
		close(r.done)
	}()
}

func (r *launchMember) signal(sig syscall.Signal) error {
	return r.signalGroup(sig, false, syscall.Kill)
}

func (r *launchMember) signalGroup(sig syscall.Signal, once bool, send func(int, syscall.Signal) error) error {
	if once && r.termSent {
		return nil
	}
	if r.cmd.ProcessState != nil {
		return custodyError(errors.New("member group leader was already reaped"))
	}
	pgid := r.cmd.Process.Pid
	err := send(-pgid, sig)
	if err == nil && once {
		r.termSent = true
	}
	if err != nil && launchGroupGone(pgid, err) {
		// The group is gone. There was no signal delivery to remember.
		return nil
	}
	if err == syscall.EPERM && r.done != nil && launchGroupExiting(pgid) {
		// Finish signalling the other groups before checking the final
		// state of members caught between exit and becoming waitable.
		r.checkExit = true
		return nil
	}
	return err
}

func (r *launchMember) confirmSignals() error {
	if !r.checkExit {
		return nil
	}
	r.checkExit = false
	// Startup failure and supervisor EOF can skip the normal exit wait.
	<-r.done
	if r.observeErr != nil {
		return syscall.EPERM
	}
	// Whatever is still exiting can neither run nor fork, so the command's
	// result stands. Nothing waits for it here: it may be stuck in the kernel.
	// The attempt's own clean-up still ends all that could run.
	if pgid := r.cmd.Process.Pid; !launchGroupGone(pgid, syscall.EPERM) && !launchGroupExiting(pgid) {
		return syscall.EPERM
	}
	return nil
}

// launch runs inside the confinement. Sidecars start in order and must be
// ready before main; one that exits early fails the attempt. "term" on stdin
// asks main to save and exit; EOF means the supervisor is gone, so the
// attempt ends now.
// The job may not begin once contract.SinceBoot reaches before, unless it is nil.
func launch(path string, jobUID, handshake bool, before *time.Duration) (int, error) {
	p, err := readPlan(path)
	if err != nil {
		return 125, err
	}
	useEngines(p)
	// Handled and dropped (never ignored, which members would inherit): only
	// main receives the save request, and only through stdin.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	input := bufio.NewReader(os.Stdin)
	var status *os.File
	if jobUID {
		status = os.Stderr
	} else {
		syscall.CloseOnExec(3) // members must not hold the status pipe open
		status = os.NewFile(3, "status")
	}
	if handshake || p.needsAttachment() {
		if err := json.NewEncoder(status).Encode(launchStatus{Ready: true}); err != nil {
			return 125, err
		}
		line, _ := input.ReadString('\n')
		var ok bool
		if before, ok = parseGo(line); !ok {
			return 125, errors.New("the supervisor ended before launch")
		}
	}
	if jobUID {
		if err := prepareDarwinJobLaunch(p, before); err != nil {
			var serviceHome darwinServiceHomeError
			if errors.As(err, &serviceHome) {
				st := serviceHome.status()
				return st.Code, json.NewEncoder(status).Encode(st)
			}
			return 125, err
		}
	}
	var started []*launchMember
	var meter net.Conn
	var controlErr error
	report := func(st launchStatus) (int, error) {
		for _, r := range started {
			controlErr = errors.Join(controlErr, r.confirmSignals())
			select {
			case <-r.done:
				controlErr = errors.Join(controlErr, r.observeErr)
				if r.observeErr == nil && r.cmd.ProcessState == nil {
					r.cmd.Wait()
				}
			default:
			}
			r.release()
		}
		if meter != nil {
			reportEvalRSS(meter, started)
		}
		if controlErr != nil {
			st = launchStatus{Code: 125, Fault: faultLauncher, Detail: "signal_refused", Cause: controlErr.Error(), Errno: launchErrno(controlErr)}
		}
		data, _ := json.Marshal(st)
		status.Write(append(data, '\n'))
		status.Close()
		return st.Code, nil
	}
	eof := make(chan struct{})
	terms := make(chan struct{}, 1)
	var proof *evalProof
	start := func(m member) (*launchMember, error) {
		bin, err := lookPath(m.Argv[0], m.Env, m.Dir)
		if err != nil {
			return nil, err
		}
		cmd := &exec.Cmd{Path: bin, Args: m.Argv, Env: m.Env, Dir: m.Dir, Stdout: os.Stdout, Stderr: os.Stdout, SysProcAttr: &syscall.SysProcAttr{Setpgid: true}}
		if p.Eval != nil && len(started) == 0 {
			proof = p.verifyEval(cmd)
			if proof != nil {
				meter, err = p.evalBarrier(eof, terms)
				if err != nil {
					return nil, err
				}
			}
		}
		r := &launchMember{name: m.Name, cmd: cmd}
		// Members after the first belong to a job that has begun.
		if len(started) == 0 && !mayBegin(before) {
			return nil, errContactLost
		}
		if err := r.start(); err != nil {
			return nil, err
		}
		r.startedAt = time.Now()
		if proof != nil && len(started) == 0 {
			proof.ExecUS = time.Now().UnixMicro()
		}
		r.observeAsync()
		started = append(started, r)
		return r, nil
	}
	cooperative := p.hasDevice("xpu")
	send := func(r *launchMember, sig syscall.Signal) {
		controlErr = errors.Join(controlErr, r.signalGroup(sig, cooperative && sig == syscall.SIGTERM, syscall.Kill))
	}
	stopAll := func(sig syscall.Signal) {
		for _, r := range started {
			send(r, sig)
		}
	}
	waitAll := func() {
		for _, r := range started {
			<-r.done
		}
	}
	endAll := func() {
		if cooperative {
			stopAll(syscall.SIGTERM)
			waitAll()
		} else {
			stopAll(syscall.SIGKILL)
		}
	}
	go func() {
		sc := bufio.NewScanner(input)
		for sc.Scan() {
			if sc.Text() == "term" {
				select {
				case terms <- struct{}{}:
				default:
				}
			}
		}
		close(eof)
	}()
	fail := func(fault, detail string, err error) (int, error) {
		endAll()
		resource := launchResource(err)
		if resource != "" {
			// A previous supervisor still recognizes the host fault when
			// it reads a new launcher's status and ignores Resource.
			fault = faultLauncher
		}
		return report(launchStatus{Code: 125, Cause: err.Error(), Fault: fault, Detail: detail, Resource: resource, Errno: launchErrno(err)})
	}

	for _, m := range p.Members[:len(p.Members)-1] {
		r, err := start(m)
		if err != nil {
			return fail(faultSidecar, "sidecar_start_failed", fmt.Errorf("sidecar %s did not start: %w", m.Name, err))
		}
		if m.Ready != "" {
			if detail, cause := awaitReady(http.DefaultClient, m, func() time.Duration { return processWaited(r.cmd.Process.Pid) }, r.done, eof, terms); cause != "" {
				return fail(faultSidecar, detail, errors.New(cause))
			}
		}
	}
	// A sidecar can exit while a later one is still becoming ready.
	for _, r := range started {
		select {
		case <-r.done:
		default:
			// The observer may be behind the kernel. The unreaped child still owns its PID.
			alive, err := sameProcess(r.cmd.Process.Pid, "")
			if err != nil {
				return fail(faultLauncher, "exit_unobserved", fmt.Errorf("check sidecar %s: %w", r.name, err))
			}
			if alive {
				continue
			}
		}
		return fail(faultSidecar, "", fmt.Errorf("sidecar %s exited before the command", r.name))
	}
	if proof != nil {
		proof.ReadyUS = time.Now().UnixMicro()
	}
	main, err := start(p.main())
	if err != nil {
		return fail(faultCommand, "", fmt.Errorf("command did not start: %w", err))
	}
	if data, err := json.Marshal(launchStatus{Started: &main.startedAt, Eval: proof, GoCacheSeeded: p.goCacheSeeded}); err == nil {
		status.Write(append(data, '\n'))
	}
	cause := ""
	sidecarExit := make(chan string, 1)
	for _, r := range started[:len(started)-1] {
		go func(r *launchMember) {
			select {
			case <-r.done:
				select {
				case sidecarExit <- "sidecar " + r.name + " exited before the command":
				default:
				}
			case <-main.done:
			}
		}(r)
	}
	var forceMain <-chan time.Time
	stopRequested := false
	discardMeter := func() {
		// A forced shutdown is never a clean measurement, even when the
		// kill races the final wait observation.
		if meter != nil {
			meter.Close()
			meter = nil
		}
	}
	for waiting := true; waiting; {
		select {
		case <-main.done:
			waiting = false
		case <-terms:
			stopRequested = true
			forceMain = nil // the caller owns the deadline for a requested stop
			if cooperative {
				stopAll(syscall.SIGTERM)
			} else {
				send(main, syscall.SIGTERM)
			}
		case c := <-sidecarExit:
			if cause != "" {
				continue
			}
			cause = c
			if p.ManageSidecarStop {
				// The worker sends TERM after making the usual save request.
				data, _ := json.Marshal(launchStatus{SidecarFailed: true, Cause: cause})
				status.Write(append(data, '\n'))
				continue
			}
			if stopRequested {
				continue
			}
			send(main, syscall.SIGTERM)
			if !cooperative {
				deadline := time.NewTimer(contract.SidecarStopGrace)
				defer deadline.Stop()
				forceMain = deadline.C
			}
		case <-forceMain:
			forceMain = nil
			discardMeter()
			send(main, syscall.SIGKILL)
		case <-eof:
			endAll()
			if cooperative {
				return report(launchStatus{Code: 125, Cause: "supervisor gone", Fault: faultLauncher, Detail: "supervisor_gone"})
			}
			return report(launchStatus{Code: 137, Signaled: true, Cause: "supervisor gone"})
		}
	}
	for _, r := range started[:len(started)-1] {
		send(r, syscall.SIGTERM)
	}
	if cooperative {
		waitAll()
	} else {
		deadline := time.NewTimer(sidecarGrace)
		defer deadline.Stop()
	drain:
		for _, r := range started[:len(started)-1] {
			select {
			case <-r.done:
			case <-deadline.C:
				discardMeter()
				break drain
			}
		}
		stopAll(syscall.SIGKILL)
	}
	if main.observeErr != nil {
		return report(launchStatus{Code: 125, Fault: faultLauncher, Detail: "exit_unobserved", Cause: main.observeErr.Error(), Errno: launchErrno(main.observeErr)})
	}
	controlErr = errors.Join(controlErr, main.confirmSignals())
	main.cmd.Wait()
	st := launchStatus{Code: exitCode(main.cmd.ProcessState), Cause: cause, MainAt: main.exitedAt}
	if cause != "" {
		st.Fault = faultSidecar
	}
	if ws, ok := main.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		st.Code, st.Signaled = 128+int(ws.Signal()), true
	}
	if cause != "" && st.Code == 0 {
		st.Code = 125
	}
	return report(st)
}

// awaitReady polls a sidecar's readiness URL until it answers 2xx, the
// sidecar exits, the supervisor goes, or the authored timeout passes. That
// leaves out the time it waited for a processor that other work had.
func awaitReady(client *http.Client, m member, waited func() time.Duration, exited, eof <-chan struct{}, terms <-chan struct{}) (detail, cause string) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	began, limit := time.Now(), time.NewTimer(m.ReadyTimeout)
	defer limit.Stop()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.Ready, nil)
	if err != nil {
		return "sidecar_invalid_readiness", "sidecar " + m.Name + " has an invalid readiness URL"
	}
	ready := make(chan struct{})
	go func() {
		for {
			resp, err := client.Do(req)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode/100 == 2 {
					close(ready)
					return
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
	for {
		select {
		case <-ready:
			return "", ""
		case <-exited:
			return "sidecar_exited_before_ready", "sidecar " + m.Name + " exited before it was ready"
		case <-eof:
			return "", "supervisor gone"
		case <-terms:
			return "", "attempt stopped before its sidecars were ready"
		case <-limit.C:
			left := m.ReadyTimeout + waited() - time.Since(began)
			if left <= 0 {
				return "sidecar_readiness_timeout", fmt.Sprintf("sidecar %s not ready within %s", m.Name, m.ReadyTimeout)
			}
			limit.Reset(left)
		}
	}
}

// lookPath resolves a command with the member's own PATH.
func lookPath(name string, env []string, workdir string) (string, error) {
	if strings.Contains(name, "/") {
		return name, nil
	}
	var busy error
	for _, kv := range env {
		if dirs, ok := strings.CutPrefix(kv, "PATH="); ok {
			for _, dir := range filepath.SplitList(dirs) {
				if !filepath.IsAbs(dir) {
					dir = filepath.Join(workdir, dir)
				}
				path := filepath.Join(dir, name)
				if info, err := os.Stat(path); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
					return path, nil
				} else if launchResource(err) != "" {
					busy = err
				}
			}
		}
	}
	if busy != nil {
		return "", busy
	}
	return "", fmt.Errorf("%s: not found on the job's PATH", name)
}

func exitCode(v any) int {
	switch v := v.(type) {
	case *os.ProcessState:
		if v != nil {
			return v.ExitCode()
		}
	case *exec.ExitError:
		return v.ExitCode()
	case nil:
		return 0
	}
	return -1
}
