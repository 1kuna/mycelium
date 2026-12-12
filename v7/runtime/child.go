//go:build darwin || linux

package runtime

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// childArg marks a re-execution of this binary as an attempt's supervisor,
// confiner or launcher.
const childArg = "__myce_runtime"

// goAhead is what Start writes to the supervisor once custody is recorded.
const goAhead = "go\n"

// Overlay launches attach in confinement before the worker records custody.
// The launcher still waits for goAhead before starting any payload.
const (
	attachAhead     = "attach\n"
	attachmentReady = "attached\n"
)

// RunChild runs this process as an attempt child when it was started as
// one, and never returns in that case. Every binary that uses the runner
// (myce, and test binaries through TestMain) calls it first in main.
func RunChild() {
	if len(os.Args) < 4 || os.Args[1] != childArg {
		return
	}
	var err error
	code := 0
	errOut := os.Stdout
	switch os.Args[2] {
	case "supervise":
		code = supervise(os.Args[3])
	case "launch":
		code, err = launch(os.Args[3], false, false)
	case "launch-isolated-build":
		errOut = os.Stderr
		code, err = launch(os.Args[3], false, true)
	case "launch-under-job-uid":
		code, err = launch(os.Args[3], true, true)
	case "darwin-job-processes":
		if len(os.Args) != 5 {
			err = errors.New("job process action and UID required")
		} else {
			err = darwinJobProcesses(os.Args[3], os.Args[4])
		}
	case "darwin-remove-attempt":
		if len(os.Args) != 4 {
			err = errors.New("one released attempt path required")
		} else {
			err = darwinRemoveAttempt(os.Args[3])
		}
	case "confine":
		err = confine(os.Args[3], os.Args[4:])
	case "overlay":
		// Supervisors from the preceding release pass one pair followed by
		// the command. They can reach the newly installed child binary.
		if len(os.Args) < 6 {
			err = errors.New("an overlay image, an attempt directory and a command are required")
		} else {
			args := append([]string{os.Args[3], os.Args[4], "--"}, os.Args[5:]...)
			err = mountEnvironment(args, false)
		}
	case "overlay-open":
		err = openEnvironmentOverlay(os.Args[3:])
	case "overlay-set", "overlay-attach":
		err = mountEnvironment(os.Args[3:], os.Args[2] == "overlay-attach")
	default:
		err = fmt.Errorf("unknown runtime child %q", os.Args[2])
	}
	if err != nil {
		fmt.Fprintln(errOut, "mycelium runtime:", err)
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
	Ready    bool       `json:"ready,omitempty"`
	Started  *time.Time `json:"started,omitempty"`
	Code     int        `json:"code"`
	Signaled bool       `json:"signaled,omitempty"`
	Cause    string     `json:"cause,omitempty"` // private text; the log has it too
	Fault    string     `json:"fault,omitempty"` // public code when Mycelium, not the command, ended the attempt
}

// Public faults (contract.Exit.Cause).
const (
	faultSidecar  = "sidecar_failed"        // a sidecar didn't start, wasn't ready, or exited first: the job's
	faultCommand  = "command_not_started"   // the main command couldn't be executed: the job's
	faultLauncher = "launcher_failed"       // the confined launcher ended without a status: the host's
	faultSuper    = "supervisor_failed"     // the supervisor could not set the attempt up: the host's
	faultOverlay  = "overlay_attach_failed" // private startup status before custody
)

// supervise runs outside the confinement as the session leader. It keeps the
// log file, relays the save request, and records the exit for the worker,
// which may have restarted meanwhile. Every way it ends records an exit:
// the launcher's report of the command, or the host's fault.
func supervise(path string) int {
	// fd 3 carries the exit to the worker that started this tree, so a full
	// or unwritable disk never hides it from that worker. After a worker
	// restart nobody reads it, and the record file is what the next one reads.
	syscall.CloseOnExec(3)
	exits := os.NewFile(3, "exit")
	var record *os.File
	finish := func(rec exitRecord) int {
		rec.At = time.Now()
		data, _ := json.Marshal(rec)
		exits.Write(append(data, '\n'))
		exits.Close()
		if record != nil {
			if err := writeReserved(record, data); err != nil {
				fmt.Fprintln(os.Stdout, "mycelium runtime: record the exit:", err)
			}
			record.Close()
		}
		return rec.Code
	}
	fault := func(err error) int {
		fmt.Fprintln(os.Stdout, "mycelium runtime:", err) // the attempt's log stream
		fmt.Fprintf(os.Stderr, "mycelium runtime: supervisor setup: %.1024q\n", err.Error())
		return finish(exitRecord{Code: 125, Cause: err.Error(), Fault: faultSuper, DiskFull: errors.Is(err, syscall.ENOSPC)})
	}
	// Nothing of the job runs before the worker has recorded this tree's
	// custody: without it a restarted worker could not adopt or end it.
	worker := bufio.NewReader(os.Stdin)
	line, _ := worker.ReadString('\n')
	if line != goAhead && line != attachAhead {
		return fault(errors.New("the worker ended before it recorded the attempt"))
	}
	p, err := readPlan(path)
	if err != nil {
		return fault(err)
	}
	if p.PreparedOverlays != (line == attachAhead) {
		return fault(errors.New("the worker and supervisor disagree on overlay preparation"))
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
	var log io.Writer = io.Discard
	if p.spoolsLogs() {
		f, err := os.OpenFile(logPath(p.Dirs.Root), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return fault(err)
		}
		defer f.Close()
		log = f
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	statusR, statusW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	launchCommand := "launch"
	if p.Policy.IsolatedBuild {
		launchCommand = "launch-isolated-build"
	}
	argv, err := confineArgv(p, []string{p.Exe, childArg, launchCommand, path})
	if err != nil {
		return fault(err)
	}
	var mounts, leases []*os.File
	if p.PreparedOverlays {
		n := len(p.overlays())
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
	cmd.Dir = p.main().Dir
	cmd.Stdout, cmd.Stderr = outW, outW
	var setupStderr sandboxSetupOutput
	if p.Policy.JobUser != "" {
		// sudo closes extra file descriptors. Its stderr belongs to the
		// launcher. The payload receives its usual combined output stream.
		cmd.Stderr = statusW
	} else {
		cmd.ExtraFiles = append([]*os.File{statusW}, mounts...)
		if p.Policy.IsolatedBuild {
			cmd.Stderr = &setupStderr
			cmd.WaitDelay = time.Second
		}
	}
	ctl, err := cmd.StdinPipe()
	if err != nil {
		return fault(err)
	}
	terms := make(chan os.Signal, 1)
	signal.Notify(terms, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	// Handled, not ignored: an ignored disposition would pass to the job at
	// exec. A write to the worker's stream after it restarts must not end us.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	if p.Nice {
		if err := setBackground(os.Getpid(), true); err != nil {
			return fault(err)
		}
	}
	// A cgroup survives the supervisor. Leave its teardown to the worker,
	// which can reach even members hidden from a process table scan.
	if !p.KernelGroup {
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
		if err := recordJobMonitor(p.Dirs.Root, cmd.Process.Pid); err != nil {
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
		buf := make([]byte, 32<<10)
		for {
			n, err := outR.Read(buf)
			if n > 0 {
				log.Write(buf[:n])
				os.Stdout.Write(buf[:n]) // the worker's stream; gone after a worker restart
			}
			if err != nil {
				return
			}
		}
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
	ready := p.Policy.JobUser == "" && !p.Policy.IsolatedBuild && !p.PreparedOverlays
	lines := bufio.NewScanner(statusR)
	for lines.Scan() {
		var line launchStatus
		switch {
		case json.Unmarshal(lines.Bytes(), &line) != nil:
		case line.Ready && !ready:
			ready = true
			if p.PreparedOverlays {
				if _, err := io.WriteString(exits, attachmentReady); err != nil {
					ctl.Close()
					continue
				}
				if line, _ := worker.ReadString('\n'); line != goAhead {
					ctl.Close()
					continue
				}
			}
			// For a job account, its launcher now has the real UID. For an
			// isolated build, no installer has run before this message.
			io.WriteString(ctl, goAhead)
		case line.Started != nil:
			// The worker reports this moment as the command's start. The exit
			// record carries it too, for a worker that couldn't read this file.
			started = line.Started
			if err := writeFileAtomic(startedPath(p.Dirs.Root), []byte(line.Started.Format(time.RFC3339Nano))); err != nil {
				fmt.Fprintln(os.Stdout, "mycelium runtime: record the command's start:", err)
			}
		default:
			st, ended = line, true
		}
	}
	waitErr := cmd.Wait()
	if !p.KernelGroup {
		var sent deviceSignals
		if p.hasDevice("xpu") {
			sent = make(deviceSignals)
		}
		reapOrphans(sent)
	}
	rec := exitRecord{Started: started}
	if ended {
		rec.Code, rec.Signaled, rec.Cause, rec.Fault = st.Code, st.Signaled, st.Cause, st.Fault
	} else {
		rec.Code, rec.Cause, rec.Fault = exitCode(waitErr), "the confined launcher ended without a status", faultLauncher
		if rec.Code == 0 {
			rec.Code = 125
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

type sandboxSetupOutput []byte

func (b *sandboxSetupOutput) Write(p []byte) (int, error) {
	*b = append(*b, p[:min(len(p), 1024-len(*b))]...)
	return len(p), nil
}

type jobMonitor struct {
	PID   int
	Birth string
}

func recordJobMonitor(root string, pid int) error {
	birth, err := birthOf(pid)
	if err != nil {
		return err
	}
	data, err := json.Marshal(jobMonitor{PID: pid, Birth: birth})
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

// sidecarGrace bounds how long a sidecar may flush after TERM once main has
// exited. Sidecars have no save path, so the grace buys only log output.
const sidecarGrace = 5 * time.Second

// launch runs inside the confinement. Sidecars start in order and must be
// ready before main; one that exits early fails the attempt. "term" on stdin
// asks main to save and exit; EOF means the supervisor is gone, so the
// attempt ends now.
func launch(path string, jobUID, handshake bool) (int, error) {
	p, err := readPlan(path)
	if err != nil {
		return 125, err
	}
	// Handled and dropped (never ignored, which members would inherit).
	// The supervisor sends save requests through stdin.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	input := bufio.NewReader(os.Stdin)
	var status *os.File
	if jobUID {
		status = os.Stderr
		if err := checkDarwinJobIdentity(p); err != nil {
			return 125, err
		}
	} else {
		syscall.CloseOnExec(3) // members must not hold the status pipe open
		status = os.NewFile(3, "status")
	}
	if handshake || p.PreparedOverlays {
		if err := json.NewEncoder(status).Encode(launchStatus{Ready: true}); err != nil {
			return 125, err
		}
		line, _ := input.ReadString('\n')
		if line != goAhead {
			return 125, errors.New("the supervisor ended before launch")
		}
	}
	report := func(st launchStatus) (int, error) {
		data, _ := json.Marshal(st)
		status.Write(append(data, '\n'))
		status.Close()
		return st.Code, nil
	}
	type running struct {
		name string
		cmd  *exec.Cmd
		done chan struct{}
	}
	var started []*running
	start := func(m member) (*running, error) {
		bin, err := lookPath(m.Argv[0], m.Env)
		if err != nil {
			return nil, err
		}
		cmd := &exec.Cmd{Path: bin, Args: m.Argv, Env: m.Env, Dir: m.Dir, Stdout: os.Stdout, Stderr: os.Stdout, SysProcAttr: &syscall.SysProcAttr{Setpgid: true}}
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		r := &running{name: m.Name, cmd: cmd, done: make(chan struct{})}
		go func() { cmd.Wait(); close(r.done) }()
		started = append(started, r)
		return r, nil
	}
	killAll := func() {
		for _, r := range started {
			syscall.Kill(-r.cmd.Process.Pid, syscall.SIGKILL)
		}
	}
	cooperative := p.hasDevice("xpu")
	if cooperative {
		// Keep even double-forked children under the launcher while main
		// and sidecars are alive and may be waiting for them to save.
		if err := track(); err != nil {
			return 125, err
		}
	}
	endAll := func() {
		if !cooperative {
			killAll()
			return
		}
		// Signal the whole tree before waiting for anyone. A member may
		// wait for a detached child or fork while a scan is in flight.
		sent := make(deviceSignals)
		sent.terminateChildren()
		retry := time.NewTicker(capPeriod)
		defer retry.Stop()
		for pending := started; len(pending) > 0; {
			select {
			case <-pending[0].done:
				pending = pending[1:]
			case <-retry.C:
				sent.terminateChildren()
			}
		}
		// All Cmd.Wait calls have finished. Keep signal ownership in
		// this PID namespace until the last saving child has exited.
		reapOrphans(sent)
	}
	eof := make(chan struct{})
	terms := make(chan struct{}, 1)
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
	fail := func(fault, cause string) (int, error) {
		fmt.Fprintln(os.Stdout, "mycelium:", cause)
		endAll()
		return report(launchStatus{Code: 125, Cause: cause, Fault: fault})
	}

	for _, m := range p.Members[:len(p.Members)-1] {
		r, err := start(m)
		if err != nil {
			return fail(faultSidecar, fmt.Sprintf("sidecar %s did not start: %v", m.Name, err))
		}
		if m.Ready != "" {
			if cause := awaitReady(m, r.done, eof, terms); cause != "" {
				return fail(faultSidecar, cause)
			}
		}
	}
	main, err := start(p.main())
	if err != nil {
		return fail(faultCommand, fmt.Sprintf("command did not start: %v", err))
	}
	now := time.Now()
	if data, err := json.Marshal(launchStatus{Started: &now}); err == nil {
		status.Write(append(data, '\n'))
	}
	cause := ""
	sidecarExit := make(chan string, 1)
	for _, r := range started[:len(started)-1] {
		go func(r *running) {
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
wait:
	for {
		select {
		case <-main.done:
			break wait
		case <-terms:
		case c := <-sidecarExit:
			cause = c
			fmt.Fprintln(os.Stdout, "mycelium:", c)
		case <-eof:
			endAll()
			if cooperative {
				return report(launchStatus{Code: 125, Cause: "supervisor gone", Fault: faultLauncher})
			}
			return report(launchStatus{Code: 137, Signaled: true, Cause: "supervisor gone"})
		}
		if cooperative {
			// Stop together. A sidecar exiting during the stop is expected.
			break wait
		}
		syscall.Kill(-main.cmd.Process.Pid, syscall.SIGTERM)
	}
	if cooperative {
		endAll()
	} else {
		for _, r := range started[:len(started)-1] {
			syscall.Kill(-r.cmd.Process.Pid, syscall.SIGTERM)
		}
		deadline := time.NewTimer(sidecarGrace)
		defer deadline.Stop()
	drain:
		for _, r := range started[:len(started)-1] {
			select {
			case <-r.done:
			case <-deadline.C:
				break drain
			}
		}
		killAll()
	}
	st := launchStatus{Code: exitCode(main.cmd.ProcessState), Cause: cause}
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
// sidecar exits, the supervisor goes, or the authored timeout passes.
func awaitReady(m member, exited, eof <-chan struct{}, terms <-chan struct{}) string {
	client := &http.Client{Timeout: time.Second}
	deadline := time.After(m.ReadyTimeout)
	for {
		resp, err := client.Get(m.Ready)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return ""
			}
		}
		select {
		case <-exited:
			return "sidecar " + m.Name + " exited before it was ready"
		case <-eof:
			return "supervisor gone"
		case <-terms:
			return "attempt stopped before its sidecars were ready"
		case <-deadline:
			return fmt.Sprintf("sidecar %s not ready within %s", m.Name, m.ReadyTimeout)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// lookPath resolves a command with the member's own PATH.
func lookPath(name string, env []string) (string, error) {
	if strings.Contains(name, "/") {
		return name, nil
	}
	for _, kv := range env {
		if dirs, ok := strings.CutPrefix(kv, "PATH="); ok {
			for _, dir := range filepath.SplitList(dirs) {
				path := filepath.Join(dir, name)
				if info, err := os.Stat(path); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
					return path, nil
				}
			}
		}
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
