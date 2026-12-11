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
	"sync"
	"syscall"
	"time"
)

// childArg marks a re-execution of this binary as an attempt's supervisor,
// confiner or launcher.
const childArg = "__myce_runtime"

// goAhead is what Start writes to the supervisor once custody is recorded.
const goAhead = "go\n"

const supervisorReady = 'R'
const exitRecorded = "recorded\n"

// RunChild runs this process as an attempt child when it was started as
// one, and never returns in that case. Every binary that uses the runner
// (myce, and test binaries through TestMain) calls it first in main.
func RunChild() {
	if len(os.Args) < 4 || os.Args[1] != childArg {
		return
	}
	var err error
	code := 0
	switch os.Args[2] {
	case "supervise":
		code = supervise(os.Args[3])
	case "launch":
		code, err = launch(os.Args[3], false)
	case "launch-under-job-uid":
		code, err = launch(os.Args[3], true)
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
		err = mountEnvironment(os.Args[3:])
	default:
		err = fmt.Errorf("unknown runtime child %q", os.Args[2])
	}
	if err != nil {
		fmt.Fprintln(os.Stdout, "mycelium runtime:", err) // the attempt's log stream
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
// JSON line each: the moment main began (Started), then the attempt's exit
// evidence, before the launcher drains the remaining sidecars.
type launchStatus struct {
	Ready              bool       `json:"ready,omitempty"`
	Started            *time.Time `json:"started,omitempty"`
	Code               int        `json:"code"`
	Signaled           bool       `json:"signaled,omitempty"`
	Killed             bool       `json:"killed,omitempty"`
	Cause              string     `json:"cause,omitempty"` // private text; the log has it too
	Fault              string     `json:"fault,omitempty"` // public code when Mycelium, not the command, ended the attempt
	At                 time.Time  `json:"at,omitzero"`
	CommandExitAt      time.Time  `json:"command_exit_at,omitzero"`
	StoppedBeforeStart bool       `json:"stopped_before_start,omitempty"`
}

// Public faults (contract.Exit.Cause).
const (
	faultSidecar  = "sidecar_failed"      // a sidecar didn't start, wasn't ready, or exited first: the job's
	faultCommand  = "command_not_started" // the main command couldn't be executed: the job's
	faultLauncher = "launcher_failed"     // the confined launcher ended without a status: the host's
	faultSuper    = "supervisor_failed"   // the supervisor could not set the attempt up: the host's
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
	terms := make(chan os.Signal, 1)
	signal.Notify(terms, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	// A worker can restart while this tree is live. Losing its pipe does
	// not end the supervisor or propagate an ignored signal to the payload.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
	if _, err := exits.Write([]byte{supervisorReady}); err != nil {
		return 125
	}
	var record *os.File
	recorded := false
	finish := func(rec exitRecord) int {
		if recorded {
			return rec.Code
		}
		recorded = true
		if rec.At.IsZero() {
			rec.At = time.Now()
		}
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
		return finish(exitRecord{Code: 125, Cause: err.Error(), Fault: faultSuper})
	}
	// Nothing of the job runs before the worker has recorded this tree's
	// custody: without it a restarted worker could not adopt or end it.
	line, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	if line != goAhead {
		return fault(errors.New("the worker ended before it recorded the attempt"))
	}
	p, err := readPlan(path)
	if err != nil {
		return fault(err)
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
	log, err := os.OpenFile(logPath(p.Dirs.Root), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fault(err)
	}
	defer log.Close()
	outR, outW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	statusR, statusW, err := os.Pipe()
	if err != nil {
		return fault(err)
	}
	argv, err := confineArgv(p, []string{p.Exe, childArg, "launch", path})
	if err != nil {
		return fault(err)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = []string{} // members get theirs from the plan, inside the confinement
	cmd.Dir = p.main().Dir
	cmd.Stdout, cmd.Stderr = outW, outW
	if p.Policy.JobUser != "" {
		// sudo closes extra file descriptors. Its stderr belongs to the
		// launcher. The payload receives its usual combined output stream.
		cmd.Stderr = statusW
	} else {
		cmd.ExtraFiles = []*os.File{statusW}
	}
	ctl, err := cmd.StdinPipe()
	if err != nil {
		return fault(err)
	}
	if p.Nice {
		if err := setBackground(os.Getpid(), true); err != nil {
			return fault(err)
		}
	}
	track(p)
	if err := cmd.Start(); err != nil {
		return fault(err)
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
	var rec exitRecord
	ended := false
	ready := p.Policy.JobUser == ""
	lines := bufio.NewScanner(statusR)
	for lines.Scan() {
		var line launchStatus
		switch {
		case json.Unmarshal(lines.Bytes(), &line) != nil:
		case line.Ready && !ready:
			ready = true
			// Release work only after the launcher has its real job UID.
			// If the supervisor died earlier, EOF prevents a late sudo
			// child from starting work after cleanup.
			io.WriteString(ctl, goAhead)
		case line.Started != nil:
			// The worker reports this moment as the command's start. The exit
			// record carries it too, for a worker that couldn't read this file.
			rec.Started = line.Started
			if err := writeFileAtomic(startedPath(p.Dirs.Root), []byte(line.Started.Format(time.RFC3339Nano))); err != nil {
				fmt.Fprintln(os.Stdout, "mycelium runtime: record the command's start:", err)
			}
		case !ended:
			ended = true
			rec.Code, rec.Signaled, rec.Cause, rec.Fault = line.Code, line.Signaled, line.Cause, line.Fault
			rec.At = line.At
			rec.CommandExitAt, rec.Killed, rec.StoppedBeforeStart = line.CommandExitAt, line.Killed, line.StoppedBeforeStart
			finish(rec)
			io.WriteString(ctl, exitRecorded)
		}
	}
	waitErr := cmd.Wait()
	if !ended {
		rec.Code, rec.Cause, rec.Fault = exitCode(waitErr), "the confined launcher ended without a status", faultLauncher
		if cmd.ProcessState != nil {
			if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				rec.Signaled, rec.Killed = true, ws.Signal() == syscall.SIGKILL
			}
		}
		if rec.Code == 0 {
			rec.Code = 125
		}
	}
	// Output still buffered from main reaches the log; a holder that escaped
	// the launcher cannot keep the record from being written.
	outR.SetReadDeadline(time.Now().Add(time.Second))
	<-copied
	return finish(rec)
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
func launch(path string, jobUID bool) (int, error) {
	p, err := readPlan(path)
	if err != nil {
		return 125, err
	}
	// Handled and dropped (never ignored, which members would inherit): only
	// main receives the save request, and only through stdin.
	signal.Notify(make(chan os.Signal, 1), syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
	input := bufio.NewReader(os.Stdin)
	var status *os.File
	if jobUID {
		status = os.Stderr
		if err := checkDarwinJobIdentity(p); err != nil {
			return 125, err
		}
		if err := json.NewEncoder(status).Encode(launchStatus{Ready: true}); err != nil {
			return 125, err
		}
	} else {
		syscall.CloseOnExec(3) // members must not hold the status pipe open
		status = os.NewFile(3, "status")
	}
	stopBeforeGo := false
	if jobUID {
		line, _ := input.ReadString('\n')
		switch line {
		case goAhead:
		case "term\n":
			stopBeforeGo = true
		default:
			return 125, errors.New("plain job supervisor ended before launch")
		}
	}
	eof := make(chan struct{})
	terms := make(chan struct{}, 1)
	recorded := make(chan struct{}, 1)
	go func() {
		sc := bufio.NewScanner(input)
		for sc.Scan() {
			switch sc.Text() + "\n" {
			case "term\n":
				select {
				case terms <- struct{}{}:
				default:
				}
			case exitRecorded:
				select {
				case recorded <- struct{}{}:
				default:
				}
			}
		}
		close(eof)
	}()
	reported := false
	report := func(st launchStatus) {
		if reported {
			return
		}
		reported = true
		if err := json.NewEncoder(status).Encode(st); err == nil {
			// Cleanup can itself be killed. Preserve the result outside
			// the launcher before asking the remaining processes to exit.
			select {
			case <-recorded:
			case <-eof:
			}
		}
		status.Close()
	}
	if stopBeforeGo {
		report(launchStatus{Code: 143, At: time.Now(), StoppedBeforeStart: true})
		return 143, nil
	}
	type running struct {
		name     string
		cmd      *exec.Cmd
		done     chan struct{}
		exitedAt time.Time
	}
	var started []*running
	sidecarDone := make(chan struct{})
	var sidecarOnce sync.Once
	firstSidecarExit := func() *running {
		var first *running
		for _, r := range started {
			select {
			case <-r.done:
				if first == nil || r.exitedAt.Before(first.exitedAt) {
					first = r
				}
			default:
			}
		}
		return first
	}
	stopped := errors.New("stop received before payload start")
	sidecarFailed := errors.New("sidecar exited before payload start")
	start := func(m member, sidecar bool) (*running, error) {
		bin, lookupErr := lookPath(m.Argv[0], m.Env)
		cmd := &exec.Cmd{Path: bin, Args: m.Argv, Env: m.Env, Dir: m.Dir, Stdout: os.Stdout, Stderr: os.Stdout, SysProcAttr: &syscall.SysProcAttr{Setpgid: true}}
		err := p.withLaunchLock(os.O_RDONLY, func(gate *os.File) error {
			if firstSidecarExit() != nil {
				return sidecarFailed
			}
			select {
			case <-terms:
				return stopped
			case <-eof:
				return errors.New("supervisor gone before payload start")
			default:
			}
			var order [1]byte
			if _, err := gate.ReadAt(order[:], 0); err != nil {
				return err
			}
			if order[0] == launchCancelled {
				return stopped
			}
			if lookupErr != nil {
				return lookupErr
			}
			return cmd.Start()
		})
		if err != nil {
			return nil, err
		}
		r := &running{name: m.Name, cmd: cmd, done: make(chan struct{})}
		go func() {
			cmd.Wait()
			r.exitedAt = time.Now()
			close(r.done)
			if sidecar {
				sidecarOnce.Do(func() { close(sidecarDone) })
			}
		}()
		started = append(started, r)
		return r, nil
	}
	stopAll := func(sig syscall.Signal) {
		for _, r := range started {
			syscall.Kill(-r.cmd.Process.Pid, sig)
		}
	}
	cooperative := p.hasDevice("xpu")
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
	fail := func(fault, cause string, at time.Time) (int, error) {
		report(launchStatus{Code: 125, Cause: cause, Fault: fault, At: at})
		fmt.Fprintln(os.Stdout, "mycelium:", cause)
		endAll()
		return 125, nil
	}
	beforeStart := func(err error, fault, cause string) (int, error) {
		if r := firstSidecarExit(); r != nil {
			return fail(faultSidecar, "sidecar "+r.name+" exited before the command", r.exitedAt)
		}
		if err == stopped {
			report(launchStatus{Code: 143, At: time.Now(), StoppedBeforeStart: true})
			stopAll(syscall.SIGTERM)
			waitAll()
			return 143, nil
		}
		return fail(fault, cause, time.Now())
	}
	for _, m := range p.Members[:len(p.Members)-1] {
		if _, err := start(m, true); err != nil {
			return beforeStart(err, faultSidecar, fmt.Sprintf("sidecar %s did not start: %v", m.Name, err))
		}
		if m.Ready != "" {
			cause, stop := awaitReady(m, sidecarDone, eof, terms)
			if stop {
				return beforeStart(stopped, "", "")
			}
			if cause != "" {
				return beforeStart(nil, faultSidecar, cause)
			}
		}
	}
	main, err := start(p.main(), false)
	if err != nil {
		return beforeStart(err, faultCommand, fmt.Sprintf("command did not start: %v", err))
	}
	now := time.Now()
	if data, err := json.Marshal(launchStatus{Started: &now}); err == nil {
		status.Write(append(data, '\n'))
	}
	cause := ""
	sidecarExit := make(chan *running, len(started)-1)
	var sidecarStop, faultAt time.Time
	observeSidecar := func(r *running) bool {
		if !sidecarStop.IsZero() && !r.exitedAt.Before(sidecarStop) || !faultAt.IsZero() && !r.exitedAt.Before(faultAt) {
			return false
		}
		cause, faultAt = "sidecar "+r.name+" exited before the command", r.exitedAt
		return true
	}
	for _, r := range started[:len(started)-1] {
		go func(r *running) {
			select {
			case <-r.done:
				sidecarExit <- r
			case <-main.done:
			}
		}(r)
	}
	code := 125
	for waiting := true; waiting; {
		select {
		case <-main.done:
			waiting = false
		case <-terms:
			if cooperative {
				if sidecarStop.IsZero() {
					sidecarStop = time.Now()
				}
				stopAll(syscall.SIGTERM)
			} else {
				syscall.Kill(-main.cmd.Process.Pid, syscall.SIGTERM)
			}
		case r := <-sidecarExit:
			if !reported && observeSidecar(r) {
				// Persist the sidecar fault before signalling main so later
				// escalation of an unresponsive main cannot erase it.
				report(launchStatus{Code: 125, Cause: cause, Fault: faultSidecar, At: faultAt})
				fmt.Fprintln(os.Stdout, "mycelium:", cause)
				syscall.Kill(-main.cmd.Process.Pid, syscall.SIGTERM)
			}
		case <-eof:
			endAll()
			return 125, nil
		}
	}
	if !reported {
		for _, r := range started[:len(started)-1] {
			select {
			case <-r.done:
				if r.exitedAt.Before(main.exitedAt) {
					observeSidecar(r)
				}
			default:
			}
		}
		st := launchStatus{Code: exitCode(main.cmd.ProcessState), Cause: cause, At: main.exitedAt, CommandExitAt: main.exitedAt}
		if cause != "" {
			st.Fault, st.At = faultSidecar, faultAt
		}
		if ws, ok := main.cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			st.Code, st.Signaled = 128+int(ws.Signal()), true
			st.Killed = ws.Signal() == syscall.SIGKILL
		}
		if cause != "" && st.Code == 0 {
			st.Code = 125
		}
		code = st.Code
		report(st)
		if cause != "" {
			fmt.Fprintln(os.Stdout, "mycelium:", cause)
		}
	}
	for _, r := range started[:len(started)-1] {
		syscall.Kill(-r.cmd.Process.Pid, syscall.SIGTERM)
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
				break drain
			}
		}
		stopAll(syscall.SIGKILL)
	}
	return code, nil
}

// awaitReady polls a sidecar's readiness URL until it answers 2xx, the
// sidecar exits, the supervisor goes, or the authored timeout passes.
func awaitReady(m member, exited, eof <-chan struct{}, terms <-chan struct{}) (cause string, stopped bool) {
	client := &http.Client{Timeout: time.Second}
	deadline := time.After(m.ReadyTimeout)
	exitedEarly := "sidecar " + m.Name + " exited before it was ready"
	for {
		resp, err := client.Get(m.Ready)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return "", false
			}
		}
		select {
		case <-exited:
			return exitedEarly, false
		case <-eof:
			return "supervisor gone", false
		case <-terms:
			select {
			case <-exited:
				return exitedEarly, false
			default:
				return "", true
			}
		case <-deadline:
			return fmt.Sprintf("sidecar %s not ready within %s", m.Name, m.ReadyTimeout), false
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
