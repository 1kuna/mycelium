//go:build darwin || linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// host is one platform's runner: how attempts are grouped and confined.
type host interface {
	admit(p *plan) error // refuse what this host can't enforce; names the enforcer
	protectsPublicImages() bool
	renumbers(sandbox bool) bool
	newGroup(p *plan) (group, *syscall.SysProcAttr, error)
	openGroup(c contract.Custody, p *plan, adopting bool) (group, error)
	devices(p *plan, pids []int, cuda computeMemory) (map[string]uint64, error) // device memory per Device.ID
}

// group controls one launch, including descendants that leave its session.
type group interface {
	id() string
	started(leader int, birth string)
	members() ([]int, error)
	freeze() error
	thaw(background bool) error
	kill() error                      // success proves no member remains
	memory() (uint64, float64, error) // RAM footprint by the counting rule, CPU seconds
	peak() uint64                     // the kernel's high-water of the tree's RAM charge; 0 where it keeps none
	contained() bool                  // the kernel enforces the attempt's memory cap
	oomKilled() (killed, atLimit bool)
	close()
}

// exitRecord is what the supervisor records when the attempt ends: sent to
// the worker that started the tree and atomically published for an adopter.
type exitRecord struct {
	Drained  string     `json:"drained,omitempty"`
	Pending  bool       `json:"pending,omitempty"`
	Code     int        `json:"code"`
	Signaled bool       `json:"signaled,omitempty"`
	DiskFull bool       `json:"disk_full,omitempty"`
	Resource string     `json:"resource,omitempty"`
	Cause    string     `json:"cause,omitempty"`
	Fault    string     `json:"fault,omitempty"`
	Started  *time.Time `json:"started,omitempty"` // when main began, if it did
	At       time.Time  `json:"at"`
}

// cause is the public cause of a fault the supervisor recorded.
func (r exitRecord) cause() *contract.Cause {
	if r.DiskFull {
		r.Resource = contract.CauseDiskHeadroom
	}
	if cause := launchCause(r.Resource); cause != nil {
		return cause
	}
	switch r.Fault {
	case faultSidecar:
		return &contract.Cause{Operation: "sidecar", Class: "job", Code: r.Fault}
	case faultCommand:
		return &contract.Cause{Operation: "launch", Class: "job", Code: r.Fault}
	case faultLauncher, faultSuper:
		return &contract.Cause{Operation: "launch", Class: "host", Code: r.Fault}
	}
	return nil
}

type process struct {
	host   host
	plan   *plan
	g      group
	leader int
	birth  string

	exits    io.ReadCloser // the supervisor's exit channel; nil for an adopted tree
	finished chan struct{}
	gone     chan struct{} // the tree is gone; the log file is complete
	drained  chan struct{} // an adopted tree's log tail has written all of it; nil without one
	exit     contract.Exit

	mu          sync.Mutex
	high        map[string]uint64
	clean       bool
	cleanupErr  error
	controlErr  error
	proofErr    error
	membersErr  error
	controlMu   sync.Mutex
	thawPending *bool        // background setting to restore before cooperative termination
	retry       func() error // serialized with newer requests, superseded on escalation
	receipt     bool         // watch observed the matching subreaper receipt on the live stream or disk
	capRAM      uint64       // the reading that crossed the cap
	started     time.Time
}

func newProcess(h host, p *plan, g group, leader int, birth string) *process {
	return &process{
		host: h, plan: p, g: g, leader: leader, birth: birth,
		finished: make(chan struct{}), gone: make(chan struct{}),
		high: map[string]uint64{}, clean: true,
	}
}

func (p *process) Ref() contract.AttemptRef { return p.plan.Ref }

func (p *process) Custody() contract.Custody {
	return contract.Custody{Ref: p.plan.Ref, Leader: p.leader, Birth: p.birth, Group: p.g.id(), Dirs: p.plan.Dirs}
}

// LiveTree verifies the supervisor identity for this exact process group.
func (p *process) LiveTree() bool {
	if p.birth == "" {
		return false
	}
	live, err := leaderAlive(p.g, p.leader, p.birth)
	p.mu.Lock()
	p.proofErr = err
	p.mu.Unlock()
	return err == nil && live && p.CustodyIssue() == ""
}

// Done delivers the exit to every caller once the whole tree is gone.
func (p *process) Done() <-chan contract.Exit {
	ch := make(chan contract.Exit, 1)
	go func() {
		<-p.finished
		ch <- p.exit
	}()
	return ch
}

// Terminate asks the attempt to save and exit: the supervisor relays it to
// the main command, and the sidecars stop after main exits.
func (p *process) Terminate() error {
	return p.control(func() error {
		if p.thawPending != nil {
			if err := p.thaw(*p.thawPending); err != nil {
				return err
			}
		}
		return signalLeader(p)
	})
}

// Retain a failed command even when the worker has already committed the
// stop. Never replay an old TERM after a kill, or a freeze after a thaw.
func (p *process) control(fn func() error) error {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()
	retrying := p.retry != nil
	err := p.apply(fn)
	if err != nil && !retrying {
		go p.retryControl()
	}
	return err
}

func (p *process) apply(fn func() error) error {
	select {
	case <-p.gone:
		return nil
	default:
	}
	err := custodyError(fn())
	p.mu.Lock()
	p.controlErr = err
	p.mu.Unlock()
	p.retry = nil
	if err != nil {
		p.retry = fn
	}
	return err
}

func (p *process) retryControl() {
	for {
		select {
		case <-p.gone:
			return
		case <-time.After(capPeriod):
		}
		p.controlMu.Lock()
		done := p.retry == nil || p.apply(p.retry) == nil
		p.controlMu.Unlock()
		if done {
			return
		}
	}
}

// CustodyIssue deliberately exports only a bounded cause, never an OS
// diagnostic, a process identity or a local path.
func (p *process) CustodyIssue() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case errors.Is(p.proofErr, errLegacyOwnership) || errors.Is(p.controlErr, errLegacyOwnership) || errors.Is(p.cleanupErr, errLegacyOwnership):
		return contract.CustodyLegacyUnverified
	case errors.Is(p.cleanupErr, errMissingDrain) || errors.Is(p.proofErr, errMissingDrain):
		return contract.CustodySupervisorLost
	case p.cleanupErr != nil:
		return contract.CustodyCleanupFailed
	case p.controlErr != nil:
		return contract.CustodyControlFailed
	case p.proofErr != nil || p.membersErr != nil:
		return contract.CustodyProofFailed
	}
	return ""
}

// Started is when the main command began, as the supervisor recorded it
// from the launcher: after every sidecar was ready, not when the tree was.
func (p *process) Started() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started.IsZero() {
		data, err := os.ReadFile(startedPath(p.plan.Dirs.Root))
		if err != nil {
			return time.Time{}, false
		}
		t, err := time.Parse(time.RFC3339Nano, string(data))
		if err != nil {
			return time.Time{}, false
		}
		p.started = t
	}
	return p.started, true
}

func (p *process) Kill() error {
	if p.plan.hasDevice("xpu") {
		return p.Terminate()
	}
	return p.control(p.g.kill)
}

func (p *process) Freeze() error {
	return p.control(func() error {
		p.thawPending = nil
		return p.g.freeze()
	})
}

func (p *process) Thaw(background bool) error {
	return p.control(func() error { return p.thaw(background) })
}

func (p *process) thaw(background bool) error {
	err := p.g.thaw(background)
	p.thawPending = nil
	if err != nil {
		p.thawPending = &background
	}
	return err
}

// Reading is the attempt's footprint by memory v2's counting rule: RAM as
// the platform counts it, plus device memory per discrete card, or added to
// RAM on a unified device.
func (p *process) Reading() (contract.AttemptReading, error) {
	var cuda computeMemory
	if p.plan.readsCUDAProcesses() {
		cuda = readComputeMemory(context.Background())
	}
	return p.reading(cuda)
}

// Readings shares one device query across the real processes in a sample.
func Readings(ctx context.Context, attempts []contract.Process) []contract.AttemptReading {
	var cuda computeMemory
	for _, attempt := range attempts {
		if p, ok := attempt.(*process); ok && p.plan.readsCUDAProcesses() {
			cuda = readComputeMemory(ctx)
			break
		}
	}
	var readings []contract.AttemptReading
	for _, attempt := range attempts {
		var r contract.AttemptReading
		var err error
		if p, ok := attempt.(*process); ok {
			r, err = p.reading(cuda)
		} else {
			r, err = attempt.Reading()
		}
		if r.Ref == (contract.AttemptRef{}) {
			r.Ref = attempt.Ref()
		}
		r.Incomplete = err != nil
		r.Clean = r.Clean && !r.Incomplete
		readings = append(readings, r)
	}
	return readings
}

func (p *process) reading(cuda computeMemory) (contract.AttemptReading, error) {
	ram, cpu, err := p.g.memory()
	foot := map[string]uint64{"ram": ram}
	pids, perr := p.g.members()
	var dev map[string]uint64
	var derr error
	if perr == nil {
		dev, derr = p.host.devices(p.plan, pids, cuda)
	}
	for _, d := range p.plan.Devices {
		if d.Guest {
			continue
		}
		if d.Unified {
			foot["ram"] += dev[d.ID]
		} else {
			foot[d.ID] = dev[d.ID]
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.membersErr = perr
	if p.controlErr != nil {
		err = p.controlErr
	}
	if p.cleanupErr != nil {
		err = p.cleanupErr
	}
	complete := err == nil && perr == nil && derr == nil
	p.clean = p.clean && complete
	high := map[string]uint64{}
	if complete {
		for k, v := range foot {
			p.high[k] = max(p.high[k], v)
			high[k] = p.high[k]
		}
	}
	r := contract.AttemptReading{Ref: p.plan.Ref, Footprint: foot, HighWater: high, CPUSeconds: cpu, Clean: p.clean}
	if err == nil {
		err = perr
	}
	if err == nil {
		err = derr
	}
	return r, err
}

// tail follows the supervisor's log file into logs from offset from, for an
// adopted tree whose output stream ended with the previous worker: the
// file holds every byte the tree printed, the stream's bytes and those
// printed while no worker read it. It stops once the tree is gone and the
// file is drained; Done waits for that.
func (p *process) tail(logs io.Writer, from int64) {
	f, err := p.openLog()
	if err != nil {
		return
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return
	}
	buf := make([]byte, 32<<10)
	for {
		n, err := f.Read(buf)
		if n > 0 {
			logs.Write(buf[:n])
			continue
		}
		if err != nil && err != io.EOF {
			return
		}
		select {
		case <-p.gone:
			io.Copy(logs, f)
			return
		case <-time.After(capPeriod):
		}
	}
}

// openLog opens the supervisor's log file, waiting while it does not exist
// yet: a replacement worker can adopt the tree after the go-ahead and before
// the supervisor creates the file. A tree that ends without one printed
// nothing.
func (p *process) openLog() (*os.File, error) {
	for {
		f, err := os.Open(logPath(p.plan.Dirs.Root))
		if !errors.Is(err, fs.ErrNotExist) {
			return f, err
		}
		select {
		case <-p.gone:
			return os.Open(logPath(p.plan.Dirs.Root)) // it may have created it last
		case <-time.After(capPeriod):
		}
	}
}

// relay copies the supervisor's output (the attempt's log stream) to logs.
// It reads to the end whatever logs does with it: a log writer that fails
// (a full disk under the spool) must not stall the supervisor's stream, and
// with it the job's own output, until the job is killed for it.
func relay(out io.Reader, logs io.Writer) {
	buf := make([]byte, 32<<10)
	for {
		n, err := out.Read(buf)
		if n > 0 && logs != nil {
			logs.Write(buf[:n])
		}
		if err != nil {
			return
		}
	}
}

func custodyError(err error) error {
	if err == nil {
		return nil
	}
	var typed *contract.CauseError
	if errors.As(err, &typed) && typed.Cause.Code == contract.CauseCustodyUnresolved {
		return err
	}
	cause := contract.Cause{Operation: "cleanup", Class: "host", Code: contract.CauseCustodyUnresolved}
	if errors.Is(err, errLegacyOwnership) {
		cause.DetailCode = contract.CustodyLegacyUnverified
	} else if errors.Is(err, errMissingDrain) {
		cause.DetailCode = contract.CustodySupervisorLost
	} else if errors.Is(err, errMissingLeaf) {
		cause.DetailCode = contract.CustodyContainmentLost
	}
	return &contract.CauseError{
		Cause: cause,
		Err:   err,
	}
}

var errLegacyOwnership = errors.New("legacy custody lacks a launch identity")
var errMissingLeaf = errors.New("recorded cgroup missing or replaced without proof of exit")
var errMissingDrain = errors.New("supervisor lost before recording child drain")

func releaseHandle(g group) {
	if h, ok := g.(interface{ releaseHandle() }); ok {
		h.releaseHandle()
	}
}

// Leave Done open and the custody record intact until cleanup is proven.
// Reading exposes the failure to the worker while it retains the attempt.
func (p *process) retain(err error) {
	p.mu.Lock()
	p.cleanupErr = custodyError(err)
	p.mu.Unlock()
	fmt.Fprintln(os.Stderr, "mycelium runtime: custody unresolved:", err)
}

// watch waits for the supervisor, then removes whatever remains of the tree
// and reports the exit.
func (p *process) watch(wait func() error) {
	// Only a released or adopted supervisor has a watcher to end sampling.
	// A failed custody write must leave neither a payload nor a cap monitor.
	if p.plan.MemoryLimit > 0 && !p.g.contained() {
		go p.enforceCap()
	}
	var exited *exec.ExitError
	if err := wait(); err != nil && !errors.As(err, &exited) {
		p.retain(err)
		// Cmd.Wait cannot run twice. Retry the independent identity wait.
		for waitExit(p.leader, p.birth) != nil {
			time.Sleep(capPeriod)
		}
	}
	exit := p.recordedExit()
	cleanup := p.g.kill
	_, reaper := p.g.(interface{ receipt() error })
	switch {
	case reaper:
		cleanup = func() error {
			if p.receipt {
				return nil
			}
			return checkSession(p.g)
		}
	case p.plan.hasDevice("xpu"):
		sent := deviceStops{}
		defer sent.close()
		cleanup = func() error { return waitForDeviceExit(p.g, sent) }
	}
	if err := cleanup(); err != nil {
		p.retain(err)
		for delay := capPeriod; err != nil; delay = min(2*delay, 5*time.Second) {
			time.Sleep(delay)
			err = cleanup()
		}
	}
	if exit.Cause != nil && exit.Cause.Code == contract.CauseExitUnknown && p.exits == nil {
		// A retry may have obtained the previously unreadable receipt.
		exit = p.recordedExit()
	}
	killed, atLimit := p.g.oomKilled()
	p.mu.Lock()
	p.cleanupErr, p.controlErr, p.proofErr, p.membersErr = nil, nil, nil, nil
	exit.OOM = p.capRAM > 0 || killed
	exit.MemoryLimitHit = p.capRAM > 0 || atLimit && p.plan.MemoryLimit > 0
	// Read before the group goes: an allocation and a kernel kill between
	// two samples leave no reading of the peak but this one.
	exit.RAMPeak = max(p.capRAM, p.g.peak())
	p.mu.Unlock()
	if exit.At.IsZero() {
		exit.At = time.Now()
	}
	p.controlMu.Lock()
	close(p.gone)
	p.g.close()
	p.controlMu.Unlock()
	p.exit = exit
	if p.drained != nil {
		<-p.drained
	}
	close(p.finished)
}

// Give every XPU descendant SIGTERM before waiting. A parent may need
// its children to finish before it can save and exit.
func waitForDeviceExit(g group, sent deviceStops) error {
	for {
		pids, err := g.members()
		if err != nil {
			return custodyError(err)
		}
		for _, pid := range pids {
			if pid == os.Getpid() {
				return custodyError(errors.New("worker appeared in attempt membership"))
			}
			if err := sent.terminate(g, pid); err != nil {
				return custodyError(err)
			}
		}
		if len(pids) == 0 {
			return nil
		}
		time.Sleep(capPeriod)
	}
}

// A PID read from cgroup.procs can be reused before the first birth
// lookup. Prove membership again with the delivery identity pinned.
func stillMember(g group, pid int) (bool, error) {
	pids, err := g.members()
	return slices.Contains(pids, pid), err
}

// recordedExit is the exit the supervisor recorded: sent on its exit channel
// to the worker that started the tree, or written in its record file for
// one that adopted it. An exit neither holds was lost by Mycelium, not the
// command: it is the host's fault, never a guessed failure of the job.
func (p *process) recordedExit() contract.Exit {
	var sources [][]byte
	if p.exits != nil {
		data, _ := io.ReadAll(io.LimitReader(p.exits, 1<<20))
		p.exits.Close()
		sources = append(sources, data)
	}
	if data, err := os.ReadFile(exitPath(p.plan.Dirs.Root)); err == nil {
		sources = append(sources, data)
	}
	for _, data := range sources {
		var rec exitRecord
		if json.Unmarshal(data, &rec) != nil || rec.Pending {
			continue
		}
		if p.plan.Reaper != "" {
			if rec.Drained != p.plan.Reaper || rec.At.IsZero() {
				continue
			}
			p.receipt = true
		}
		// Keep the diagnostic on the worker. Passing the worker's stderr
		// to a long-lived supervisor could hold its pipe across a restart.
		if !p.plan.Policy.IsolatedBuild && rec.Fault != "" && rec.Cause != "" {
			fmt.Fprintf(os.Stderr, "mycelium runtime: %.64q: %.1024q\n", rec.Fault, rec.Cause)
		}
		if rec.Started != nil {
			p.mu.Lock()
			if p.started.IsZero() {
				p.started = *rec.Started
			}
			p.mu.Unlock()
		}
		return contract.Exit{Code: rec.Code, Signaled: rec.Signaled, DiskFull: rec.DiskFull, Cause: rec.cause(), At: rec.At}
	}
	return contract.Exit{Code: -1, Signaled: true, Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown}}
}

// capPeriod is memory v2's attempt sampling cadence (the worker's measured
// 200 ms RAM sampler); it bounds overshoot to the growth rate times it.
const capPeriod = contract.MemoryPeriod

// enforceCap kills an attempt over its opt-in cap where the kernel does not
// contain the pool, and reports it as a memory kill.
func (p *process) enforceCap() {
	for {
		select {
		case <-p.finished:
			return
		case <-time.After(capPeriod):
		}
		ram, _, err := p.g.memory()
		if err == nil && ram > p.plan.MemoryLimit {
			p.mu.Lock()
			p.capRAM = ram
			p.mu.Unlock()
			_ = p.Kill() // control retains and retries any failure
			return
		}
	}
}

// ManagedPIDs identifies the live processes to exclude from owner memory
// advice. An incomplete membership read makes attribution unavailable.
func ManagedPIDs(attempts []contract.Process) (map[int]bool, bool) {
	excluded := map[int]bool{}
	for _, attempt := range attempts {
		p, ok := attempt.(*process)
		if !ok {
			return nil, false
		}
		pids, err := p.g.members()
		if err != nil {
			return nil, false
		}
		excluded[p.leader] = true
		for _, pid := range pids {
			excluded[pid] = true
		}
	}
	return excluded, true
}

func processUsage(pids []int, usage map[int]float64, gone *float64) (uint64, float64, error) {
	var total uint64
	var failed error
	seen := map[int]bool{}
	for _, pid := range pids {
		bytes, cpu, err := procUsage(pid)
		if err != nil {
			if err != syscall.ESRCH && failed == nil {
				failed = err
			}
			continue
		}
		total += bytes
		usage[pid] = max(usage[pid], cpu)
		seen[pid] = true
	}
	var cpu float64
	for pid, c := range usage {
		if seen[pid] {
			cpu += c
		} else {
			*gone += c
			delete(usage, pid)
		}
	}
	return total, cpu + *gone, failed
}
