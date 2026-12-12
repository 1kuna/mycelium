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
	openGroup(c contract.Custody, p *plan) (group, error)
	devices(p *plan, pids []int, cuda computeMemory) (map[string]uint64, error) // device memory per Device.ID
}

// group is an attempt's whole tree: a cgroup, or a session plus every
// descendant seen in it.
type group interface {
	id() string
	started(leader int)
	members() ([]int, error)
	freeze() error
	thaw(background bool) error
	kill() error                      // exact: returns once no member remains
	memory() (uint64, float64, error) // RAM footprint by the counting rule, CPU seconds
	peak() uint64                     // the kernel's high-water of the tree's RAM charge; 0 where it keeps none
	contained() bool                  // the kernel enforces the attempt's memory cap
	oomKilled() (killed, atLimit bool)
	close()
}

// exitRecord is what the supervisor records when the attempt ends: sent to
// the worker that started the tree, and written over the record file it
// reserved (pending until then) for one that adopts it.
type exitRecord struct {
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

func (r exitRecord) headroom() *contract.Cause {
	if r.DiskFull {
		r.Resource = contract.CauseDiskHeadroom
	}
	return contract.Cause{Operation: "launch", Class: "host", Code: r.Resource}.Headroom(nil)
}

// cause is the public cause of a fault the supervisor recorded.
func (r exitRecord) cause() *contract.Cause {
	switch r.Fault {
	case faultSidecar:
		return &contract.Cause{Operation: "sidecar", Class: "job", Code: r.Fault}
	case faultCommand:
		return &contract.Cause{Operation: "launch", Class: "job", Code: r.Fault}
	case faultLauncher, faultSuper:
		if pressure := r.headroom(); pressure != nil {
			return pressure
		}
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

	mu      sync.Mutex
	high    map[string]uint64
	clean   bool
	capRAM  uint64 // the reading that crossed the cap
	started time.Time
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
	live, err := sameProcess(p.leader, p.birth)
	return err == nil && live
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

// Terminate asks the attempt to save and exit. XPU members stop together.
// Other attempts stop their sidecars after main exits.
func (p *process) Terminate() error {
	select {
	case <-p.finished:
		return nil
	default:
	}
	alive, err := sameProcess(p.leader, p.birth)
	if err != nil || !alive {
		return err
	}
	if err := syscall.Kill(p.leader, syscall.SIGTERM); err != nil && err != syscall.ESRCH {
		return err
	}
	return nil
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
	return p.g.kill()
}

func (p *process) Freeze() error { return p.g.freeze() }

func (p *process) Thaw(background bool) error { return p.g.thaw(background) }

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

// watch waits for the supervisor, then removes whatever remains of the tree
// and reports the exit.
func (p *process) watch(wait func() error) {
	// Only a released or adopted supervisor has a watcher to end sampling.
	// A failed custody write must leave neither a payload nor a cap monitor.
	if p.plan.MemoryLimit > 0 && !p.g.contained() {
		go p.enforceCap()
	}
	wait()
	exit := p.recordedExit()
	if p.plan.hasDevice("xpu") {
		waitForDeviceExit(p.g)
	} else {
		err := p.g.kill()
		if err != nil && p.plan.Policy.JobUser != "" {
			// Keep custody until the identity is empty. An unavailable
			// controller must not let a new worker reuse this attempt.
			fmt.Fprintln(os.Stderr, "mycelium runtime: cleanup plain macOS job:", err)
			for err != nil {
				time.Sleep(capPeriod)
				err = p.g.kill()
			}
		}
	}
	killed, atLimit := p.g.oomKilled()
	p.mu.Lock()
	exit.OOM = p.capRAM > 0 || killed
	exit.MemoryLimitHit = p.capRAM > 0 || atLimit && p.plan.MemoryLimit > 0
	// Read before the group goes: an allocation and a kernel kill between
	// two samples leave no reading of the peak but this one.
	exit.RAMPeak = max(p.capRAM, p.g.peak())
	p.mu.Unlock()
	if exit.At.IsZero() {
		exit.At = time.Now()
	}
	p.g.close()
	p.exit = exit
	close(p.gone)
	if p.drained != nil {
		<-p.drained
	}
	close(p.finished)
}

// Take one snapshot of this launcher's descendants, including members
// that changed process group or session. Each row carries its birth identity.
func terminateChildren() {
	table, err := childTable()
	if err != nil {
		fmt.Fprintln(os.Stderr, "mycelium runtime: list XPU descendants:", err)
		return
	}
	self := os.Getpid()
	in := map[int]bool{self: true}
	includeDescendants(table, in)
	for _, p := range table {
		if p.pid == self || !in[p.pid] {
			continue
		}
		if err := signalDeviceProcess(p.pid, p.birth); err != nil && err != syscall.ESRCH {
			fmt.Fprintln(os.Stderr, "mycelium runtime: signal XPU descendant:", err)
		}
	}
}

// Give every XPU descendant SIGTERM before waiting. A parent may need
// its children to finish before it can save and exit.
func waitForDeviceExit(g group) {
	sent := map[int]string{}
	for {
		pids, err := g.members()
		empty := err == nil
		for _, pid := range pids {
			if pid == os.Getpid() {
				continue // the Linux subreaper is in the session it is draining
			}
			empty = false
			birth, err := birthOf(pid)
			if err == nil && sent[pid] != birth {
				if err := syscall.Kill(pid, syscall.SIGTERM); err == nil {
					sent[pid] = birth
				}
			}
		}
		if empty {
			return
		}
		time.Sleep(capPeriod)
	}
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
			p.Kill()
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
