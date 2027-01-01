//go:build darwin || linux

package runtime

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// host is one platform's runner: how attempts are grouped and confined.
type host interface {
	admit(p *plan) error // refuse what this host can't enforce; names the enforcer
	protectsPublicImages() bool
	renumbers(sandbox bool) bool
	newGroup(p *plan) (group, *syscall.SysProcAttr, error)
	openGroup(c contract.Custody, p *plan) (group, error)
	devices(p *plan, pids []int, cuda computeMemory) (deviceUsage, error)
}

// usage is what a tree holds and has used so far.
type usage struct {
	ram  uint64            // footprint by the counting rule
	cpu  float64           // seconds
	disk *contract.DiskUse // nil without a kernel counter

	waited   time.Duration // it stood still because others had the processors
	pressed  time.Duration // some of it did, where the kernel counts that
	runnable float64       // seconds its threads ran or could have; 0 when not read this time
	cores    int           // those threads may use, if not all
}

// group is an attempt's whole tree: a cgroup, or a session plus every
// descendant seen in it.
type group interface {
	id() string
	started(leader int, birth string)
	members() ([]int, error)
	background(on bool, keep float64) error
	kill() error // success proves no member remains
	usage() (usage, error)
	peak() uint64    // the kernel's high-water of the tree's RAM charge; 0 where it keeps none
	contained() bool // the kernel enforces the attempt's memory cap
	oomKilled() (killed, atLimit bool)
	close()
}

// exitRecord is what the supervisor records when the attempt ends: sent to
// the worker that started the tree, and written over the record file it
// reserved (pending until then) for one that adopts it.
type exitRecord struct {
	Detail   string        `json:"detail,omitempty"`
	Pending  bool          `json:"pending,omitempty"`
	Code     int           `json:"code"`
	Signaled bool          `json:"signaled,omitempty"`
	DiskFull bool          `json:"disk_full,omitempty"`
	Resource string        `json:"resource,omitempty"`
	Errno    syscall.Errno `json:"errno,omitempty"`
	Cause    string        `json:"cause,omitempty"`
	Fault    string        `json:"fault,omitempty"`
	Started  *time.Time    `json:"started,omitempty"` // when main began, if it did
	MainAt   time.Time     `json:"main_at,omitzero"`  // when main ended, if observed
	At       time.Time     `json:"at"`
}

// cause is the public cause of a fault the supervisor recorded.
func (r exitRecord) cause() *contract.Cause {
	if r.DiskFull {
		r.Resource = contract.CauseDiskHeadroom
	}
	if cause := launchCause(r.Resource); cause != nil {
		annotateLaunchBusy(cause, r.Errno)
		return cause
	}
	switch r.Fault {
	case faultSidecar:
		return &contract.Cause{Operation: "sidecar", Class: "job", Code: r.Fault, DetailCode: r.Detail, Reason: r.Cause}
	case faultCommand:
		return &contract.Cause{Operation: "launch", Class: "job", Code: r.Fault, Reason: r.Cause}
	case contract.CauseRAMProbeUnavailable:
		return &contract.Cause{Operation: "launch", Class: "host", Code: r.Fault}
	case faultLauncher, faultSuper:
		if reason := darwinServiceHomeReason(r.Detail); r.Fault == faultLauncher && reason != "" {
			// A pre-command launch failure retries without charging a job loss.
			return &contract.Cause{Operation: "launch", Class: "host", Code: "launch_failed", DetailCode: r.Detail, Reason: reason}
		}
		c := &contract.Cause{Operation: "launch", Class: "host", Code: r.Fault, DetailCode: r.Detail}
		if r.Errno != 0 {
			c.Reason = r.Errno.Error()
		}
		return c
	}
	return nil
}

func darwinServiceHomeReason(detail string) string {
	switch detail {
	case detailDarwinServiceHome:
		return "could not prepare the macOS job service home"
	case detailDarwinHomeDirs:
		return "could not create the macOS job service home directories"
	case detailDarwinBootstrap:
		return "launchctl bootstrap could not load the macOS job service home agent"
	case detailDarwinAgentStatus:
		return "launchctl print could not read the macOS job service home agent"
	case detailDarwinAgentExit:
		return "the macOS job service home agent exited unsuccessfully"
	case detailDarwinSimStatus:
		return "launchctl could not read the macOS job's CoreSimulator service"
	case detailDarwinSimStop:
		return "launchctl could not stop the macOS job's existing CoreSimulator service"
	case detailDarwinHomeTimeout:
		return "macOS job service home setup outlasted the worker's start authorization"
	default:
		return ""
	}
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
	drained  chan struct{} // the relay or adopted log tail has finished
	exit     contract.Exit

	mu         sync.Mutex
	high       map[string]uint64
	clean      bool
	cleanupErr error
	capRAM     uint64 // the reading that crossed the cap
	readAt     time.Time
	read       usage         // the last reading, taken then
	waited     time.Duration // for a processor, up to then
	started    time.Time
	logPunched int64 // accessed under the attempt's spool lock
	serverLost bool  // its GPU server ended while its supervisor lived

	sidecarFailure string // early failure delivered on the supervisor pipe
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
	return contract.Custody{Ref: p.plan.Ref, Leader: p.leader, Birth: p.birth, Group: p.g.id(),
		Dirs: p.plan.Dirs, Eval: p.plan.Eval != nil}
}

// ReclaimLog releases the supervisor copy of an acknowledged worker
// prefix. Preserve absolute positions so adoption can still seek directly.
func (p *process) ReclaimLog(through int64) error {
	const block = 64 << 10
	first := max(p.logPunched, (p.plan.LogStart+block-1)/block*block)
	end := (p.plan.LogStart + through) / block * block
	if end <= first {
		return nil
	}
	f, err := os.OpenFile(logPath(p.plan.Dirs.Root), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	end = min(end, info.Size()/block*block)
	if end <= first {
		return nil
	}
	if err := localfs.PunchHole(f, first, end-first); err != nil {
		return err
	}
	p.logPunched = end
	return nil
}

// LiveTree verifies the supervisor identity for this exact process group.
func (p *process) LiveTree() bool {
	if p.birth == "" {
		return false
	}
	live, err := sameProcess(p.leader, p.birth)
	return err == nil && live
}

// TreeExitAt is available before Done waits for the log tail. Closing gone
// publishes the supervisor's exit record without taking a process lock.
func (p *process) TreeExitAt() time.Time {
	select {
	case <-p.gone:
		return p.exit.At
	default:
		return time.Time{}
	}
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
	select {
	case <-p.finished:
		return nil
	default:
	}
	if g, ok := p.g.(interface{ hurry(float64) error }); ok {
		if err := g.hurry(p.plan.Cores); err != nil {
			log.Printf("worker: %v: share while it leaves: %v", p.plan.Ref, err)
		}
	}
	if p.g.contained() {
		return custodyError(signalMember(p.g, p.leader, p.birth, syscall.SIGTERM))
	}
	return custodyError(signalProcess(p.leader, p.birth, syscall.SIGTERM))
}

// SidecarFailure reports the early helper failure and whether the caller owns
// the stop. An adopted attempt resumes this protocol from the reserved record.
func (p *process) SidecarFailure() (reason string, managed bool) {
	if !p.plan.ManageSidecarStop || len(p.plan.Members) < 2 {
		return "", false
	}
	if p.exits != nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.sidecarFailure, true
	}
	f, err := os.OpenFile(exitPath(p.plan.Dirs.Root), syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", true
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return "", true
	}
	data, err := io.ReadAll(io.LimitReader(f, recordRoom+1))
	if err != nil || len(data) > recordRoom {
		return "", true
	}
	return pendingSidecarFailure(data), true
}

func pendingSidecarFailure(data []byte) string {
	var rec exitRecord
	if json.Unmarshal(data, &rec) == nil && rec.Pending && rec.Fault == faultSidecar {
		return rec.Cause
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
	if err := p.g.kill(); err != nil {
		refusal := custodyError(err)
		fmt.Fprintf(os.Stderr, "mycelium runtime: kill: %v: %v\n", refusal, err)
		return refusal
	}
	// Kill waits for the payload cgroup, but the supervisor can still be
	// draining its exit record. Remove non-private views before returning
	// so callers can safely remove the attempt directory immediately.
	cleanupVolatileOverlays(p.plan)
	return nil
}

// Background changes the priority alone: what the job itself has paused stays
// so.
func (p *process) Background(on bool, keep float64) error {
	if p.plan.Background {
		on, keep = true, 0
	}
	return custodyError(p.g.background(on, keep))
}

// Reading is the attempt's footprint by memory v2's counting rule: RAM as
// the platform counts it, plus device memory per discrete card, or added to
// RAM on a unified device.
func (p *process) Reading() (contract.AttemptReading, error) {
	var cuda computeMemory
	if p.plan.readsCUDAProcesses() {
		cuda = readComputeMemory(context.Background())
	}
	return p.reading(cuda, false)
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
	return readings(attempts, func(p *process) (computeMemory, bool) { return cuda, false })
}

func readings(attempts []contract.Process, device func(*process) (computeMemory, bool)) []contract.AttemptReading {
	var readings []contract.AttemptReading
	for _, attempt := range attempts {
		var r contract.AttemptReading
		var err error
		if p, ok := attempt.(*process); ok {
			cuda, pending := device(p)
			r, err = p.reading(cuda, pending)
		} else {
			r, err = attempt.Reading()
		}
		if r.Ref == (contract.AttemptRef{}) {
			r.Ref = attempt.Ref()
		}
		r.Incomplete = r.Incomplete || err != nil
		r.Clean = r.Clean && !r.Incomplete
		readings = append(readings, r)
	}
	return readings
}

// deviceUsage is a tree's memory per Device.ID and a counter that moves
// whenever its devices compute. metered is false without such a counter for
// each one.
type deviceUsage struct {
	memory  map[string]uint64
	work    uint64
	metered bool
}

func (p *process) reading(cuda computeMemory, pending bool) (contract.AttemptReading, error) {
	use, err := p.g.usage()
	members := p.g.members
	if g, ok := p.g.(*sessionGroup); ok && !p.plan.hasDevice("xpu") {
		canOmit := omitAnyNewMember
		if p.plan.readsCUDAProcesses() {
			// The CUDA snapshot already tells us which PIDs held compute
			// memory. A PID it lists still needs proof before we can count
			// it. Intel usage is read later from live descriptors.
			canOmit = cuda.omitsPID
		}
		members = func() ([]int, error) { return g.readingMembers(canOmit) }
	}
	pids, perr := members()
	own, baseRAM := len(pids), use.ram
	containers, incomplete := p.addContainers(&use, &pids)
	var held map[string]uint64
	if len(pids) > own || use.ram > baseRAM {
		held = map[string]uint64{"ram": use.ram - baseRAM}
	}
	foot := map[string]uint64{"ram": use.ram}
	var dev, extra deviceUsage
	var derr error
	if perr == nil && !pending {
		dev, derr = p.host.devices(p.plan, pids, cuda)
		if derr == nil && len(pids) > own {
			extra, derr = p.host.devices(p.plan, pids[own:], cuda)
		}
	}
	for _, d := range p.plan.Devices {
		if d.Guest {
			continue
		}
		pool := d.ID
		if d.Unified {
			pool = "ram"
		}
		foot[pool] += dev.memory[d.ID]
		if held != nil {
			held[pool] += extra.memory[d.ID]
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cleanupErr != nil {
		err = p.cleanupErr
	}
	if err == nil && use.runnable > 0 {
		p.wait(use, time.Now())
	}
	use.waited = p.waited
	complete := err == nil && perr == nil && derr == nil && !incomplete
	p.clean = p.clean && complete
	complete = complete && !pending
	high := map[string]uint64{}
	if complete {
		for k, v := range foot {
			p.high[k] = max(p.high[k], v)
			high[k] = p.high[k]
		}
	}
	r := contract.AttemptReading{Containers: containers, ContainerUse: held, Incomplete: incomplete, Ref: p.plan.Ref, Footprint: foot, HighWater: high, CPUSeconds: use.cpu, Disk: use.disk, Waited: use.waited, Clean: p.clean,
		DeviceMissing: pending, DeviceWork: dev.work, Metered: use.disk != nil && (len(p.plan.Devices) == 0 || dev.metered)}
	if err == nil && !incomplete {
		host := baseRAM // owned process memory, excluding persistent containers
		r.HostRAM = &host
	}
	r.Incomplete = r.Incomplete || pending
	if err == nil {
		err = perr
	}
	if err == nil {
		err = derr
	}
	return r, err
}

// wait adds the time since the last reading in which the tree stood still for
// want of a processor. Of n threads that could run at once, each one's wait
// holds up only its own part, and more threads than there are processors wait
// for each other. Threads that end between two readings are estimated, so it
// is never more than the kernel says that any of them waited.
func (p *process) wait(use usage, now time.Time) {
	if took := now.Sub(p.readAt).Seconds(); !p.readAt.IsZero() && took > 0 {
		ready, most := max(0, use.runnable-p.read.runnable), float64(cmp.Or(use.cores, runtime.NumCPU()))*took
		short := (min(ready, most) - (use.cpu - p.read.cpu)) / max(1, min(ready, most)/took)
		if short = max(short, (use.waited - p.read.waited).Seconds()); use.pressed > 0 {
			short = min(short, (use.pressed - p.read.pressed).Seconds())
		}
		p.waited += time.Duration(min(short, took) * float64(time.Second))
	}
	p.readAt, p.read = now, use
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
	if errors.As(err, &typed) && typed.Cause.Code == "custody_unresolved" {
		return err
	}
	cause := contract.Cause{Operation: "cleanup", Class: "host", Code: "custody_unresolved"}
	if errors.Is(err, errUnprovenMember) {
		cause.DetailCode = "process_membership_unproven"
		cause.Reason = errUnprovenMember.Error()
	}
	if errors.Is(err, errDrainBlocked) {
		cause.Reason = "attempt threads remain in uninterruptible kernel sleep after the stop request"
	}
	return &contract.CauseError{
		Cause: cause,
		Err:   err,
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

var errDrainBlocked = errors.New("runtime: attempt threads remain in uninterruptible kernel sleep after SIGKILL")

// watch waits for the supervisor, then removes whatever remains of the tree
// and reports the exit.
func (p *process) watch(wait func() error) {
	// Only a released or adopted supervisor has a watcher to end sampling.
	// A failed custody write must leave neither a payload nor a cap monitor.
	if p.plan.MemoryLimit > 0 && !p.g.contained() {
		go p.enforceCap()
	}
	ended := make(chan struct{})
	// A tree that had ended before a worker adopted it may have gone with the
	// machine. That says nothing about its server.
	watched := p.plan.GPUServer != "" && (p.exits != nil || p.LiveTree())
	if watched {
		go p.watchGPUServer(ended)
	}
	var records chan []byte
	if p.exits != nil {
		// The supervisor writes its exit record before it can exit. A
		// diagnostic larger than the pipe's buffer needs a concurrent reader.
		records = make(chan []byte, 1)
		go func() {
			defer p.exits.Close()
			lines := bufio.NewScanner(io.LimitReader(p.exits, 1<<20))
			lines.Buffer(nil, 1<<20)
			var final []byte
			for lines.Scan() {
				if reason := pendingSidecarFailure(lines.Bytes()); p.plan.ManageSidecarStop && reason != "" {
					p.mu.Lock()
					p.sidecarFailure = reason
					p.mu.Unlock()
				} else {
					final = append(final[:0], lines.Bytes()...)
				}
			}
			records <- final
		}()
	}
	var exited *exec.ExitError
	err := wait()
	close(ended) // before the cleanup below takes the server too
	if err != nil && !errors.As(err, &exited) {
		if records != nil {
			p.exits.Close()
		}
		p.retain(err)
		return
	}
	var liveRecord []byte
	if records != nil {
		liveRecord = <-records
	}
	exit := p.recordedExit(liveRecord)
	p.mu.Lock()
	lost := p.serverLost
	p.mu.Unlock()
	// Without a record of the exit the supervisor went too, unless the watcher
	// ended it.
	if lost || watched && exit.Cause == nil && (exit.Code != 0 || exit.Signaled) && lostGPUServer(p.plan.GPUServer) {
		exit.Cause = &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseGPUServerLost,
			Reason: "the GPU server this attempt ran on ended before it did"}
	}
	cleanup := p.g.kill
	if p.plan.hasDevice("xpu") {
		cleanup = func() error { return waitForDeviceExit(p.g) }
	}
	if err := cleanup(); err != nil {
		p.retain(err)
		// A launcher can still be exiting on EOF when its supervisor
		// dies. While membership is unproven, scans send no signals.
		// Only an empty scan, a finished drain or a settled lease lets go.
		for err != nil && (errors.Is(err, errUnprovenSession) || errors.Is(err, errUnprovenMember) || errors.Is(err, errDrainBlocked) || errors.Is(err, context.DeadlineExceeded) || p.plan.Policy.JobUser != "") {
			time.Sleep(capPeriod)
			err = cleanup()
		}
		if err != nil {
			return
		}
	}
	killed, atLimit := p.g.oomKilled()
	p.mu.Lock()
	p.cleanupErr = nil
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
	// A killed supervisor cannot run its own deferred cleanup. Once the
	// process group is proven empty, discard non-private views. The worker
	// settles private data under its deletion journal.
	cleanupVolatileOverlays(p.plan)
	if p.plan.GPUServer != "" {
		os.RemoveAll(p.plan.GPUServer) // the server went with the tree
	}
	p.exit = exit
	close(p.gone)
	if p.drained != nil {
		<-p.drained
	}
	close(p.finished)
}

// Give every XPU descendant SIGTERM before waiting. A parent may need
// its children to finish before it can save and exit.
func waitForDeviceExit(g group) error {
	sent := map[int]string{}
	for {
		if session, ok := g.(*sessionGroup); ok && runtime.GOOS == "linux" {
			empty, err := session.terminateMembers(sent)
			if err != nil && !errors.Is(err, errUnprovenMember) {
				return err
			}
			if empty {
				return nil
			}
			time.Sleep(capPeriod)
			continue
		}
		pids, err := g.members()
		if err != nil {
			return custodyError(err)
		}
		empty := true
		for _, pid := range pids {
			if pid == os.Getpid() {
				continue // the Linux subreaper is in the session it is draining
			}
			empty = false
			birth, err := birthOf(pid)
			if err == syscall.ESRCH {
				continue
			}
			if err != nil {
				return custodyError(err)
			}
			if sent[pid] == birth {
				continue
			}
			if err := signalMember(g, pid, birth, syscall.SIGTERM); err != nil {
				return custodyError(err)
			}
			sent[pid] = birth
		}
		if empty {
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
func (p *process) recordedExit(liveRecord []byte) contract.Exit {
	sources := [][]byte{liveRecord}
	if data, err := os.ReadFile(exitPath(p.plan.Dirs.Root)); err == nil {
		sources = append(sources, data)
	}
	for _, data := range sources {
		var record struct {
			exitRecord
			Code *int `json:"code"`
		}
		if json.Unmarshal(data, &record) != nil || record.Pending || record.Code == nil || record.At.IsZero() {
			continue
		}
		rec := record.exitRecord
		rec.Code = *record.Code
		// Keep the diagnostic on the worker. Passing the worker's stderr
		// to a long-lived supervisor could hold its pipe across a restart.
		if !p.plan.Policy.IsolatedBuild && rec.Fault != "" && rec.Cause != "" {
			fmt.Fprintf(os.Stderr, "mycelium runtime: %s/%d: %.64q: %.1024q\n", p.plan.Ref.Job, p.plan.Ref.Attempt, rec.Fault, rec.Cause)
		}
		if rec.Started != nil {
			p.mu.Lock()
			if p.started.IsZero() {
				p.started = *rec.Started
			}
			p.mu.Unlock()
		}
		return contract.Exit{Code: rec.Code, Signaled: rec.Signaled, DiskFull: rec.DiskFull, Cause: rec.cause(), At: rec.At, MainAt: rec.MainAt}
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
		use, err := p.g.usage()
		if err == nil && use.ram > p.plan.MemoryLimit {
			p.mu.Lock()
			p.capRAM = use.ram
			p.mu.Unlock()
			if err := p.Kill(); err != nil {
				p.retain(err)
			}
			return
		}
	}
}

// watchGPUServer ends an attempt whose GPU server has ended. Its GPU work can
// wait for that server for good, holding the GPU's memory.
func (p *process) watchGPUServer(ended <-chan struct{}) {
	for {
		select {
		case <-ended:
			return
		case <-time.After(time.Second):
		}
		if lostGPUServer(p.plan.GPUServer) && p.LiveTree() {
			p.mu.Lock()
			p.serverLost = true
			p.mu.Unlock()
			fmt.Fprintf(os.Stderr, "mycelium runtime: %v: its GPU server ended, so the attempt is ended too\n", p.plan.Ref)
			if err := p.Kill(); err != nil {
				p.retain(err)
			}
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
