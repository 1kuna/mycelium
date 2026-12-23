//go:build darwin || linux

package runtime

import (
	"cmp"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// procInfo is one row of the process table.
type procInfo struct {
	pid, ppid, sid int
	birth          string // start identity; guards PID reuse
	zombie         bool
	stopped        bool // Linux group stop observed in /proc
	unready        bool // listed but not yet readable: just forked (macOS); anyone's, perhaps the attempt's
}

// sessionGroup is an attempt tree without a cgroup: the supervisor's
// session, every descendant of a member, every member seen before, and,
// where the platform marks the tree, every process carrying the mark. A
// process that calls setsid and is orphaned stays in the tree while it lives:
// on Linux it is reparented to the supervisor (a subreaper) and then seen
// before; on macOS it keeps the attempt's Seatbelt mark however briefly its
// parents lived.
type sessionGroup struct {
	mu     sync.Mutex
	sid    int
	birth  string
	reused bool                              // the session number now belongs to a different leader
	marked func(pid int) (member, sure bool) // the kernel's per-attempt mark; nil where the platform has none
	known  map[int]string                    // pid -> birth of members seen
	used   usageLedger
	unsure int         // processes the last scan couldn't place: unready, or their mark unreadable
	reaper reaperState // Linux supervisor and its direct zombies in the last scan
	done   bool        // observed empty after the leader exited: never scan again

	deliver func(int, string, syscall.Signal) error

	killMu sync.Mutex // independent of process-table reads under mu
	drain  *sessionDrain
}

func newSessionGroup(sid int, marked func(pid int) (member, sure bool)) *sessionGroup {
	return &sessionGroup{sid: sid, deliver: signalProcess, marked: marked, known: map[int]string{}}
}

func (g *sessionGroup) id() string { return "session:" + strconv.Itoa(g.sid) }

func (g *sessionGroup) started(leader int, birth string) {
	g.mu.Lock()
	g.sid, g.birth = leader, birth
	g.mu.Unlock()
}

func (g *sessionGroup) contained() bool         { return false }
func (g *sessionGroup) oomKilled() (bool, bool) { return false, false }
func (g *sessionGroup) peak() uint64            { return 0 }
func (g *sessionGroup) close()                  {}

func (g *sessionGroup) members() ([]int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.scan()
}

// scan reads the process table and returns live members. Callers hold mu.
func (g *sessionGroup) scan() ([]int, error) {
	if g.sid == 0 || g.done {
		return nil, nil
	}
	pids, err := g.readMembers()
	if err != nil {
		return nil, err
	}
	if g.known[g.sid] != "" {
		alive, err := sameProcess(g.sid, g.birth)
		if err != nil {
			return nil, custodyError(err)
		}
		if !alive {
			// The supervisor can exit between enumeration and this check,
			// especially after the last kill pass. Discard the stale targets.
			// Keep their births so a surviving member still needs proof.
			pids, err = g.readMembers()
			if err != nil {
				return nil, err
			}
			if g.known[g.sid] != "" {
				return nil, custodyError(errUnprovenSession)
			}
		}
	}
	return pids, nil
}

func (g *sessionGroup) readMembers() ([]int, error) {
	table, err := procTable()
	if err != nil {
		return nil, err
	}
	return g.liveMembers(table)
}

var errUnprovenSession = errors.New("session has live members without a verified supervisor")

// A SID with a missing leader can be a replacement session whose leader
// already exited. Check the supervisor after the scan before trusting the
// session or its descendants. A mismatched leader proves this SID was reused.
func (g *sessionGroup) liveMembers(table []procInfo) ([]int, error) {
	in := map[int]bool{}
	g.unsure = 0
	g.reaper = reaperState{}
	verified := false
	for _, p := range table {
		if p.pid == g.sid && !p.unready {
			if g.birth != "" && g.birth != p.birth {
				g.reused = true
			}
			verified = !p.zombie && g.birth != "" && !g.reused
			g.reaper.stopped = p.stopped
			break
		}
	}
	for _, p := range table {
		switch {
		case p.unready:
			g.unsure++
		case p.zombie:
			if p.ppid == g.sid {
				g.reaper.zombies++
			}
		case verified && (p.sid == g.sid || g.known[p.pid] == p.birth):
			in[p.pid] = true
		case g.marked != nil:
			member, sure := g.marked(p.pid)
			if member {
				in[p.pid] = true
			}
			if !sure {
				g.unsure++
			}
		}
	}
	if !verified {
		for _, p := range table {
			if p.zombie || p.unready || in[p.pid] {
				continue
			}
			if (!g.reused && p.sid == g.sid) || g.known[p.pid] == p.birth {
				return nil, custodyError(errUnprovenSession)
			}
		}
	}
	for grew := true; grew; {
		grew = false
		for _, p := range table {
			if !p.zombie && !in[p.pid] && in[p.ppid] {
				in[p.pid], grew = true, true
			}
		}
	}
	known := map[int]string{}
	var out []int
	for _, p := range table {
		if in[p.pid] {
			known[p.pid] = p.birth
			out = append(out, p.pid)
		}
	}
	g.known = known
	return out, nil
}

func (g *sessionGroup) signal(sig syscall.Signal, pids []int) error {
	var failed error
	for _, pid := range pids {
		if err := g.deliver(pid, g.known[pid], sig); err != nil {
			failed = errors.Join(failed, err)
		}
	}
	return custodyError(failed)
}

// freeze stops every member, rescanning until a pass finds no new one, so a
// fork racing the first pass is stopped too.
func (g *sessionGroup) freeze() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	stopped := map[int]string{}
	for {
		pids, err := g.scan()
		if err != nil {
			return err
		}
		fresh := false
		for _, pid := range pids {
			if birth := g.known[pid]; stopped[pid] != birth {
				if err := g.deliver(pid, birth, syscall.SIGSTOP); err != nil {
					return custodyError(err)
				}
				stopped[pid], fresh = birth, true
			}
		}
		if !fresh {
			return nil
		}
	}
}

func (g *sessionGroup) thaw(background bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return setTreeBackground(background, g.scan, func(pid int) error { return g.signal(syscall.SIGCONT, []int{pid}) })
}

func (g *sessionGroup) background(background bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return setTreeBackground(background, g.scan, func(int) error { return nil })
}

// setTreeBackground moves a tree into the background or out of it, and resumes
// it. A process forked meanwhile starts with what its parent had before the
// change, and one that is becoming another program can lose the change. It
// would keep that for good, so this looks until two scans in a row find none;
// a fork may be missing from the first. That takes a few scans. The caller
// holds the tree's lock, so after twenty it gives up and has to try again.
func setTreeBackground(background bool, scan func() ([]int, error), resume func(int) error) error {
	var failed error
	for clean, scans := 0, 0; clean < 2; clean, scans = clean+1, scans+1 {
		if scans == 20 {
			return errors.Join(failed, errors.New("runtime: a process of the job does not keep the priority it is given"))
		}
		pids, err := scan()
		if err != nil {
			return errors.Join(failed, err)
		}
		for _, pid := range pids {
			err := resume(pid)
			if is, look := inBackground(pid); look != nil || is != background {
				change := setBackground(pid, background)
				if err = cmp.Or(err, change); look == nil && change == nil {
					clean = -1
				}
			}
			if err != nil && err != syscall.ESRCH && failed == nil {
				failed = err
			}
		}
	}
	return failed
}

type sessionDrain struct {
	done chan struct{}
	err  error
}

// A new generation can race every scan. Share one drain and return its
// result once the session is empty or a scan or signal fails.
func (g *sessionGroup) kill() error {
	g.killMu.Lock()
	d := g.drain
	if d == nil {
		d = &sessionDrain{done: make(chan struct{})}
		g.drain = d
		go func() {
			d.err = g.killMembers()
			g.killMu.Lock()
			g.drain = nil
			close(d.done)
			g.killMu.Unlock()
		}()
	}
	g.killMu.Unlock()
	<-d.done
	return d.err
}

func (g *sessionGroup) killMembers() error {
	pause := time.Millisecond
	var previous reaperState
	for {
		g.mu.Lock()
		empty, err := g.killPass(previous)
		previous = g.reaper
		g.mu.Unlock()
		if empty || err != nil {
			return err
		}
		time.Sleep(pause)
		pause = min(2*pause, 50*time.Millisecond)
	}
}

// An unreadable process may be a member or a member's child. Only report
// an empty tree once a scan finds no member and places every process.
func (g *sessionGroup) killPass(previous reaperState) (bool, error) {
	pids, err := g.scan()
	if err != nil {
		return false, err
	}
	if len(pids) == 0 && g.unsure == 0 {
		alive, err := sameProcess(g.sid, g.birth)
		if err != nil {
			return false, custodyError(err)
		}
		if alive {
			return false, custodyError(errUnprovenSession)
		}
		g.done = true
		return true, nil
	}
	if err := g.signal(syscall.SIGSTOP, pids); err != nil {
		return false, err
	}
	alone := g.leaderAlone(pids, previous)
	for _, pid := range pids {
		if pid != g.sid || alone {
			if err := g.deliver(pid, g.known[pid], syscall.SIGKILL); err != nil {
				return false, custodyError(err)
			}
		}
	}
	return false, nil
}

// A stopped Linux subreaper cannot collect its dead children. Each live
// child present at the start of a scan must therefore appear as either a
// live member or a new zombie, even if it forked after /proc was listed.
// Only a second scan with the same zombies proves no such fork was missed.
type reaperState struct {
	stopped bool
	zombies int
}

func (g *sessionGroup) leaderAlone(pids []int, previous reaperState) bool {
	return len(pids) == 1 && pids[0] == g.sid &&
		(runtime.GOOS != "linux" || g.reaper.stopped && g.reaper == previous)
}

func (g *sessionGroup) usage() (usage, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pids, err := g.scan()
	if err != nil {
		return usage{}, err
	}
	var failed error
	now := map[int]usage{}
	for _, pid := range pids {
		u, err := procUsage(pid)
		if err != nil {
			if err != syscall.ESRCH && failed == nil {
				failed = err
			}
			continue
		}
		now[pid] = u
	}
	return g.used.total(now), failed
}

// usageLedger adds up a tree from its processes, keeping what the ones
// that exited had used.
type usageLedger struct {
	live map[int]usage
	gone usage
}

func (l *usageLedger) total(now map[int]usage) usage {
	out := usage{}
	for pid, u := range now {
		u.cpu, u.runnable = max(u.cpu, l.live[pid].cpu), max(u.runnable, l.live[pid].runnable)
		now[pid] = u
		out.ram += u.ram
		out.spend(u)
	}
	for pid, u := range l.live {
		if _, alive := now[pid]; !alive {
			l.gone.spend(u)
		}
	}
	l.live = now
	out.spend(l.gone)
	return out
}

// spend adds what u has used up. RAM is held, not used up.
func (total *usage) spend(u usage) {
	total.cpu += u.cpu
	total.runnable += u.runnable
	if u.disk != nil {
		if total.disk == nil {
			total.disk = &contract.DiskUse{}
		}
		total.disk.ReadBytes += u.disk.ReadBytes
		total.disk.WriteBytes += u.disk.WriteBytes
	}
}
