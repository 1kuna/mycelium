//go:build darwin || linux

package runtime

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"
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
	mu      sync.Mutex
	sid     int
	birth   string
	reused  bool                              // the session number now belongs to a different leader
	marked  func(pid int) (member, sure bool) // the kernel's per-attempt mark; nil where the platform has none
	known   map[int]string                    // pid -> birth of members seen
	cpu     map[int]float64
	cpuGone float64     // CPU seconds of members that exited
	unsure  int         // processes the last scan couldn't place: unready, or their mark unreadable
	reaper  reaperState // Linux supervisor and its direct zombies in the last scan
	done    bool        // observed empty after the leader exited: never scan again

	killMu sync.Mutex // independent of process-table reads under mu
	drain  *sessionDrain
}

func newSessionGroup(sid int, marked func(pid int) (member, sure bool)) *sessionGroup {
	return &sessionGroup{sid: sid, marked: marked, known: map[int]string{}, cpu: map[int]float64{}}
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
	table, err := procTable()
	if err != nil {
		return nil, err
	}
	if err := g.checkLeader(); err != nil {
		return nil, err
	}
	return g.liveMembers(table), nil
}

// Check at adoption and after listing processes. A session can outlive its
// leader, but once the PID is reused only known or marked members are ours.
func (g *sessionGroup) checkLeader() error {
	if g.reused || g.birth == "" {
		return nil
	}
	birth, err := birthOf(g.sid)
	if err == syscall.ESRCH {
		return nil
	}
	if err != nil {
		return err
	}
	g.reused = birth != g.birth
	return nil
}

func (g *sessionGroup) liveMembers(table []procInfo) []int {
	in := map[int]bool{}
	g.unsure = 0
	g.reaper = reaperState{}
	// The replacement could already have exited by checkLeader. Reject
	// its whole session, including rows listed before the leader.
	for _, p := range table {
		if p.pid == g.sid && !p.unready {
			if g.birth != "" && g.birth != p.birth {
				g.reused = true
			}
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
		case (!g.reused && p.sid == g.sid) || g.known[p.pid] == p.birth:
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
	return out
}

func (g *sessionGroup) signal(sig syscall.Signal, pids []int) {
	for _, pid := range pids {
		signalProcess(pid, g.known[pid], sig)
	}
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
				if err := signalProcess(pid, birth, syscall.SIGSTOP); err != nil {
					return err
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
	pids, err := g.scan()
	if err != nil {
		return err
	}
	var first error
	for _, pid := range pids {
		if err := setBackground(pid, background); err != nil && err != syscall.ESRCH && first == nil {
			first = err
		}
	}
	g.signal(syscall.SIGCONT, pids)
	return first
}

// A new generation can race every scan. Bound the caller's wait even if
// a scan itself stalls. Keep one drain running until it proves the session
// empty, so a timeout never abandons a stopped supervisor and its children.
const sessionKillTimeout = 2 * time.Second

type sessionDrain struct {
	done chan struct{}
	err  error
}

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
	select {
	case <-d.done:
		return d.err
	case <-time.After(sessionKillTimeout):
		return fmt.Errorf("runtime: could not confirm session teardown within %s: %w", sessionKillTimeout, context.DeadlineExceeded)
	}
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
		if alive, _ := sameProcess(g.sid, g.birth); !alive {
			g.done = true
		}
		return true, nil
	}
	g.signal(syscall.SIGSTOP, pids)
	alone := g.leaderAlone(pids, previous)
	for _, pid := range pids {
		if pid != g.sid || alone {
			signalProcess(pid, g.known[pid], syscall.SIGKILL)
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

func (g *sessionGroup) memory() (uint64, float64, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pids, err := g.scan()
	if err != nil {
		return 0, 0, err
	}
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
		g.cpu[pid] = max(g.cpu[pid], cpu)
		seen[pid] = true
	}
	var cpu float64
	for pid, c := range g.cpu {
		if seen[pid] {
			cpu += c
		} else {
			g.cpuGone += c
			delete(g.cpu, pid)
		}
	}
	return total, cpu + g.cpuGone, failed
}
