//go:build darwin || linux

package runtime

import (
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
	marked  func(pid int) (member, sure bool) // the kernel's per-attempt mark; nil where the platform has none
	known   map[int]string                    // pid -> birth of members seen
	cpu     map[int]float64
	cpuGone float64 // CPU seconds of members that exited
	unsure  int     // processes the last scan couldn't place: unready, or their mark unreadable
	done    bool    // observed empty after the leader exited: never scan again
}

func newSessionGroup(sid int, marked func(pid int) (member, sure bool)) *sessionGroup {
	return &sessionGroup{sid: sid, marked: marked, known: map[int]string{}, cpu: map[int]float64{}}
}

func (g *sessionGroup) id() string { return "session:" + strconv.Itoa(g.sid) }

func (g *sessionGroup) started(leader int) {
	g.mu.Lock()
	g.sid = leader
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
	in := map[int]bool{}
	g.unsure = 0
	for _, p := range table {
		switch {
		case p.unready:
			g.unsure++
		case p.zombie:
		case p.sid == g.sid || g.known[p.pid] == p.birth:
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
	includeDescendants(table, in)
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

func includeDescendants(table []procInfo, in map[int]bool) {
	for grew := true; grew; {
		grew = false
		for _, p := range table {
			if !p.zombie && !in[p.pid] && in[p.ppid] {
				in[p.pid], grew = true, true
			}
		}
	}
}

func (g *sessionGroup) signal(sig syscall.Signal, pids []int) {
	for _, pid := range pids {
		syscall.Kill(pid, sig)
	}
}

// freeze stops every member, rescanning until a pass finds no new one, so a
// fork racing the first pass is stopped too.
func (g *sessionGroup) freeze() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	stopped := map[int]bool{}
	for {
		pids, err := g.scan()
		if err != nil {
			return err
		}
		fresh := false
		for _, pid := range pids {
			if !stopped[pid] {
				syscall.Kill(pid, syscall.SIGSTOP)
				stopped[pid], fresh = true, true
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

// kill stops and kills every member until none remains. A process too new
// to read, or one whose mark became unreadable as it exited, may be a member
// or a member's child: the tree is empty only once a scan finds no member
// and places every process.
func (g *sessionGroup) kill() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	pause := time.Millisecond
	for {
		pids, err := g.scan()
		if err != nil {
			return err
		}
		if len(pids) == 0 && g.unsure == 0 {
			if alive, _ := sameProcess(g.sid, ""); !alive {
				g.done = true
			}
			return nil
		}
		g.signal(syscall.SIGSTOP, pids)
		for _, pid := range pids {
			// Keep the stopped supervisor until it is the only member.
			// On Linux it inherits children forked after this scan, even
			// when both parents die and a child leaves the session.
			if pid != g.sid || len(pids) == 1 {
				syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		time.Sleep(pause) // the kernel reaps and readies asynchronously; wait for the table to show it
		pause = min(2*pause, 50*time.Millisecond)
	}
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
