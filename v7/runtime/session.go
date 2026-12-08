//go:build darwin || linux

package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// procInfo is one row of the process table.
type procInfo struct {
	pid, ppid, sid int
	birth          string // start identity; guards PID reuse
	parent         string // the parent's birth at fork, kept across reparenting ("" where the OS has none)
	zombie         bool
}

// sessionGroup is an attempt tree without a cgroup: the supervisor's
// session, every descendant of a member, every child of a member seen
// before (by its parent's birth, where the OS keeps it across reparenting),
// and every member seen before, by this scan or by the supervisor's tracker
// (trackPath). A process that calls setsid and is orphaned stays in the
// tree while it lives.
type sessionGroup struct {
	mu        sync.Mutex
	sid       int
	trackPath string         // the supervisor's record of members it saw; "" in the supervisor
	known     map[int]string // pid -> birth of members seen
	cpu       map[int]float64
	cpuGone   float64 // CPU seconds of members that exited
	done      bool    // observed empty after the leader exited: never scan again
}

func newSessionGroup(sid int, trackPath string) *sessionGroup {
	return &sessionGroup{sid: sid, trackPath: trackPath, known: map[int]string{}, cpu: map[int]float64{}}
}

func trackPath(root string) string { return filepath.Join(root, ".myce-tree") }

func (g *sessionGroup) id() string { return "session:" + strconv.Itoa(g.sid) }

func (g *sessionGroup) started(leader int) {
	g.mu.Lock()
	g.sid = leader
	g.mu.Unlock()
}

func (g *sessionGroup) contained() bool { return false }
func (g *sessionGroup) oomKilled() bool { return false }
func (g *sessionGroup) peak() uint64    { return 0 }
func (g *sessionGroup) close()          {}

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
	if g.trackPath != "" {
		data, _ := os.ReadFile(g.trackPath)
		for _, line := range strings.Split(string(data), "\n") {
			pid, birth, _ := strings.Cut(line, " ")
			if n, err := strconv.Atoi(pid); err == nil && g.known[n] == "" {
				g.known[n] = birth
			}
		}
	}
	births := map[string]bool{}
	for _, b := range g.known {
		births[b] = true
	}
	in := map[int]bool{}
	for _, p := range table {
		if !p.zombie && (p.sid == g.sid || g.known[p.pid] == p.birth || p.parent != "" && births[p.parent]) {
			in[p.pid] = true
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

// kill stops and kills every member until none remains.
func (g *sessionGroup) kill() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	pause := time.Millisecond
	for {
		pids, err := g.scan()
		if err != nil {
			return err
		}
		if len(pids) == 0 {
			if alive, _ := sameProcess(g.sid, ""); !alive {
				g.done = true
			}
			return nil
		}
		g.signal(syscall.SIGSTOP, pids)
		g.signal(syscall.SIGKILL, pids)
		time.Sleep(pause) // the kernel reaps asynchronously; wait for the table to show it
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

// record lists the members seen, for the worker's scans.
func (g *sessionGroup) record() string {
	lines := make([]string, 0, len(g.known))
	for pid, birth := range g.known {
		lines = append(lines, strconv.Itoa(pid)+" "+birth)
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}
