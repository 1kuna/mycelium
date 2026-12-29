//go:build darwin || linux

package runtime

import (
	"cmp"
	"errors"
	"maps"
	"math"
	"runtime"
	"slices"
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
	recent         bool // Linux start tick overlaps the start of this census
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
	split  split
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
	return g.scan(nil)
}

// readingMembers returns the proven subset for a process reading. Cleanup
// uses members, which requires a census with no unresolved newcomers.
func (g *sessionGroup) readingMembers(canOmit func(int) bool) ([]int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.scan(canOmit)
}

func omitAnyNewMember(int) bool { return true }

// scan reads the process table and returns live members. Callers hold mu.
// A sampling caller may allow omission of a process that overlaps the first tick.
func (g *sessionGroup) scan(canOmit func(int) bool) ([]int, error) {
	if g.sid == 0 || g.done {
		return nil, nil
	}
	pids, err := g.readMembers(canOmit)
	if errors.Is(err, errUnprovenMember) {
		// The next tick can resolve a process just forked or reparented.
		// If it cannot, leave the tree alone and report the uncertainty.
		time.Sleep(processCensusRetry)
		pids, err = g.readMembers(canOmit)
	}
	if err != nil && !errors.Is(err, errUnprovenMember) {
		return nil, err
	}
	if g.known[g.sid] != "" {
		alive, checkErr := sameProcess(g.sid, g.birth)
		if checkErr != nil {
			return nil, custodyError(checkErr)
		}
		if !alive {
			// The supervisor can exit between enumeration and this check,
			// especially after the last kill pass. Discard the stale targets.
			// Keep their births so a surviving member still needs proof.
			pids, err = g.readMembers(canOmit)
			if err != nil {
				return nil, err
			}
			if g.known[g.sid] != "" {
				return nil, custodyError(errUnprovenSession)
			}
		}
	}
	return pids, err
}

func (g *sessionGroup) readMembers(canOmit func(int) bool) ([]int, error) {
	table, err := procTable()
	if err != nil {
		return nil, err
	}
	return g.matchMembers(table, sameProcess, canOmit)
}

var errUnprovenSession = errors.New("session has live members without a verified supervisor")
var errUnprovenMember = errors.New("session membership changed during the process census")

// A SID with a missing leader can be a replacement session whose leader
// already exited. Check the supervisor after the scan before trusting the
// session or its descendants. A mismatched leader proves this SID was reused.
func (g *sessionGroup) matchMembers(table []procInfo, alive func(int, string) (bool, error), canOmit func(int) bool) ([]int, error) {
	in := map[int]procInfo{}
	g.unsure = 0
	g.reaper = reaperState{}
	verified := false
	var unproven error
	for _, p := range table {
		if p.pid == g.sid && !p.unready {
			if g.birth != "" && g.birth != p.birth {
				g.reused = true
			}
			verified = !p.zombie && g.birth != "" && !g.reused
			if verified && p.recent {
				return nil, custodyError(errUnprovenMember)
			}
			g.reaper.stopped = p.stopped
			break
		}
	}
	for _, p := range table {
		switch {
		case p.unready:
			continue
		case p.zombie:
			if p.ppid == g.sid {
				g.reaper.zombies++
			}
		case verified && (p.sid == g.sid || g.known[p.pid] == p.birth):
			in[p.pid] = p
		case g.marked != nil:
			member, sure := g.marked(p.pid)
			if member {
				in[p.pid] = p
			}
			if !sure {
				g.unsure++
			}
		}
	}
	if !verified {
		for _, p := range table {
			if p.zombie || p.unready || in[p.pid].pid != 0 {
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
			if !p.zombie && !p.unready && in[p.pid].pid == 0 && in[p.ppid].pid != 0 {
				if runtime.GOOS == "linux" {
					// The parent must span the census: born before its
					// first tick and still the same process afterward.
					parent := in[p.ppid]
					if parent.recent {
						if !p.recent || canOmit == nil || !canOmit(p.pid) {
							unproven = errUnprovenMember
						}
						continue
					}
					same, err := alive(p.ppid, parent.birth)
					if err != nil {
						return nil, custodyError(err)
					}
					if !same {
						if !p.recent || canOmit == nil || !canOmit(p.pid) {
							unproven = errUnprovenMember
						}
						continue
					}
				}
				in[p.pid], grew = p, true
			}
		}
	}
	known := map[int]string{}
	var out []int
	for _, p := range table {
		if p.unready {
			// A different session and a definite absence of this attempt's
			// mark can place a process even without its birth identity.
			outside := p.sid > 0 && p.sid != g.sid && p.pid != g.sid && p.ppid != g.sid && in[p.ppid].pid == 0
			if outside && g.known[p.pid] == "" && g.marked != nil {
				if member, sure := g.marked(p.pid); sure && !member {
					continue
				}
			}
			g.unsure++
			if birth := g.known[p.pid]; birth != "" {
				known[p.pid] = birth
			}
			continue
		}
		if in[p.pid].pid != 0 {
			if p.recent {
				if canOmit == nil || !canOmit(p.pid) {
					unproven = errUnprovenMember
				}
				if g.known[p.pid] == p.birth {
					known[p.pid] = p.birth
				}
				continue
			}
			known[p.pid] = p.birth
			out = append(out, p.pid)
		}
	}
	g.known = known
	return out, custodyError(unproven)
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

func (g *sessionGroup) terminateMembers(sent map[int]string) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pids, err := g.scan(nil)
	if err != nil && !errors.Is(err, errUnprovenMember) {
		return false, err
	}
	empty := err == nil && g.unsure == 0
	for _, pid := range pids {
		if pid == syscall.Getpid() {
			continue // the subreaper itself when it drains its descendants
		}
		empty = false
		birth := g.known[pid]
		if sent[pid] == birth {
			continue
		}
		if err := g.deliver(pid, birth, syscall.SIGTERM); err != nil {
			return false, custodyError(err)
		}
		sent[pid] = birth
	}
	return empty, nil
}

func (g *sessionGroup) background(on bool, keep float64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.split.change(on, keep, &g.used, func(stay map[int]bool) error {
		return setTreeBackground(on, stay, func() ([]int, error) { return g.scan(nil) })
	})
}

// split is a tree in the background but for the processes that may stay on
// the fast cores.
type split struct {
	stay, back map[int]bool
}

// change picks those processes and calls set with them, unless each busy one
// is where it should be already.
func (s *split) change(on bool, keep float64, used *usageLedger, set func(stay map[int]bool) error) error {
	stay := map[int]bool{}
	if on {
		stay = used.stay(keep, s.stay)
		if keep > 0 && s.back != nil && maps.Equal(stay, s.stay) && !slices.ContainsFunc(slices.Collect(maps.Keys(used.busy)), func(pid int) bool { return !stay[pid] && !s.back[pid] }) {
			return nil
		}
	}
	*s = split{}
	if err := set(stay); err != nil || !on {
		return err
	}
	s.stay, s.back = stay, map[int]bool{}
	for pid := range used.live {
		s.back[pid] = !stay[pid]
	}
	return nil
}

// setTreeBackground moves a tree into the background, but for those that stay,
// or out of it. A process forked meanwhile starts with what its parent had before the
// change, and one that is becoming another program can lose the change. It
// would keep that for good, so this looks until two scans in a row find none;
// a fork may be missing from the first. That takes a few scans. The caller
// holds the tree's lock, so after twenty it gives up and has to try again.
//
// What a process that stays starts is outside the background too, and there may
// always be another. So beside those that stay, only the processes of the first
// scan have to be right. A newer one that turns out busy is moved later.
func setTreeBackground(on bool, stay map[int]bool, scan func() ([]int, error)) error {
	var failed error
	first := map[int]bool{}
	for clean, scans := 0, 0; clean < 2; clean, scans = clean+1, scans+1 {
		if scans == 20 {
			return errors.Join(failed, errors.New("runtime: a process of the job does not keep the priority it is given"))
		}
		pids, err := scan()
		if err != nil {
			return errors.Join(failed, err)
		}
		for _, pid := range pids {
			background := on && !stay[pid]
			first[pid] = first[pid] || scans == 0
			if is, look := inBackground(pid); look != nil || is != background {
				err := setBackground(pid, background)
				if look == nil && err == nil && (first[pid] || len(stay) == 0) {
					clean = -1
				}
				if err != nil && err != syscall.ESRCH && failed == nil {
					failed = err
				}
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
	pids, err := g.scan(nil)
	if errors.Is(err, errUnprovenMember) && len(pids) != 0 {
		// Slow down the forks using the proven members. Leave uncertain
		// processes alone, and keep the supervisor to collect orphans.
		return false, g.signal(syscall.SIGSTOP, pids)
	}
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
	pids, err := g.scan(omitAnyNewMember)
	if err != nil {
		return usage{}, err
	}
	var failed error
	now := map[int]usage{}
	for _, pid := range pids {
		u, err := sessionUsage(pid, g.known[pid])
		if err != nil {
			if err != syscall.ESRCH && failed == nil {
				failed = err
			}
			continue
		}
		now[pid] = u
	}
	if failed != nil {
		// Keep the CPU and disk ledger until a complete sample.
		return usage{}, failed
	}
	return g.used.total(now), nil
}

// usageLedger adds up a tree from its processes, keeping what the ones
// that exited had used.
type usageLedger struct {
	live map[int]usage
	gone usage

	busy map[int]float64 // the cores each could have used of late, from half a one up
	from map[int]float64 // seconds each had been ready for at that time
	at   time.Time
}

// pace follows how many cores each process could use, over a second at least.
// It counts the time it was ready to run, so one that is held back counts too.
func (l *usageLedger) pace(now map[int]usage, at time.Time) {
	took := at.Sub(l.at).Seconds()
	if took < 1 {
		return
	}
	busy, from := map[int]float64{}, map[int]float64{}
	for pid, u := range now {
		from[pid] = u.runnable
		if was, ok := l.from[pid]; ok {
			n := (u.runnable - was) / took
			if n = max(n, (n+l.busy[pid])/2); n >= 0.5 {
				busy[pid] = n
			}
		}
	}
	l.busy, l.from, l.at = busy, from, at
}

// stay lists processes that keep up to this many cores busy: those that
// stayed before, then the busiest.
func (l *usageLedger) stay(keep float64, before map[int]bool) map[int]bool {
	pids := slices.SortedFunc(maps.Keys(l.busy), func(a, b int) int {
		if before[a] != before[b] {
			if before[a] {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(l.busy[b], l.busy[a]), cmp.Compare(a, b))
	})
	stay := map[int]bool{}
	for _, pid := range pids {
		if n := math.Round(l.busy[pid]); n <= keep {
			keep -= n
			stay[pid] = true
		}
	}
	return stay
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
	l.pace(now, time.Now())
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
