package worker

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// The one move path (spec §2.5): the owner's Off, sleep, leave, preemption,
// rank, scarce-host yield, shared-host pressure, memory stops, upgrade
// drains and maintenance all stop an attempt here, and a tree the queue
// let go (stale, released, slept) ends through the same stopTreeLocked. A saving job gets
// SIGTERM and can continue while its checkpoint advances. Other planned
// moves can also allow time to exit after SIGTERM. The worker can kill a tree
// except on XPU, where it waits for cooperative exit. The job keeps its ID
// and key and spends no retry: the queue reads that from the planned outcome.

type stopReq struct {
	cause        contract.StopCause
	save         bool          // ask a saving job to save and exit
	kill         bool          // kill the tree now
	grace        time.Duration // stop allowance from SIGTERM or the last observed save progress
	wall         bool          // the job's own wall time ran out
	reading      *contract.MemoryStopReading
	reason       string    // a memory stop's pool, footprint, E, free and reserve
	ramAtReserve bool      // the worker's stop was ordered on a measured shortage
	killAt       time.Time // when it became a kill
}

// outcome attributes an attempt that ended after a stop. Cancellation wins
// over everything; an attempt over its expected peak is the job's fault and
// teaches R5; the wall time is the job's own limit; every other stop is
// planned and teaches nothing.
func (r *stopReq) outcome(peaks map[string]contract.PoolPeak) (contract.Outcome, *contract.Cause) {
	over := false
	for _, p := range peaks {
		over = over || p.OverE
	}
	switch {
	case r.cause == contract.StopCancel:
		return contract.OutcomeCancelled, &contract.Cause{Operation: "stop", Class: "cancelled", Code: string(contract.StopCancel)}
	case r.cause == contract.StopMemory && (over || r.reason != ""):
		return contract.OutcomeJobFault, &contract.Cause{Operation: "memory", Class: "job",
			Code: contract.CauseMemoryOverExpected, Reason: r.reason, RAMAtReserve: r.ramAtReserve}
	case r.wall:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded"}
	}
	return contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(r.cause)}
}

// haltLocked stops an attempt. A completion already seen wins; a second
// stop can only turn into a cancellation or escalate to a kill.
func (w *worker) haltLocked(a *attempt, r stopReq) {
	if r.reading == nil {
		r.reading = w.sample.MemoryAtStop(a.ref)
	}
	switch {
	case a.letGo || a.phase == contract.PhaseExited || a.phase == contract.PhaseReleased || a.phase == contract.PhaseRefused:
		return
	case a.stop != nil:
		if r.cause == contract.StopCancel {
			a.stop.cause, a.stop.wall, a.stop.reading = contract.StopCancel, false, r.reading
		}
		if r.kill && !a.stop.kill {
			a.stop.kill, a.stop.killAt = true, w.clock.Now()
			if r.reason != "" && a.stop.cause != contract.StopCancel {
				a.stop.cause, a.stop.reason, a.stop.ramAtReserve, a.stop.wall = r.cause, r.reason, r.ramAtReserve, false
				a.stop.reading = r.reading
			}
			if a.proc != nil && !a.xpu {
				w.killTreeLocked(a)
			}
		}
		return
	}
	if r.kill {
		r.killAt = w.clock.Now()
	}
	a.stop = &r
	defer w.backgroundRule() // it has to save, and others get its cores
	if a.proc == nil {
		a.stopLaunch() // still staging or preparing: nothing runs yet
		return
	}
	w.stopTreeLocked(a, r)
	if r.save && !r.kill {
		a.phase = contract.PhaseSaving
	}
}

// stopTreeLocked is the one way the worker ends a running tree, for a stop
// the queue ordered and for a tree it let go. A saving tree can exit
// cooperatively while its checkpoint advances. On XPU, a kernel
// has no safe point we can prove, and a kill while one runs can wedge the
// driver, so it gets SIGTERM and is waited for, even on a kill request.
func (w *worker) stopTreeLocked(a *attempt, r stopReq) {
	if r.kill && !a.xpu {
		w.killTreeLocked(a)
		return
	}
	if err := a.proc.Terminate(); err != nil {
		log.Printf("worker: %v: terminate: %v", a.ref, err)
	}
	if a.xpu {
		return
	}
	grace := r.grace
	var saveCap time.Time
	now := w.clock.Now()
	if r.save {
		if grace <= 0 {
			grace = contract.FirstSaveGrace
			if a.launch.SaveTime > 0 {
				grace = 2 * a.launch.SaveTime
			}
		}
		if a.launch.CheckpointGrace > 0 {
			saveCap = now.Add(a.launch.CheckpointGrace)
		}
		go w.watchSaving(a)
	}
	if grace <= 0 {
		w.killTreeLocked(a)
		return
	}
	due := w.clock.After(stopDeadline(now.Add(grace), saveCap).Sub(now))
	cancelled := a.ctx.Done()
	if w.cfg.Disposable {
		// Session cancellation starts teardown. Only exact exit retires
		// the stop timer, even when the command ignores TERM.
		cancelled = nil
	}
	go func() {
		for {
			select {
			case <-due:
				w.mu.Lock()
				if !a.live() || a.killing {
					w.mu.Unlock()
					return
				}
				if r.save && !a.saveAdvancedAt.IsZero() {
					next := stopDeadline(a.saveAdvancedAt.Add(grace), saveCap)
					if wait := next.Sub(w.clock.Now()); wait > 0 {
						due = w.clock.After(wait)
						w.mu.Unlock()
						continue
					}
				}
				w.killTreeLocked(a)
				w.mu.Unlock()
				return
			case <-a.exited:
				return
			case <-cancelled: // let go: abandonLocked ended the tree
				return
			}
		}
	}()
}

// stopDeadline applies an explicit job cap to the save's current deadline.
func stopDeadline(deadline, cap time.Time) time.Time {
	if !cap.IsZero() && cap.Before(deadline) {
		return cap
	}
	return deadline
}

// watchSaving uses the first complete sample as a baseline. Existing files
// and markers, failed reads, and training activity do not renew the save's
// allowance. The stop timer can act independently of a blocked file read.
func (w *worker) watchSaving(a *attempt) {
	var last contract.SaveProgress
	haveBaseline := false
	for {
		next, err := readSaveProgress(a.dirs.Checkpoint, a.exited)
		w.mu.Lock()
		if !a.live() || a.killing || a.phase != contract.PhaseSaving {
			w.mu.Unlock()
			return
		}
		period := w.period
		if err == nil {
			advanced := haveBaseline && next.Advanced(last)
			last, haveBaseline = last.Merge(next), true
			if advanced {
				a.saveProgress = last
				a.saveAdvancedAt = w.clock.Now()
			}
		}
		w.mu.Unlock()
		select {
		case <-w.clock.After(period):
		case <-a.exited:
			return
		}
	}
}

// releaseLocked: the queue settled the attempt. Clean it and report it
// released once. Releasing a tree that still runs kills it first.
func (w *worker) releaseLocked(a *attempt) {
	if a.settled || a.phase == contract.PhaseRefused {
		a.keepReport = true
		a.releaseOnce.Do(func() { close(a.released) })
		return
	}
	w.abandonLocked(a, true)
}

// abandonLocked lets go of an attempt the queue no longer wants here (a
// stale report, a sleep notice, a release before the result): end the tree
// through the stop path, with no save (the queue has moved the job, and its
// save would be refused), and let the life goroutine clean after exact
// exit. An XPU tree already asked to stop has had its SIGTERM.
func (w *worker) abandonLocked(a *attempt, keepReport bool) {
	if a.letGo {
		return
	}
	a.letGo, a.keepReport = true, keepReport
	a.cancel()
	if a.proc != nil && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased && (a.stop == nil || !a.xpu) {
		w.stopTreeLocked(a, stopReq{})
	}
}

func (w *worker) killTreeLocked(a *attempt) {
	if a.killing {
		return
	}
	a.killing = true
	proc := a.proc
	// A session drain can wait for a process-table scan or a departing
	// child. The normal exit path keeps custody while check-in continues.
	go func() {
		if err := proc.Kill(); err != nil {
			log.Printf("worker: %v: kill: %v", a.ref, err)
			w.mu.Lock()
			a.killing = false
			w.mu.Unlock()
		}
	}()
}

// backgroundRule keeps work out of the way of who comes first: the owner of a
// personal machine while they use it (MY-72), and on a Mac the jobs that
// outrank it. Each goes back to normal once they are done. Caller holds w.mu.
func (w *worker) backgroundRule() {
	outranked := w.outrankedLocked()
	for _, a := range w.attempts {
		keep, want := outranked[a]
		if w.ownerHere {
			keep, want = 0, true
		}
		same := a.background == want && a.keeps == keep && !a.unsure
		if !a.live() || a.changing || same && keep == 0 {
			continue
		}
		// It takes a look at every process of the tree, unless the same ones may
		// stay. Check-ins go on.
		a.changing = true
		go func() {
			err := a.proc.Background(want, keep)
			w.mu.Lock()
			defer w.mu.Unlock()
			a.changing, a.background, a.keeps = false, want, keep
			if err != nil { // the next reading tries again
				if a.live() && !a.unsure {
					log.Printf("worker: %v: priority: %v", a.ref, err)
				}
				a.unsure = true
				return
			}
			if a.unsure = false; !same {
				w.backgroundRule() // it may be over by now
			}
		}()
	}
}

// busy is how many whole cores a keeps busy, or is about to. What is in the
// background would use all it was given.
func (a *attempt) busy() float64 {
	if a.coresAt.IsZero() || a.background {
		return max(1, math.Round(a.launch.Cores))
	}
	return math.Round(a.cores)
}

// observeCores follows the cores a uses, over a second at least. A pause for
// input or output shows only once it lasts.
func (a *attempt) observeCores(at time.Time, cpu float64) {
	took := at.Sub(a.cpuAt).Seconds()
	switch {
	case a.cpuAt.IsZero():
	case took < 1:
		return
	default:
		now := max(0, cpu-a.cpu) / took
		if a.coresAt.IsZero() {
			a.cores = now
		}
		a.cores, a.coresAt = max(now, (a.cores+now)/2), at
	}
	a.cpuAt, a.cpu = at, cpu
}

// outrankedLocked lists the attempts that have to leave the fast cores to
// others. Linux gives each job its share by rank for good. macOS has no such
// share: its nice levels change nothing between programs, and a lower class
// costs a job a quarter of its speed even alone. So a job runs as usual until
// what outranks it keeps whole cores busy, and also then if the fast cores
// hold it beside the work ahead of it. Work on a GPU stays as it is, for the
// background would slow the GPU too, and so does work that is asked to leave.
//
// Four processes in the background get less done than one outside it. So each
// job comes with the cores that the work ahead of it leaves, and processes that
// fit those stay. One process can only move as a whole.
func (w *worker) outrankedLocked() map[*attempt]float64 {
	fast := w.cfg.FastCores
	if fast == 0 {
		return nil
	}
	var line []*attempt
	for _, a := range w.attempts {
		if a.live() && a.phase == contract.PhaseRunning {
			line = append(line, a)
		}
	}
	tier := func(a *attempt) int { // all work that someone waits on is alike, as in the runtime's cpuWeight
		return max(contract.JobTier(a.launch.Class, a.launch.Priority), contract.JobTier("interactive", "low"))
	}
	slices.SortFunc(line, func(a, b *attempt) int {
		return cmp.Or(cmp.Compare(tier(a), tier(b)), a.rec.StartedAt.Compare(b.rec.StartedAt), strings.Compare(a.ref.Job, b.ref.Job))
	})
	out := map[*attempt]float64{}
	ahead, level, spoken := 0.0, 0.0, 0.0 // busy cores that outrank a, busy ones of its own rank, and those spoken for up to it
	for i, a := range line {
		if i > 0 && tier(line[i-1]) < tier(a) {
			ahead += level
			level, spoken = 0, ahead
		}
		level += a.busy()
		left := max(0, math.Floor(fast-spoken))
		spoken += cmp.Or(a.launch.Cores, 1)
		if ahead > 0 && spoken > fast && len(a.launch.Devices) == 0 && a.stop == nil {
			out[a] = left
		}
	}
	return out
}

// watchOff applies the owner's switch.
func (w *worker) watchOff(ctx context.Context) {
	for first := true; ; first = false {
		select {
		case <-ctx.Done():
			return
		case <-w.cfg.Off:
		}
		w.mu.Lock()
		w.off = true
		for _, a := range w.attempts {
			r := stopReq{cause: contract.StopLeave, kill: !first}
			if r.save = first && a.launch.Resumable; !r.save {
				r.grace = w.period // time to exit after SIGTERM
			}
			w.haltLocked(a, r)
		}
		w.mu.Unlock()
		if first {
			go w.tellOff(ctx)
		}
		w.poke()
	}
}

// tellOff repeats until the queue has the news, so it stops counting on
// this machine and moves the jobs.
func (w *worker) tellOff(ctx context.Context) {
	api := w.cfg.API.(interface {
		Leave(context.Context, string, bool) (bool, error)
	})
	for {
		_, err := api.Leave(ctx, w.cfg.Node.Host, true)
		if err == nil {
			w.poke()
			return
		}
		log.Printf("worker: tell the queue this machine is off: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

// offIdle reports that the owner switched Off and no job runs here any more.
func (w *worker) offIdle() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.off {
		return false
	}
	for _, a := range w.attempts {
		switch a.phase {
		case contract.PhaseExited, contract.PhaseReleased, contract.PhaseRefused:
		default:
			return false
		}
	}
	return true
}

// memoryRule stops jobs one at a time while RAM is at the reserve: of those
// over their grant, the one furthest over. The next goes only if what the
// stopped ones still hold won't be enough. Room that builds took comes back
// before any of them: see buildsGiveWay.
//
// Among them the lowest class goes first, so a live model goes only when no
// ordinary job is over, and production last.
func (w *worker) memoryRule(s contract.Sample) bool {
	i := slices.IndexFunc(s.Pools, contract.Pool.AtReserve)
	if i < 0 {
		w.jobsSpared = time.Time{}
		return false
	}
	type job struct {
		a                *attempt
		rank             int
		held, over, grew uint64
	}
	var jobs []job                   // those over: the lowest rank first, then the furthest over
	var coming, leaves, grows uint64 // held by jobs killed just now and by those told to stop earlier, and what the rest took since the last reading
	p, now := s.Pools[i], w.clock.Now()
	for _, r := range s.Attempts {
		a := w.attempts[r.Ref]
		if a == nil {
			continue
		}
		last, known := a.reading.Footprint[p.Name]
		held := r.Footprint[p.Name]
		if r.Incomplete {
			held = last
		}
		switch {
		case a.stop != nil && a.stop.kill:
			if now.Sub(a.stop.killAt) < backWait { // after that it may never end
				leaves += held
			}
		case a.live() && a.mainStarted() != nil:
			j := job{a: a, rank: contract.JobTier(a.launch.Class, "urgent"), held: held}
			if known && held > last {
				j.grew = held - last
			}
			grows += j.grew
			if j.over = a.launch.OverRAM(held); j.over > 0 && !r.Incomplete {
				jobs = append(jobs, j)
			}
		}
	}
	slices.SortFunc(jobs, func(a, b job) int {
		return cmp.Or(cmp.Compare(b.rank, a.rank), cmp.Compare(b.over, a.over), strings.Compare(a.a.ref.Job, b.a.ref.Job))
	})
	stopped := false
	for _, j := range jobs {
		back := coming
		if p.FreeBytes > grows {
			back += leaves // it can hang, so it counts only while the rest can't fill the machine before the next reading
		}
		if back > 0 && p.FreeBytes+back > p.ReserveBytes+grows {
			break
		}
		if !stopped && w.buildsGiveWay(s) {
			return false
		}
		if grows -= j.grew; j.a.xpu {
			leaves += j.held // only asked
		} else {
			coming += j.held
		}
		stopped = true
		w.haltLocked(j.a, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, reading: s.MemoryAtStop(j.a.ref),
			reason: fmt.Sprintf("%s: footprint %s over its expected %s (free %s, reserve %s, OS pressure %t)",
				w.ramPoolName(), gib(j.held), gib(j.a.launch.Expected[p.Name]), gib(p.FreeBytes), gib(p.ReserveBytes), p.Pressure || p.OSWarning)})
	}
	return stopped
}

// oomScoreLocked is a's part in the Linux kernel's choice when memory runs out
// before the worker can act. The kernel takes the process with the most
// thousandths of the RAM plus this score, and its whole job.
//
// Production has 500. No other job has less than 500 plus production's own
// thousandths, so each of its processes, however small, comes before
// production. Above that, a live model comes last, then jobs of known size,
// the larger the later since they may hold more, and then those of unknown
// size. Caller holds w.mu.
func (w *worker) oomScoreLocked(a *attempt) int {
	const production, most = 500, 1000
	if a.launch.Class == "production" {
		return production
	}
	if a.launch.UnknownRAM && a.launch.Class != "interactive" || w.inventory.RAMBytes == 0 {
		return most
	}
	share := func(bytes uint64) int { return int(min(most, bytes*1000/w.inventory.RAMBytes)) }
	least := production
	for _, b := range w.attempts {
		if b.launch.Class == "production" && b.phase != contract.PhaseExited && b.phase != contract.PhaseReleased && b.phase != contract.PhaseRefused {
			least = max(least, min(most, production+1+share(max(b.launch.Expected["ram"], b.reading.HighWater["ram"]))))
		}
	}
	if a.launch.Class == "interactive" {
		return least
	}
	return max(least, most-1-share(a.launch.Expected["ram"]))
}

// scoreRule tells the kernel of a changed order: production came, grew or
// went. Caller holds w.mu.
func (w *worker) scoreRule() {
	for _, a := range w.attempts {
		proc, ok := a.proc.(interface{ SetOOMScore(was, score int) error })
		score := w.oomScoreLocked(a)
		if !ok || !a.live() || a.score == score || a.scoring {
			continue
		}
		was := a.score
		a.score, a.scoring = score, true
		go func() {
			err := proc.SetOOMScore(was, score)
			w.mu.Lock()
			defer w.mu.Unlock()
			if a.scoring = false; err != nil && a.live() {
				log.Printf("worker: %v: tell the kernel its place when memory runs out: %v", a.ref, err)
			}
		}()
	}
}

func (w *worker) ramPoolName() string {
	if slices.ContainsFunc(w.inventory.Devices, func(d contract.Device) bool { return d.Unified }) {
		return "unified memory"
	}
	return "host RAM"
}

func gib(b uint64) string { return fmt.Sprintf("%.2f GiB", float64(b)/(1<<30)) }
