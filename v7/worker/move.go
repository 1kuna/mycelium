package worker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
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
	reason       string // a memory stop's pool, footprint, E, free and reserve, or the wall time that ran out
	unattributed bool   // the stop reading has no measured individual overage
	ramAtReserve bool   // the worker's stop was ordered on a measured shortage

	// at is when it was asked to go, or last seen giving memory back: foot is
	// the least it has held since.
	at   time.Time
	foot uint64
}

// goingLocked says whether a's memory is still on its way back. One that was just
// asked gets as long as a tree needs to end, and one that keeps shrinking as
// long as it does. After that nothing says that it will go: an Intel job may
// ignore a stop, and a save may take minutes.
func (a *attempt) goingLocked(foot uint64, now time.Time) bool {
	if a.stop == nil {
		return false
	}
	if a.stop.foot == 0 || foot < a.stop.foot {
		if a.stop.foot != 0 {
			a.stop.at = now
		}
		a.stop.foot = foot
	}
	return now.Sub(a.stop.at) < yieldTime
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
	case r.cause == contract.StopMemory && !r.unattributed && (over || r.reason != ""):
		return contract.OutcomeJobFault, &contract.Cause{Operation: "memory", Class: "job",
			Code: contract.CauseMemoryOverExpected, Reason: r.reason, RAMAtReserve: r.ramAtReserve}
	case r.cause == contract.StopMemory && r.unattributed:
		return contract.OutcomePlanned, &contract.Cause{Operation: "stop", Class: "planned", Code: string(r.cause),
			DetailCode: contract.CodeMemoryUnattributed, Reason: "the worker made room during a RAM shortage"}
	case r.cause == contract.StopSidecar:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "sidecar", Class: "job", Code: string(r.cause), Reason: r.reason}
	case r.wall:
		return contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "wall_time_exceeded", Reason: r.reason}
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
			a.stop.keep(a.dirs)
		}
		if r.kill && !a.stop.kill {
			a.stop.kill, a.stop.at, a.stop.foot = true, w.clock.Now(), 0
			if r.reason != "" && a.stop.cause != contract.StopCancel {
				a.stop.cause, a.stop.reason, a.stop.ramAtReserve, a.stop.wall = r.cause, r.reason, r.ramAtReserve, false
				a.stop.reading, a.stop.unattributed = r.reading, r.unattributed
			}
			a.stop.keep(a.dirs)
			if a.proc != nil && !a.xpu {
				w.killTreeLocked(a)
			}
		}
		return
	}
	r.at = w.clock.Now()
	a.stop = &r
	defer w.backgroundRule() // it has to save, and others get its cores
	if a.proc == nil {
		a.stopLaunch() // still staging or preparing: nothing runs yet
		return
	}
	a.stop.keep(a.dirs)
	w.stopTreeLocked(a, r)
	if r.save && !r.kill {
		a.phase = contract.PhaseSaving
	}
}

// keep leaves the next worker what this one asked of a running tree, which may
// end between the two. Without it that end would look like the job's own.
func (r *stopReq) keep(dirs contract.AttemptDirs) {
	data, err := json.Marshal(stopping{r.cause, r.save, r.kill, r.grace, r.wall, r.reading, r.reason, r.ramAtReserve, r.unattributed})
	if err == nil {
		err = writeAtomic(stopFile(dirs), data)
	}
	if err != nil {
		log.Printf("worker: %s: keep its stop for the next worker: %v", dirs.Root, err)
	}
}

// stopBefore is what an earlier worker asked of the tree, if anything.
func stopBefore(dirs contract.AttemptDirs) (r stopReq, ok bool) {
	data, err := os.ReadFile(stopFile(dirs))
	if errors.Is(err, os.ErrNotExist) {
		return r, false
	}
	var s struct {
		stopping
		Save, Kill *bool
	}
	if err == nil {
		err = json.Unmarshal(data, &s)
		if err == nil && (s.Save == nil || s.Kill == nil) {
			err = errors.New("missing stop flags")
		}
	}
	if err != nil {
		log.Printf("worker: %s: could not recover previous stop request: %v", dirs.Root, err)
		return r, false
	}
	return stopReq{cause: s.Cause, save: *s.Save, kill: *s.Kill, grace: s.Grace, wall: s.Wall, reading: s.Reading, reason: s.Reason, ramAtReserve: s.RAMAtReserve, unattributed: s.Unattributed}, true
}

func (a *attempt) previousStop() (stopReq, bool) {
	r, ok := stopBefore(a.dirs)
	if !ok || !a.launch.SavesWhole || !r.save || r.kill || r.wall {
		return r, ok
	}
	switch r.cause {
	case contract.StopCancel, contract.StopMemory, contract.StopSplit, contract.StopSidecar:
		return r, true
	}
	stop, err := os.Stat(stopFile(a.dirs))
	if err != nil {
		return r, true
	}
	marker, err := os.Lstat(filepath.Join(a.dirs.Checkpoint, contract.CheckpointRefused))
	if err != nil || !marker.Mode().IsRegular() || !marker.ModTime().After(stop.ModTime()) {
		return r, true
	}
	if why, refused := saveRefused(a.dirs.Checkpoint); refused {
		// The guest refused this stop before the earlier worker could clear it.
		a.stays = why
		return stopReq{}, false
	}
	return r, true
}

func stopFile(dirs contract.AttemptDirs) string { return filepath.Join(dirs.Root, "stopping") }

// stopping is a stopReq on disk.
type stopping struct {
	Cause        contract.StopCause
	Save, Kill   bool
	Grace        time.Duration
	Wall         bool
	Reading      *contract.MemoryStopReading
	Reason       string
	RAMAtReserve bool
	Unattributed bool `json:",omitempty"`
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
	mine := a.stop
	if r.save {
		a.stays = ""
		os.Remove(filepath.Join(a.dirs.Checkpoint, contract.CheckpointRefused))
		if a.moves() {
			if err := os.WriteFile(filepath.Join(a.dirs.Checkpoint, contract.CheckpointWanted), nil, 0o600); err != nil {
				log.Printf("worker: %v: ask for a save: %v", a.ref, err)
			}
		}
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
		if a.moves() && r.cause != contract.StopMemory {
			// What a frozen program saves is its memory now, so its last save
			// says nothing of this one. It answers by itself: saved or refused.
			grace = max(grace, contract.FirstSaveGrace)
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
				if !a.live() || a.killing || a.stop != mine {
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
		if why, refused := saveRefused(a.dirs.Checkpoint); refused && a.launch.SavesWhole { // otherwise the file is the job's own
			a.stays = why
			switch a.stop.cause {
			case contract.StopCancel, contract.StopMemory, contract.StopSplit, contract.StopSidecar:
				w.killTreeLocked(a)
			default:
				if a.stop.wall {
					w.killTreeLocked(a)
					break
				}
				log.Printf("worker: %v: stays here: %s", a.ref, why)
				a.stop, a.phase, a.saveAdvancedAt = nil, contract.PhaseRunning, time.Time{}
				_ = os.Remove(stopFile(a.dirs))
				w.poke()
			}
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
// personal machine while they use it, and on a Mac the jobs that
// outrank it. Each goes back to normal once they are done. Caller holds w.mu.
func (w *worker) backgroundRule() {
	outranked := w.outrankedLocked()
	for _, a := range w.attempts {
		keep, want := outranked[a]
		if w.ownerHere {
			keep, want = 0, true
		}
		same := a.background == want && a.keeps == keep
		if !a.live() || a.changing || same && !a.unsure && keep == 0 {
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
				// It can miss a process that was just starting, for as long as
				// that takes on a busy machine. The next reading looks again.
				a.unsure = true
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

// rankLocked has a's tree served by priority from now on: on Linux by its
// share, on a Mac by the next look at who outranks whom.
func (a *attempt) rankLocked(priority string) {
	if p, ok := a.proc.(interface{ SetShare(int) error }); ok {
		if err := p.SetShare(contract.Share(a.launch.Class, priority)); err != nil {
			log.Printf("worker: %v: share: %v", a.ref, err)
			return // the queue sees the old one in the next report
		}
	}
	a.priority = priority
}

// outrankedLocked lists the attempts that have to leave the fast cores to
// others. Linux gives each job its share by rank. macOS has no such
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
		return max(contract.JobTier(a.launch.Class, a.priority), contract.JobTier("interactive", "low"))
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
			if r.save = first && (a.launch.Resumable || a.moves()); !r.save {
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

// memoryRule makes room once RAM is at the reserve and more than chance took it
// there: a job uses more than it counts for, the OS reports trouble, or what is
// left would be gone before a stop could help. The queue may count a job for
// less than its grant only because of this, so it acts on every reading and
// asks nobody.
//
// The least important work goes first, and only as much as makes up for the
// shortage. What someone waits on goes last, and only past its own grant.
// Room that builds took comes back before any of that: see buildsGiveWay.
//
// One reading can call for several stops, as a shortage can be larger than any
// one job. The next stop waits until those have gone and a reading begun after
// that still shows too little. It doesn't wait for one that isn't leaving. Then
// others give their memory in its place. back is what jobs that ended since the
// reading began held in it.
func (w *worker) memoryRule(s contract.Sample, back uint64) (stopped bool) {
	waited := false
	defer func() {
		if !waited {
			w.jobsSpared = time.Time{}
		}
	}()
	i := slices.IndexFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
	if i < 0 {
		return false
	}
	ram := s.Pools[i]
	missing := w.unaccountedRAM(s, ram)
	if !ram.AtReserve() {
		return false
	}
	type use struct {
		a          *attempt
		foot       uint64
		hostOnly   bool
		over, past uint64 // its grant, and what it counts for
		tier       int
		unknown    bool
	}
	short := ram.ReserveBytes - ram.FreeBytes
	soon := float64(ram.FreeBytes) <= w.ramFalls*yieldTime.Seconds()
	warned := ram.Pressure || ram.OSWarning
	now, leaving, freed := w.clock.Now(), back, uint64(0)
	var lower, waitedOn, unknown []use
	var unknownGrant uint64
	var unknownLeaving bool
	grew, ending := false, false
	for _, r := range s.Attempts {
		a := w.attempts[r.Ref]
		if a == nil || !a.live() {
			continue
		}
		grant, ok := a.launch.Expected["ram"]
		if a.mainStarted() == nil {
			if r.DeviceMissing && w.usesUnifiedCUDA(a) {
				unknownGrant = contract.AddBytes(unknownGrant, grant)
			}
			continue
		}
		u := use{a: a, foot: r.Releasable("ram"), tier: contract.JobTier(a.launch.Class, a.priority)}
		if r.Incomplete {
			if !r.DeviceMissing || r.HostRAM == nil {
				continue
			}
			u.foot, u.hostOnly = *r.HostRAM, true
		}
		if a.goingLocked(u.foot, now) {
			unknownLeaving = unknownLeaving || r.DeviceMissing && a.stop.unattributed
			leaving = contract.AddBytes(leaving, u.foot)
			continue
		}
		if a.stop != nil && a.stop.kill { // there is no more to ask of it
			ending = ending || !a.xpu
			continue
		}
		if !ok {
			continue
		}
		counted := grant
		if n, ok := w.counts[r.Ref]["ram"]; ok {
			counted = min(grant, n)
		}
		u.over, u.past = u.foot-min(u.foot, grant), u.foot-min(u.foot, counted)
		// Host-only memory can itself prove overage, but a missing
		// device reading cannot otherwise put an attempt in the stop line.
		if r.DeviceMissing && u.over == 0 {
			if !w.usesUnifiedCUDA(a) {
				continue
			}
			if u.tier > contract.JobTier("interactive", "low") && !a.xpu {
				u.unknown = true
				unknown = append(unknown, u)
			}
			unknownGrant = contract.AddBytes(unknownGrant, grant)
			continue
		}
		grew = grew || u.past > 0
		if u.tier > contract.JobTier("interactive", "low") {
			lower = append(lower, u)
		} else if u.over > 0 {
			waitedOn = append(waitedOn, u)
		}
	}
	// The group lost more unexplained memory than all its missing
	// CUDA readings could fit within their grants. It can lend one
	// attempt for room, in the usual order. Count just enough to prevent
	// a second such stop from the same reading.
	groupShort := !unknownLeaving && len(unknown) != 0 && missing > contract.AddBytes(unknownGrant, short)
	if leaving > short || unknownLeaving || !warned && !soon && !grew && !groupShort {
		return false
	}
	// Where all of it together gives less than half of what is missing, others
	// have taken the room, and stopping it would leave the machine short all
	// the same. It stays while there is any left.
	rest := leaving
	for _, u := range lower {
		rest = contract.AddBytes(rest, u.foot)
	}
	if !soon && rest < short/2 && len(waitedOn) == 0 {
		lower = slices.DeleteFunc(lower, func(u use) bool { return u.past == 0 })
	}
	order := func(x, y use) int {
		return cmp.Or(cmp.Compare(y.tier, x.tier), cmp.Compare(y.past, x.past),
			cmp.Compare(savesFirst(x.a), savesFirst(y.a)), y.a.rec.StartedAt.Compare(x.a.rec.StartedAt), strings.Compare(x.a.ref.Job, y.a.ref.Job))
	}
	if groupShort {
		best := slices.MinFunc(unknown, order)
		best.foot = short + 1
		lower = append(lower, best)
	}
	line := lower
	// A killed job goes, however long it takes, so it is waited for before
	// anyone waited on loses a run. Not once there is no time left.
	if len(lower) == 0 && leaving == 0 && (soon || !ending) {
		line = waitedOn
	}
	slices.SortFunc(line, order)
	n := 0
	for ; n < len(line) && leaving+freed <= short; n++ {
		freed += line[n].foot
	}
	for _, u := range line[:n] {
		if leaving+freed-u.foot > short {
			freed -= u.foot // the rest give enough
			continue
		}
		if waited = w.buildsGiveWay(s); waited {
			return false
		}
		stopped = true
		stop := stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, unattributed: u.over == 0, reading: s.MemoryAtStop(u.a.ref)}
		why := fmt.Sprintf("%s: footprint %s over its expected %s (free %s, reserve %s, OS pressure %t)",
			w.ramPoolName(), gib(u.foot), gib(u.foot-u.over), gib(ram.FreeBytes), gib(ram.ReserveBytes), ram.Pressure || ram.OSWarning)
		if u.unknown {
			log.Printf("worker: %v: makes room during unexplained CUDA group memory growth of %s (free %s, reserve %s)",
				u.a.ref, gib(missing), gib(ram.FreeBytes), gib(ram.ReserveBytes))
		} else if u.over > 0 {
			stop.reason = why + ". Reduce memory use or request more memory."
			if u.hostOnly && stop.reading != nil {
				pool := stop.reading.Pools["ram"]
				pool.FootprintBytes = new(u.foot)
				stop.reading.Pools["ram"] = pool
			}
		} else {
			log.Printf("worker: %v: gives its memory to work that comes first: footprint %s of its %s (free %s, reserve %s, OS pressure %t)",
				u.a.ref, gib(u.foot), gib(u.a.launch.Expected["ram"]), gib(ram.FreeBytes), gib(ram.ReserveBytes), ram.Pressure || ram.OSWarning)
		}
		w.haltLocked(u.a, stop)
	}
	return stopped
}

func (w *worker) usesUnifiedCUDA(a *attempt) bool {
	return slices.ContainsFunc(w.inventory.Devices, func(d contract.Device) bool {
		return d.UnifiedCUDA() && slices.Contains(a.launch.Devices, d.ID)
	})
}

func savesFirst(a *attempt) int {
	if a.launch.Resumable {
		return 0
	}
	return 1
}

type hostMemoryBaseline struct {
	at, deviceAt          time.Time
	free, accounted, jobs uint64
}

// unaccountedRAM compares the host with its last usable device reading or
// an idle CUDA group. The residual is evidence about the group, never a
// per-job measurement. MemAvailable already accounts for reclaimable cache.
func (w *worker) unaccountedRAM(s contract.Sample, ram contract.Pool) uint64 {
	if ram.HostAccounted == nil {
		w.hostMemory = hostMemoryBaseline{}
		return 0
	}
	var jobs uint64
	paired := !s.MemoryStale
	for _, r := range s.Attempts {
		if r.HostRAM != nil {
			jobs = contract.AddBytes(jobs, *r.HostRAM)
		}
		paired = paired && !r.Incomplete
	}
	base := w.hostMemory
	lost := uint64(0)
	// A long gap does not establish that this batch of work caused a loss.
	if !base.at.IsZero() && s.At.Sub(base.at) <= 30*time.Second && s.At.After(base.at) {
		drop := increase(base.free, ram.FreeBytes)
		hostGrowth := max(increase(*ram.HostAccounted, base.accounted), increase(jobs, base.jobs))
		lost = increase(drop, hostGrowth)
	}
	if paired && !ram.AtReserve() && (s.DeviceAt.IsZero() || s.DeviceAt.After(base.deviceAt)) {
		w.hostMemory = hostMemoryBaseline{s.At, s.DeviceAt, ram.FreeBytes, *ram.HostAccounted, jobs}
	}
	return lost
}

func increase(now, before uint64) uint64 { return now - min(now, before) }

func (w *worker) ramPoolName() string {
	if slices.ContainsFunc(w.inventory.Devices, func(d contract.Device) bool { return d.Unified }) {
		return "unified memory"
	}
	return "host RAM"
}

func gib(b uint64) string { return fmt.Sprintf("%.2f GiB", float64(b)/(1<<30)) }
