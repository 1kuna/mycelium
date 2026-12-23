package worker

import (
	"fmt"
	"log"
	"runtime"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/fill"
)

// The worker answers a memory shortage itself, because seconds matter. For
// attempts whose launch says where their expected memory came from, it
// holds the jobs that lose least by waiting, continues them when there is
// room again, and puts one back in the queue only when holding was not
// enough. Card memory has no such answer: a held job keeps every byte, so
// the only protection there is what Fill.Room promises before a start.

// easing is the state of that answer. Guarded by worker.mu.
type easing struct {
	at    time.Time // the last hold or continue took effect
	since time.Time // the current shortage began; zero while there is none
	free  uint64    // the most there has been free since the last thing it did
}

// eased reports that the planner that placed the attempt counts on the worker
// to hold it or put it back. Every other attempt answers to memoryRule alone.
func (a *attempt) eased() bool { return a.launch.MemorySources != nil && a.movable() != "" }

// movable is the cheapest safe way to take a running attempt off this
// machine. Production, live services and Intel GPU work are left alone: the
// first two are waited on, and an Intel GPU has no point where stopping a
// program is known to be safe.
func (a *attempt) movable() string {
	switch {
	case a.xpu, a.launch.Class == "production", a.launch.Class == "interactive", a.launch.Pipeline != nil:
		return ""
	case !a.frozen:
		return contract.MovableFreeze
	case a.launch.Resumable:
		return contract.MovableSave
	}
	return contract.MovableRestart
}

// ran is how long the attempt has worked, which is what starting over costs.
func (a *attempt) ran(now time.Time) time.Duration {
	at := a.mainStarted()
	if at == nil {
		return 0
	}
	held := a.heldFor
	if a.frozen {
		held += now.Sub(a.heldAt)
	}
	return max(0, now.Sub(*at)-held)
}

// known are the peaks earlier runs measured. A guess or a declared size is
// not evidence of what a job will take.
func (a *attempt) known() map[string]uint64 {
	out := map[string]uint64{}
	for pool, source := range a.launch.MemorySources {
		switch source {
		case contract.MemoryLearned, contract.MemorySibling, contract.MemoryDoubled:
			out[pool] = a.launch.Expected[pool]
		}
	}
	return out
}

// ease applies one memory reading. It returns true when it stopped a job.
func (w *worker) ease(s contract.Sample) bool {
	reserve, eased := uint64(0), false
	for _, a := range w.attempts {
		if a.live() && a.launch.MemorySources != nil {
			reserve, eased = max(reserve, a.launch.InteractiveReserveGB), true
		}
	}
	if !eased {
		return false
	}
	s = s.WithInteractiveReserve(reserve)
	i := slices.IndexFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
	if i < 0 {
		return false
	}
	p := aboveFloor(s.Pools[i])
	var jobs []fill.Job
	var running []*attempt
	growth := 0.0
	for _, r := range s.Attempts {
		a := w.attempts[r.Ref]
		if a == nil || !a.live() || a.mainStarted() == nil || a.stop != nil || r.Incomplete {
			continue
		}
		j := fill.Job{Ref: a.ref, Footprint: r.Footprint["ram"], Growth: r.Growth["ram"], Work: a.ran(s.At).Seconds(), Frozen: a.frozen}
		if a.eased() {
			j.Movable = a.movable()
		}
		jobs = append(jobs, j)
		if !a.frozen {
			running = append(running, a)
			growth += r.Growth["ram"]
		}
	}
	if !w.meter.Memory.Short(p) {
		w.easing.since = time.Time{}
		if ref, ok := w.meter.Memory.Thaw(p, jobs); ok && (len(running) == 0 || s.At.Sub(w.easing.at) >= w.period) {
			w.hold(w.attempts[ref], false)
		}
		return false
	}
	if w.easing.since.IsZero() {
		w.easing.since, w.easing.free = s.At, p.FreeBytes
	}
	if len(jobs) == 0 || s.At.Before(w.easing.at) {
		return false // this reading is older than what was just done
	}
	if held := w.meter.Memory.Freeze(p, jobs); len(held) > 0 {
		for _, ref := range held {
			w.hold(w.attempts[ref], true)
		}
		w.easing.at, w.easing.free = s.At, p.FreeBytes
		return false
	}
	// Holding frees nothing by itself: the system still has to move the held
	// pages out. Give it one period. Linux would start killing before that if
	// what still runs takes the rest; macOS compresses and swaps first.
	waited := s.At.Sub(w.easing.at) >= w.period && s.At.Sub(w.easing.since) >= w.period
	if !p.Short && growth <= 0 {
		return false // low, but nothing is taking what is left
	}
	if !waited && (runtime.GOOS != "linux" || growth <= 0 || !w.meter.Memory.Gone(p)) {
		return false
	}
	if p.FreeBytes > w.easing.free && !w.meter.Memory.Gone(p) {
		w.easing.at, w.easing.free = s.At, p.FreeBytes
		return false // it is working
	}
	if len(jobs) == 1 {
		return w.outgrown(s.Pools[i], s, jobs[0])
	}
	if len(running) == 0 {
		// The job it was waiting for has ended. Someone must move.
		if ref, ok := w.meter.Memory.Thaw(p, jobs); ok {
			w.hold(w.attempts[ref], false)
			w.easing.at = s.At
			return false
		}
	}
	// Keep the running job with the most work; everything else may go back.
	keep := slices.MaxFunc(jobs, func(a, b fill.Job) int {
		if a.Frozen != b.Frozen {
			if a.Frozen {
				return -1
			}
			return 1
		}
		return int(a.Work - b.Work)
	})
	jobs = slices.DeleteFunc(jobs, func(j fill.Job) bool { return j.Ref == keep.Ref })
	ref, ok := fill.PutBack(jobs)
	if !ok {
		return false
	}
	a := w.attempts[ref]
	log.Printf("worker: %v: put back in the queue: memory stayed short (%s free, running jobs growing %.2f GiB/s) with %d jobs", ref, gib(p.FreeBytes), growth/(1<<30), len(jobs)+1)
	w.easing.at, w.easing.free = s.At, p.FreeBytes
	w.haltLocked(a, stopReq{cause: contract.StopMemory, putBack: true, save: a.launch.Resumable, kill: !a.launch.Resumable, reading: s.MemoryAtStop(ref)})
	return true
}

// outgrown ends a job that needs more memory than this machine has, with
// nothing else of ours running. What it reached teaches the queue its size.
// Where the owner keeps a floor for something else, such as a live model
// service, passing it beyond its own expected size is enough.
func (w *worker) outgrown(p contract.Pool, s contract.Sample, j fill.Job) bool {
	a := w.attempts[j.Ref]
	crossed := p.AdmissionReserve() > 0 && p.AtAdmissionReserve() && j.Footprint > a.launch.Expected["ram"]
	if j.Movable == "" || j.Growth <= 0 || j.Footprint < p.CapacityBytes/2 && !crossed {
		return false // it is level, or something other than our job holds the memory
	}
	w.haltLocked(a, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, reading: s.MemoryAtStop(j.Ref),
		reason: fmt.Sprintf("%s: it reached %s alone on a machine with %s (free %s)", w.ramPoolName(), gib(j.Footprint), gib(p.CapacityBytes), gib(p.FreeBytes))})
	return true
}

// aboveFloor is a pool without the memory its owner keeps free.
func aboveFloor(p contract.Pool) contract.Pool {
	p.FreeBytes -= min(p.FreeBytes, p.AdmissionReserve())
	return p
}

// hold stops an attempt's tree in place, or lets it continue. The tree's
// own lock keeps the two in order; the last wish wins. The caller holds w.mu.
func (w *worker) hold(a *attempt, frozen bool) {
	if a == nil || a.frozen == frozen {
		return
	}
	w.setHeld(a, frozen)
	log.Printf("worker: %v: held=%t for memory", a.ref, frozen)
	proc := a.proc
	go func() {
		a.treeMu.Lock()
		defer a.treeMu.Unlock()
		w.mu.Lock()
		want, background := a.frozen, a.background
		live := a.live()
		w.mu.Unlock()
		if want != frozen || !live {
			return
		}
		began := time.Now()
		var err error
		if frozen {
			err = proc.Freeze()
		} else {
			err = proc.Thaw(background)
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if err != nil {
			log.Printf("worker: %v: held=%t: %v", a.ref, frozen, err)
			if frozen {
				if a.frozen {
					w.setHeld(a, false)
				}
				return
			}
			// The tree runs again even if its priority could not be raised.
		}
		if frozen {
			w.meter.Memory.Relief = time.Since(began)
		}
		w.easing.at = w.clock.Now()
		w.requestSample()
	}()
}

func (w *worker) setHeld(a *attempt, frozen bool) {
	now := w.clock.Now()
	if a.frozen && !frozen {
		a.heldFor += now.Sub(a.heldAt)
	}
	a.frozen, a.heldAt = frozen, now
}

// terminate asks a tree to exit. A held tree cannot act on the signal until
// it continues.
func (w *worker) terminate(a *attempt) {
	proc := a.proc
	if !a.frozen {
		if err := proc.Terminate(); err != nil {
			log.Printf("worker: %v: terminate: %v", a.ref, err)
		}
		return
	}
	w.setHeld(a, false)
	background := a.background
	go func() {
		a.treeMu.Lock()
		defer a.treeMu.Unlock()
		if err := proc.Terminate(); err != nil {
			log.Printf("worker: %v: terminate: %v", a.ref, err)
		}
		if err := proc.Thaw(background); err != nil {
			log.Printf("worker: %v: continue to exit: %v", a.ref, err)
		}
	}()
}

// takeHeld returns and clears the time an attempt spent held: its wall time
// counts only time it could run. The caller holds w.mu.
func (w *worker) takeHeld(a *attempt) time.Duration {
	held := a.heldFor - a.wallHeld
	if a.frozen {
		held += w.clock.Now().Sub(a.heldAt)
	}
	a.wallHeld += held
	return held
}
