package worker

import (
	"cmp"
	"fmt"
	"log"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// lidRunner can hold all work of unknown size under one memory limit, so that
// however it grows, nothing else runs out.
type lidRunner interface {
	HasLid() bool
	SetLid(bytes uint64) error
}

// lid is that limit. w.mu guards it, but for setting, which can wait for the
// kernel to free memory.
type lid struct {
	want    uint64
	set     uint64 // in force; 0 before the first one, or after a failure
	setting bool
	failed  bool   // the kernel took none, so the planner is told there is none
	used    uint64 // by the work under it, at the last reading
}

func (w *worker) hasLid() bool {
	r, ok := w.cfg.Runner.(lidRunner)
	return ok && r.HasLid()
}

// lidLocked works the limit out again from a reading: what the work under it
// uses, and the room left once all other work has the size it was given. Other
// work in need of room waits for it, so that alone never pushes the limit under
// what is in use. Only production does, and it was let in because its room was
// there, so something has grown into it since. Once set it is kept up to date
// for the next job, also while none runs. The caller holds w.mu.
func (w *worker) lidLocked(s contract.Sample) {
	var used, rest, production, reserve uint64
	under := w.lid.set > 0
	for _, a := range w.attempts {
		if !a.holdsResources() {
			continue
		}
		foot := a.reading.Footprint["ram"]
		if a.launch.Lid {
			under, used, reserve = true, used+foot, max(reserve, a.launch.InteractiveReserveGB)
			continue
		}
		_, hold := a.reading.MemoryCharge("ram", a.launch.Expected["ram"])
		if a.launch.Class == "production" {
			production += hold
		} else {
			rest += hold
		}
	}
	grew := used - min(used, w.lid.used)
	w.lid.used = used
	if !under || !w.hasLid() {
		return
	}
	for _, p := range s.WithInteractiveReserve(reserve).Pools {
		if p.Name != "ram" {
			continue
		}
		room := int64(p.FreeBytes) - int64(p.AdmissionReserve())
		most := int64(used) + room - int64(production)
		keeps := used + grew // by the time it is set; but growth never raises it
		if w.lid.set > 0 {
			keeps = min(keeps, max(used, w.lid.set))
		}
		want := min(most, max(most-int64(rest), int64(keeps)))
		w.lid.want = uint64(max(want, 1<<20)) // zero would mean that none was set
		w.setLid()
	}
}

// setLid brings the kernel's limit up to date. The caller holds w.mu.
func (w *worker) setLid() {
	if w.lid.setting || w.lid.want == w.lid.set {
		return
	}
	w.lid.setting = true
	w.wg.Go(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		for w.lid.want != w.lid.set {
			want := w.lid.want
			w.mu.Unlock()
			err := w.cfg.Runner.(lidRunner).SetLid(want)
			w.mu.Lock()
			if err != nil { // the next reading tries again
				if !w.lid.failed {
					log.Printf("worker: memory limit of unsized work: %v", err)
				}
				w.lid.set, w.lid.failed = 0, true
				break
			}
			w.lid.set, w.lid.failed = want, false
		}
		w.lid.setting = false
	})
}

// lidRule stops a job under the limit that outgrew its size, once they have
// filled the limit or the machine is out of room. Left alone, the kernel would
// take the largest, which may be one that kept to its size. One goes at a time,
// the one that loses the least. Until its memory is back, gives says that
// nothing else has to go: no job of known size pays for a neighbour's growth.
func (w *worker) lidRule(s contract.Sample) (stopped, gives bool) {
	if w.lid.set == 0 {
		return false, false
	}
	used, grown := uint64(0), uint64(0)
	var last *attempt
	for _, r := range s.Attempts {
		a := w.attempts[r.Ref]
		if a == nil || !a.launch.Lid {
			continue
		}
		if !a.live() || a.stop != nil && a.stop.kill {
			return false, true
		}
		foot := r.Footprint["ram"]
		if r.Incomplete {
			foot = a.reading.Footprint["ram"]
		}
		used += foot
		if a.mainStarted() != nil && foot > a.launch.Expected["ram"] &&
			(last == nil || cmp.Or(a.rec.StartedAt.Compare(last.rec.StartedAt), strings.Compare(a.ref.Job, last.ref.Job)) > 0) {
			last, grown = a, foot
		}
	}
	short := slices.ContainsFunc(s.Pools, contract.Pool.AtReserve)
	if last == nil || !short && used+used-min(used, w.lid.used) < w.lid.set {
		return false, false
	}
	if short && w.buildsGiveWay(s) {
		return false, true
	}
	w.haltLocked(last, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, reading: s.MemoryAtStop(last.ref),
		reason: fmt.Sprintf("%s: footprint %s over its expected %s (all work of unknown size uses %s of the %s left for it)",
			w.ramPoolName(), gib(grown), gib(last.launch.Expected["ram"]), gib(used), gib(w.lid.set))})
	return true, true
}
