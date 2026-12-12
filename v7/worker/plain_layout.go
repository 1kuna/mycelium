package worker

import (
	"slices"
	"time"
)

const plainJobLayoutTimeout = 2 * time.Second
const plainJobLayoutTimedOut = "macOS plain-job layout probe timed out"

// probeDarwinPlainLayoutLocked schedules the filesystem check beside the
// heartbeat. Keep one probe in flight even after its deadline: a kernel
// filesystem call on a stalled mount may never return.
func (w *worker) probeDarwinPlainLayoutLocked(slots int) {
	runner, ok := w.cfg.Runner.(interface{ DarwinPlainJobFault([]string) string })
	if !ok || w.darwinPlainProbing || (slots == 0 && w.inventory.DarwinPlainJobFault == "") {
		return
	}
	if w.inventory.DarwinJobSlots == 0 && w.inventory.DarwinPlainJobFault == "" {
		w.setDarwinPlainFaultLocked("checking macOS plain-job layout")
	}
	w.darwinPlainProbing = true
	before := w.darwinPlainRefusal
	roots := slices.Concat(w.cfg.Node.ReadRoots, w.cfg.Node.ExecRoots)
	timeout := w.clock.After(plainJobLayoutTimeout)
	result := make(chan string, 1)
	go func() { result <- runner.DarwinPlainJobFault(roots) }()
	go func() {
		var fault string
		select {
		case <-w.ctx.Done():
			return
		case fault = <-result:
			select {
			case <-timeout:
				fault = plainJobLayoutTimedOut
			default:
			}
		case <-timeout:
			w.mu.Lock()
			w.setDarwinPlainFaultLocked(plainJobLayoutTimedOut)
			w.mu.Unlock()
			w.poke()

			// Discard the late answer. Only a fresh probe can restore
			// capacity once this one finally returns.
			select {
			case <-w.ctx.Done():
				return
			case <-result:
			}
			fault = plainJobLayoutTimedOut
		}

		w.mu.Lock()
		w.darwinPlainProbing = false
		old := w.inventory.DarwinPlainJobFault
		// Keep any newer refusal until a subsequent probe verifies it.
		if before == w.darwinPlainRefusal {
			w.darwinPlainRefusal = nil
			w.setDarwinPlainFaultLocked(fault)
		}
		changed := old != w.inventory.DarwinPlainJobFault
		w.mu.Unlock()
		if changed || fault == plainJobLayoutTimedOut {
			w.poke()
		}
	}()
}
