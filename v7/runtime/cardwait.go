//go:build darwin || linux

package runtime

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// cardWait is one wait for processes of an XPU attempt, whoever is waiting:
// a stop, the watcher of a step or the command, the tree's own supervisor, or
// a worker emptying the container. It is recorded here from the wait itself,
// so nothing has to notice it from outside. A nil one is not XPU work.
type cardWait struct {
	ref    contract.AttemptRef
	record string // the tree's exit record, where its supervisor says the command has exited

	mu    sync.Mutex
	asked time.Time // told to exit
	left  time.Time // only what was left behind is running
	pid   int
	named string
}

var cardWaits sync.Map // *cardWait or container ID to *cardWait

// cardWaitOf is the wait to empty one container, kept until it is empty: the
// worker gives up on each try after a while and starts another.
func cardWaitOf(c contract.Container) *cardWait {
	w, _ := cardWaits.LoadOrStore(c.ID, &cardWait{ref: c.Ref, left: time.Now()})
	return w.(*cardWait)
}

func (w *cardWait) track() {
	if w != nil {
		cardWaits.Store(w, w)
	}
}

func (w *cardWait) end() {
	if w != nil {
		cardWaits.Delete(w)
	}
}

func (w *cardWait) begin(left bool) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	at := &w.asked
	if left {
		at = &w.left
	}
	if at.IsZero() {
		*at = time.Now()
	}
}

// name finds a process that holds a card. Reading one can block with it, so
// only the wait itself does that, never a report.
func (w *cardWait) name(pids []int) {
	if w == nil {
		return
	}
	w.mu.Lock()
	known := w.pid
	w.mu.Unlock()
	for _, pid := range pids {
		if pid == known {
			return
		}
	}
	pid, name, err := cardHolder(pids)
	if err != nil {
		return
	}
	w.mu.Lock()
	w.pid, w.named = pid, ""
	if pid != 0 {
		w.named = fmt.Sprintf("%s (pid %d)", name, pid)
	}
	w.mu.Unlock()
}

// CardWaits lists every wait of this worker for processes of XPU attempts.
func (r *Runner) CardWaits() []contract.CardWait {
	var out []contract.CardWait
	cardWaits.Range(func(_, value any) bool {
		w := value.(*cardWait)
		w.mu.Lock()
		asked, left, named := w.asked, w.left, w.named
		w.mu.Unlock()
		if left.IsZero() && w.record != "" {
			var rec exitRecord
			if data, err := os.ReadFile(w.record); err == nil && json.Unmarshal(data, &rec) == nil && rec.Pending && rec.Left != nil {
				left = *rec.Left
			}
		}
		switch {
		case !left.IsZero():
			out = append(out, contract.CardWait{Ref: w.ref, For: time.Since(left), Left: true, Process: named})
		case !asked.IsZero():
			out = append(out, contract.CardWait{Ref: w.ref, For: time.Since(asked), Process: named})
		}
		return true
	})
	return out
}
