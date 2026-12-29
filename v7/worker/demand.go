package worker

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

type demandState struct {
	mu      sync.Mutex
	binding contract.CheckinBinding
	private bool
	expires time.Time
	epoch   uint64
}

func (w *worker) invalidateDemand() {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	d.epoch++
	d.binding = contract.CheckinBinding{}
}

func (w *worker) noteEvictionBinding(r contract.CheckinReply, private bool) {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	binding := *r.Binding
	if binding.Cluster != d.binding.Cluster || binding.Machine != d.binding.Machine ||
		binding.Term != d.binding.Term || binding.Session != d.binding.Session ||
		binding.Generation != d.binding.Generation || binding.Ledger != d.binding.Ledger || private != d.private {
		d.epoch++
	}
	d.binding, d.private = binding, private
	d.expires = w.clock.Now().Add(3 * r.Period)
}

// The worker holds the exclusive state-root custody lock. Installed
// proofs are session-local, so only a verified download prefix survives
// restart. A rolled-back SQLite worker will rebuild its own derived index.
var retiredDemandFiles = []string{"demand.db-wal", "demand.db-shm", "demand.db-journal", "demand.db", "demand.index"}

func (w *worker) startDemand() {
	for _, name := range retiredDemandFiles {
		path := filepath.Join(w.cfg.Node.StateRoot, name)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("worker: cannot reclaim %s: %v", name, err)
		}
	}
	if err := w.chargeDemand(); err != nil {
		log.Printf("worker: cannot measure demand scratch: %v", err)
	}
}

func demandSize(root string) (uint64, error) {
	b, err := localfs.NewWriteBudget(root)
	if err != nil {
		return 0, err
	}
	for _, name := range append([]string{"demand.next"}, retiredDemandFiles...) {
		info, err := os.Stat(filepath.Join(root, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if err := b.Add(name, uint64(info.Size())); err != nil {
			return 0, err
		}
	}
	return b.Bytes, nil
}

func (w *worker) chargeDemand() error {
	size, err := demandSize(w.cfg.Node.StateRoot)
	if err == nil {
		files.SetDemandBytes(w.cfg.Sweeper, size)
	}
	return err
}

// An ordinary check-in can advance the round while an admitted read is
// running. Only a change of custody, policy or contact invalidates it.
func (w *worker) guardEviction(ctx context.Context, pairs []contract.DemandPair) contract.EvictionPermit {
	d := &w.demand
	d.mu.Lock()
	binding, epoch, private, expires := d.binding, d.epoch, d.private, d.expires
	d.mu.Unlock()
	// Only private mode could grant eviction locally. Shared cache eviction
	// stays fenced while a worker still follows an ended cluster.
	if !private || binding.Round == 0 || binding.Replayed || !w.clock.Now().Before(expires) ||
		len(pairs) == 0 || len(pairs) > contract.DemandBatch {
		return nil
	}
	used := make([]bool, len(pairs))
	return func(i int, remove func() error) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		if ctx.Err() != nil || i < 0 || i >= len(pairs) || used[i] || epoch != d.epoch || !w.clock.Now().Before(expires) || !w.clock.Now().Before(d.expires) {
			return nil
		}
		used[i] = true
		return remove()
	}
}
