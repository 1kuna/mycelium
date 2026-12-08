package files

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// Sweep is one retention pass over the queue's store (MY-47). The queue
// condemns, in one transaction, every file no live or retained job,
// checkpoint or extension holds that was stored before the cutoff; this pass
// then removes their bytes outside any lock. A submit that names a condemned
// file is refused as retryable by the queue, and the client uploads again.
// Upload sessions idle since the cutoff expire too. retention 0 keeps
// everything.
func Sweep(ctx context.Context, q contract.Queue, b contract.Blobs, retention time.Duration, clock contract.Clock) error {
	if retention <= 0 {
		return nil
	}
	cutoff := clock.Now().Add(-retention)
	if s, ok := b.(*Store); ok {
		s.expireUploads(cutoff)
	}
	refs, err := q.CondemnFiles(ctx, cutoff)
	if err != nil {
		return err
	}
	var errs []error
	for _, ref := range refs {
		if err := b.Remove(ctx, ref); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Mirror copies accepted checkpoints from the queue's store to a NAS root,
// as checkpoints/JOB/generation-N/... with checkpoint.json (the accepted
// FileCheckpoint) written last. The NAS is never required: the store stays
// the authority, and the mirror is a second copy for recovery.
type Mirror struct {
	b    contract.Blobs
	root string
	mu   sync.Mutex
	done map[string]int64 // job -> generation known mirrored
}

// NewMirror mirrors into nasRoot.
func NewMirror(b contract.Blobs, nasRoot string) *Mirror {
	return &Mirror{b: b, root: nasRoot, done: map[string]int64{}}
}

// Pass mirrors every newer accepted checkpoint in v, and removes the
// folder of a job whose retained files expired. It reads the store and
// writes the NAS, so it runs beside the queue, never under its lock.
func (m *Mirror) Pass(ctx context.Context, v contract.View) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	for _, j := range v.Jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		dir := filepath.Join(m.root, "checkpoints", j.ID)
		if !cleanName(j.ID) || strings.Contains(j.ID, "/") {
			continue
		}
		if j.State.Terminal() && j.FilesExpired {
			if err := os.RemoveAll(dir); err != nil {
				errs = append(errs, err)
			}
			delete(m.done, j.ID)
			continue
		}
		if j.ResumeFiles == nil {
			continue
		}
		if err := m.mirror(ctx, dir, j.ID, *j.ResumeFiles); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *Mirror) mirror(ctx context.Context, dir, job string, cp contract.FileCheckpoint) error {
	known, ok := m.done[job]
	if !ok {
		var prior contract.FileCheckpoint
		if data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json")); err == nil && json.Unmarshal(data, &prior) == nil {
			known = prior.Generation
		}
		m.done[job] = known
	}
	if cp.Generation <= known {
		return nil
	}
	for name, ref := range cp.Files {
		if !cleanName(name) {
			return ErrIntegrity
		}
		dest := filepath.Join(dir, filepath.FromSlash(name))
		if info, err := os.Stat(dest); err == nil && info.Size() == ref.SizeBytes {
			continue // names are per generation, so equal names hold equal bytes
		}
		r, err := m.b.Open(ctx, ref)
		if err != nil {
			return err
		}
		err = copyVerified(r, dest, ref)
		r.Close()
		if err != nil {
			return err
		}
	}
	data, _ := json.Marshal(cp)
	if err := writeAtomic(filepath.Join(dir, "checkpoint.json"), data); err != nil {
		return err
	}
	m.done[job] = cp.Generation
	keep := contract.CheckpointGenerationDir + strconv.FormatInt(cp.Generation, 10)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), contract.CheckpointGenerationDir) && e.Name() != keep {
			os.RemoveAll(filepath.Join(dir, e.Name()))
		}
	}
	return nil
}
