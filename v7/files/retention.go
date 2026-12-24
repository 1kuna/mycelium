package files

import (
	"context"
	"errors"
	"log"
	"time"

	"mycelium/v7/contract"
)

// Sweep is one retention pass over the queue's store (MY-47). The queue
// condemns, in one transaction, every file no live or retained job,
// checkpoint or extension holds that was stored before the cutoff; this pass
// then removes their bytes outside any lock. A submit that names a condemned
// file is refused as retryable by the queue, and the client uploads again.
// Upload sessions idle since the cutoff expire too. retention 0 keeps
// everything but what the queue has dropped (Tx.DropFiles).
func Sweep(ctx context.Context, q contract.Queue, b contract.Blobs, retention time.Duration, clock contract.Clock) error {
	cutoff := time.Unix(0, 2) // just after store.Dropped
	if retention > 0 {
		cutoff = clock.Now().Add(-retention)
		if s, ok := b.(*Store); ok {
			s.expireUploads(cutoff)
		}
	}
	if ordered, ok := q.(interface {
		ExpireFiles(context.Context, time.Time) error
	}); ok {
		return ordered.ExpireFiles(ctx, cutoff)
	}
	local, ok := q.(contract.FileSweep)
	if !ok {
		return errors.New("queue has no retention driver")
	}
	refs, err := local.CondemnFiles(ctx, cutoff)
	if err != nil {
		return err
	}
	var errs []error
	removed := refs[:0]
	var bytes int64
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := b.Remove(ctx, ref); err != nil {
			errs = append(errs, err)
			continue
		}
		removed = append(removed, ref)
		bytes += ref.SizeBytes
	}
	if len(removed) > 0 {
		log.Printf("queue: file retention removed %d expired blobs (%d content bytes)", len(removed), bytes)
	}
	if len(refs) > 0 {
		errs = append(errs, local.FinishFileSweep(context.WithoutCancel(ctx), removed))
	}
	return errors.Join(errs...)
}
