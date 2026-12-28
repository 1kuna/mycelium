package files

import (
	"context"
	"errors"
	"log"
	"time"

	"mycelium/v7/contract"
)

// Sweep is one retention pass over the queue's store. The queue
// condemns unheld files past the cutoff or eligible for early removal;
// this pass then removes their bytes outside any queue lock. The queue asks
// a submitter that names a condemned file to retry by uploading it again.
// Upload sessions idle since the cutoff expire too. retention 0 keeps
// everything but files eligible for early removal.
func Sweep(ctx context.Context, q contract.Queue, b contract.Blobs, retention time.Duration, now time.Time) error {
	cutoff := time.Unix(0, 2) // just after the legacy drop timestamp
	if retention > 0 {
		cutoff = now.Add(-retention)
		if s, ok := b.(*Store); ok {
			s.expireUploads(cutoff)
		}
	}
	local, ok := q.(contract.FileSweep)
	if !ok {
		return errors.New("queue has no retention driver")
	}
	refs, err := local.CondemnFiles(ctx, cutoff)
	if err != nil {
		return err
	}
	if err := contract.Confirm(q); err != nil {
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
