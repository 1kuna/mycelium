package paged

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// Reads cancelled mid-step must leave no transaction open. Each interrupt
// that landed on a ROLLBACK kept a read open, and no checkpoint could pass
// it (12-14: the queue's WAL grew past 3 GB and every read slowed).
func TestCancelledReadsLeaveWALCheckpointable(t *testing.T) {
	s := open(t, t.TempDir())
	update(t, s, func(b *Batch) error {
		for j := range 300 {
			if err := put(b, Key{Space: Fact, Owner: uint64(j)}, strings.Repeat("x", 3000)); err != nil {
				return err
			}
		}
		return nil
	})
	if _, err := s.db.Exec("CREATE TABLE scratch(x BLOB)"); err != nil {
		t.Fatal(err)
	}
	cancelled, finished := 0, 0
	for range 400 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.IntN(4000))*time.Microsecond)
		err := s.Read(ctx, func(v *View) error {
			return v.ReadStep(func(step *View) error {
				var after Key
				for range 300 {
					r, err := step.Seek(after)
					if err != nil {
						return err
					}
					after = r.Key
					after.Ordinal++
				}
				return nil
			})
		})
		cancel()
		switch {
		case err == nil:
			finished++
		case errors.Is(err, context.DeadlineExceeded):
			cancelled++
		default:
			t.Fatal(err)
		}
		if _, err := s.db.Exec("INSERT INTO scratch VALUES(randomblob(8192))"); err != nil {
			t.Fatal(err)
		}
	}
	var busy, frames, done int64
	if err := s.db.QueryRow("PRAGMA wal_checkpoint(PASSIVE)").Scan(&busy, &frames, &done); err != nil {
		t.Fatal(err)
	}
	if cancelled == 0 || finished == 0 || done != frames {
		t.Fatalf("%d cancelled and %d finished reads; a reader still pins the WAL: %d of %d frames checkpointed", cancelled, finished, done, frames)
	}
	t.Logf("%d cancelled and %d finished reads, %d of %d frames checkpointed", cancelled, finished, done, frames)
}
