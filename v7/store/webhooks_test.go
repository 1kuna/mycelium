package store

import (
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestSubmissionHeadsUseReceiverClassAndExactUTCExpiry(t *testing.T) {
	cutoff := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	db, err := Open(filepath.Join(t.TempDir(), "queue.db"), contract.NewFakeClock(cutoff))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Write(func(tx *Tx) error {
		// The older obligation has a class the receiver no longer accepts.
		// Different timestamp offsets used to be possible on disk.
		legacy := contract.SubmissionDelivery{
			Payload: contract.SubmissionWebhook{ID: "legacy", Project: "p", Class: "experiment",
				SubmittedAt: cutoff.In(time.FixedZone("offset", 2*60*60))},
			ReceiverName: "watch", Outcome: contract.WebhookOutcome{Failures: 5},
		}
		newer := legacy
		newer.Payload.ID, newer.Payload.Class = "newer", "production"
		newer.Payload.SubmittedAt = cutoff.Add(time.Nanosecond)
		if err := tx.Put(SubmissionDeliveries, newer.Payload.ID, newer); err != nil {
			return err
		}
		if err := tx.Put(SubmissionDeliveries, legacy.Payload.ID, legacy); err != nil {
			return err
		}
		return tx.Put(Receivers, "p/watch", contract.Receiver{Event: contract.EventSubmitted, Class: "production"})
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Read(func(tx *Tx) error {
		heads, oldest, _, err := tx.SubmissionHeads(cutoff.Add(contract.WebhookRetention))
		if err != nil {
			return err
		}
		if len(heads) != 1 || heads[0].Payload.ID != "newer" || oldest == nil || oldest.Payload.ID != "legacy" {
			t.Fatalf("heads=%+v oldest=%+v", heads, oldest)
		}
		n, err := tx.FailedSubmissions(cutoff)
		if err == nil && n != 1 {
			t.Fatalf("counted %d retrying submissions after cutoff, want 1", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
