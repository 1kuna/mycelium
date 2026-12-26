package core

import (
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestPruneDrainsExpiredCompletionReceipts(t *testing.T) {
	env := newEnv(t)
	cutoff := env.clock.Now().Add(-contract.WebhookRetention)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range pruneBatch + 2 {
			at := cutoff
			if i == pruneBatch+1 {
				at = at.Add(time.Nanosecond)
			}
			j := store.Job{ID: fmt.Sprintf("finished-%03d", i), Spec: spec("example"), State: contract.StateSucceeded, FinishedAt: &at, Notify: "done"}
			if err := tx.PutJob(&j); err != nil {
				return err
			}
			if err := tx.RecordCompletion(j.ID, contract.WebhookOutcome{Delivered: true}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	must(t, env.q.PruneRecords(t.Context()))
	rows := 0
	must(t, env.q.db.Read(func(tx *store.Tx) error {
		return tx.Scan(store.CompletionDeliveries, "", nil, func(id string, _ []byte) error {
			rows++
			if id != fmt.Sprintf("finished-%03d", pruneBatch+1) {
				t.Errorf("expired receipt %s survived the pass", id)
			}
			return nil
		})
	}))
	if rows != 1 {
		t.Errorf("retained %d receipts, want the one still inside its retry window", rows)
	}
}
