package core

import (
	"encoding/json"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

const custodyModelVersion = "core.attempt-custody-v1"

// migrateCustody translates the old inferred-release rows once, before
// serving. New transactions use exact release and the expiry state.
func (q *Queue) migrateCustody() error {
	_, err := q.db.Write(func(tx *store.Tx) error {
		var done bool
		if _, err := tx.Get(store.Settings, custodyModelVersion, &done); err != nil || done {
			return err
		}
		// A restart inferred release from session turnover. A legacy timeout
		// required a separate reconciliation mark. A duplicate, by contrast,
		// was released only by exact cleanup or an unsent withdrawal.
		const inferred = `coalesce(json_extract(data, '$.cause.code'), '') = '' AND (
			(json_extract(data, '$.cause.operation') = 'worker' AND json_extract(data, '$.cause.class') = 'restart') OR
			(json_extract(data, '$.cause.operation') = 'machine' AND json_extract(data, '$.cause.class') = 'lost' AND
			 coalesce(json_extract(data, '$.loss_reconciled'), 0) = 0))`
		var rows []*store.Attempt
		err := tx.Attempts(inferred, nil, func(a *store.Attempt) error {
			if a.EndedAt != nil && !a.Unsent {
				rows = append(rows, a)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, a := range rows {
			a.Released = false
			if err := migrateLegacyExpiry(tx, a); err != nil {
				return err
			}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
		}
		return tx.Put(store.Settings, custodyModelVersion, true)
	})
	return err
}

// A legacy timeout can be provisional only if it was the last start ever
// offered, its job is still eligible, and its charge can be identified.
// A historical replacement or outcome stays fenced.
func migrateLegacyExpiry(tx *store.Tx, a *store.Attempt) error {
	if a.Cause.Operation != "machine" || a.Outcome != contract.OutcomeHostFault || a.Stop != nil {
		return nil
	}
	j, err := tx.Job(a.Ref.Job)
	if err != nil || j == nil || j.CancelledAt != nil || j.Pause != nil ||
		j.State != contract.StateQueued && j.State != contract.StateRunning {
		return err
	}
	later := false
	err = tx.Attempts("job = ?", []any{j.ID}, func(other *store.Attempt) error {
		later = later || other.Ref.Attempt > a.Ref.Attempt && !other.Unsent
		return nil
	})
	if err != nil || later {
		return err
	}
	var observation string
	var run time.Duration
	match := 0
	err = tx.Scan(store.Observations, "at = ?", []any{a.EndedAt.UnixNano()}, func(id string, data []byte) error {
		var o contract.Observation
		if err := json.Unmarshal(data, &o); err != nil {
			return err
		}
		if o.Job == j.ID && o.Machine == a.Machine && o.Variant == a.VariantKey && o.Outcome == a.Outcome {
			match++
			observation, run = id, o.Run
		}
		return nil
	})
	if err != nil || match != 1 {
		return err
	}
	var use store.Use
	if run > 0 {
		found, err := tx.Get(store.Usage, j.Spec.Project, &use)
		if err != nil || !found {
			return err
		}
	}
	if !reverseLegacyCharge(j, a, &use, run) {
		return nil
	}
	if run > 0 {
		if err := tx.Put(store.Usage, j.Spec.Project, use); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(store.Observations, "n = ?", observation); err != nil {
		return err
	}
	return tx.PutJob(j)
}

func reverseLegacyCharge(j *store.Job, a *store.Attempt, use *store.Use, run time.Duration) bool {
	if a.StartedAt != nil {
		if j.Losses == 0 || j.Spec.Class == "production" && j.InfraRetries == 0 {
			return false // the historical debit cannot be attributed to this row
		}
		j.Losses--
		if j.Spec.Class == "production" {
			j.InfraRetries--
		}
	}
	if run > 0 {
		charge := decay(store.Use{At: *a.EndedAt, Seconds: slotSeconds(a, run)}, use.At)
		use.Seconds = max(0, use.Seconds-charge.Seconds)
	}
	if j.Attempt == a.Ref.Attempt {
		j.State, j.Cause = contract.StateQueued, nil
	}
	a.ExpiredAt, a.EndedAt, a.Outcome, a.Cause = a.EndedAt, nil, "", nil
	return true
}
