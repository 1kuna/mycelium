package core

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The first step of every decision persists its clock. A seed with no
// decisions has no elapsed retention time we can prove.
func activationClock(v *paged.View) (time.Time, error) {
	var stamp int64
	err := readJSON(v, demandClock, &stamp)
	if errors.Is(err, paged.ErrMissing) {
		return time.Unix(0, 0).UTC(), nil
	}
	return time.Unix(0, stamp).UTC(), err
}

type expiredDelivery struct {
	id    string
	row   int64
	table string
}

type activationExpiry struct {
	jobs       []expiringJob
	fold       observationFold
	bindings   []int64
	deliveries []expiredDelivery
	workerKeys []paged.Key
	deleted    map[string]bool
}

func (x *activation) report(out io.Writer, now time.Time) {
	var ids []string
	for id := range x.expiry.deleted {
		ids = append(ids, "job/"+id)
	}
	for _, row := range x.expiry.bindings {
		ids = append(ids, fmt.Sprintf("submission/%d", row))
	}
	for _, row := range x.expiry.fold.rows {
		ids = append(ids, fmt.Sprintf("observation/%d", row))
	}
	for _, d := range x.expiry.deliveries {
		ids = append(ids, d.table+"/"+d.id)
	}
	slices.Sort(ids)
	fmt.Fprintf(out, "as_of=%s would_delete=%d ids=%s\n", now.Format(time.RFC3339Nano), len(ids), strings.Join(ids, ","))
}

// Retention is a reachability decision. Start with live and recent records,
// including custody and deletion receipts. A retained piece keeps its whole
// family, and every reference from a retained record must still resolve.
func (x *activation) classify(v *paged.View, keep map[string]bool, attempts map[contract.AttemptRef]bool, failures activationFailures) error {
	byDigest := map[[32]byte]string{}
	edges := map[string][]string{}
	for _, row := range x.rows {
		byDigest[sha256.Sum256([]byte(row.id))] = row.id
	}
	for _, row := range x.rows {
		for i, link := range row.links {
			if id := byDigest[link]; id != "" {
				edges[row.id] = append(edges[row.id], id)
				if i == 0 {
					edges[id] = append(edges[id], row.id)
				}
			}
		}
		for _, child := range row.children {
			edges[row.id] = append(edges[row.id], child)
			edges[child] = append(edges[child], row.id)
		}
	}
	var pending []string
	for id := range keep {
		pending = append(pending, id)
	}
	for len(pending) != 0 {
		id := pending[0]
		pending = pending[1:]
		for _, target := range edges[id] {
			if !keep[target] {
				keep[target] = true
				pending = append(pending, target)
			}
		}
	}
	x.expiry.deleted = map[string]bool{}
	retained := x.rows[:0]
	for _, row := range x.rows {
		if keep[row.id] {
			retained = append(retained, row)
			continue
		}
		d := detachedJob{ID: row.id, row: row.row, Ranges: row.assets}
		d.addRowRanges()
		x.expiry.jobs = append(x.expiry.jobs, expiringJob{row: row.row, detached: &d, finished: row.finished})
		x.expiry.deleted[row.id] = true
		delete(failures, row.id)
		// The previous prune could remove an attempt row before its
		// advertisement, receipt and log cursor. Their keys are hashed.
		for i := 1; i <= row.granted; i++ {
			ref := contract.AttemptRef{Job: row.id, Attempt: i}
			if attempts[ref] {
				continue
			}
			id := store.AttemptID(ref)
			x.expiry.workerKeys = append(x.expiry.workerKeys, workerKey(workerLaunch, id),
				workerKey(workerReceipt, completePrefix+id), workerKey(workerLog, id+"/combined"))
		}
	}
	x.rows = retained
	for ref := range attempts {
		if x.expiry.deleted[ref.Job] {
			delete(attempts, ref)
		}
	}
	return v.Context().Err()
}

// Delivery control, target and prefix were vulnerable to legacy job-row
// collisions. The obligation itself carries its identity and expiry.
func expiredObligation(v *paged.View, table string, row int64, id string, now time.Time) (bool, error) {
	key := store.Column(table, row, "data")
	if table == store.SubmissionDeliveries {
		var d contract.SubmissionDelivery
		if err := readJSON(v, key, &d); err != nil {
			return false, err
		}
		if d.Payload.ID != id || d.Payload.SubmittedAt.IsZero() {
			return false, paged.ErrCorrupt
		}
		return d.Outcome.Settled() || !now.Before(d.Payload.Expires()), nil
	}
	var outcome contract.WebhookOutcome
	if err := readJSON(v, key, &outcome); err != nil {
		return false, err
	}
	if outcome.Settled() {
		return true, nil
	}
	finished, err := deliveryColumn(v, table, row, "finished")
	if err != nil || finished == "" {
		return false, err
	}
	at, err := time.Parse(time.RFC3339Nano, finished+"Z")
	return !now.Before(at.Add(contract.WebhookRetention)), err
}
