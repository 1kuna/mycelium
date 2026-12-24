package core

import (
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// loadMove reads the move that brought this queue its records.
func (q *Queue) loadMove(tx *store.Tx) error {
	var move contract.QueueMoveRecord
	if ok, err := tx.Get(store.Settings, contract.SettingQueueMove, &move); err != nil || !ok {
		return err
	}
	if !move.Valid(move.SealKey, move.Cluster, 1) {
		return errors.New("core: the queue move is not signed by the cluster it names")
	}
	if id := contract.QueueID(q.db.ID()); move.Queue != id {
		return fmt.Errorf("core: this is queue %s, and the cluster's machines moved to queue %s", id, move.Queue)
	}
	q.moved = &move.QueueMove
	return nil
}

const importCheckedSetting = "queue.move.checked"

// checkImport refuses to open if the imported records lack what an attempt
// needs to cross: its worker would repeat log text, skip some, or lose the
// job. An expired attempt counts until it has ended, because its worker can
// return and recover it. The check runs until it passes once. After that the
// records are this queue's own, and it must not refuse to restart.
func (q *Queue) checkImport() error {
	if q.moved == nil {
		return nil
	}
	_, err := q.db.Write(func(tx *store.Tx) error {
		var checked bool
		if ok, err := tx.Get(store.Settings, importCheckedSetting, &checked); err != nil || ok {
			return err
		}
		for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
			a := q.attempts[id]
			if a.EndedAt != nil {
				continue
			}
			if m := q.machines[a.Machine]; a.Executable() && (m == nil || m.rec.Session == "") {
				return fmt.Errorf("core: attempt %s is live, and the import has no session for its machine %q", id, a.Machine)
			}
			if last, err := lastLog(tx, a.Ref); err != nil {
				return err
			} else if last != nil && last.End == 0 {
				return fmt.Errorf("core: attempt %s has not ended, and its last imported log row has no end offset", id)
			}
		}
		return tx.Put(store.Settings, importCheckedSetting, true)
	})
	return err
}

func lastLog(tx *store.Tx, ref contract.AttemptRef) (*store.LogRow, error) {
	return lastLogWhere(tx, ref, "")
}

// lastShown leaves out the tail of a job whose result never came.
func lastShown(tx *store.Tx, ref contract.AttemptRef) (*store.LogRow, error) {
	return lastLogWhere(tx, ref, " AND json_extract(data,'$.tail') IS NULL")
}

func lastLogWhere(tx *store.Tx, ref contract.AttemptRef, and string) (last *store.LogRow, err error) {
	err = tx.Scan(store.Logs, "job=? AND json_extract(data,'$.attempt')=?"+and+" ORDER BY n DESC LIMIT 1", []any{ref.Job, ref.Attempt},
		func(_ string, data []byte) error { return unmarshal(data, &last) })
	return last, err
}

// follower is a machine that still sends numbered rounds.
type follower struct {
	since  time.Time
	rounds int
}

// answerMoved handles a numbered round meant for the queue this one
// continues. The worker learns only where to go and what became of its last
// round. It can't take a job until it moves, so it keeps none that it was
// never sent.
func (q *Queue) answerMoved(c contract.Checkin) (contract.CheckinReply, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	f := q.following[c.Machine]
	if f.rounds++; f.rounds == 1 {
		f.since = q.clock.Now()
	} else if f.rounds == 2 {
		log.Printf("queue: %s", unmoved(c.Machine))
	}
	if q.following == nil {
		q.following = map[string]follower{}
	}
	q.following[c.Machine] = f
	moved := contract.QueueMoved{QueueMove: *q.moved}
	if m := q.machines[c.Machine]; m != nil {
		moved.Session = m.rec.Session
	}
	var unsent []string
	for id, a := range q.attempts {
		if a.Machine == c.Machine && a.Unsent && a.Live() && a.Executable() {
			unsent = append(unsent, id)
		}
	}
	if len(unsent) > 0 {
		slices.Sort(unsent)
		if err := q.tx(func(w *txn) error {
			for _, id := range unsent {
				q.withdrawGrant(w, w.attemptOr(id), c, nil, "worker still follows the ended queue")
			}
			return nil
		}); err != nil {
			return contract.CheckinReply{}, err
		}
	}
	return contract.CheckinReply{Moved: &moved}, nil
}

func unmoved(machine string) string {
	return machine + " was told to move to this queue and has not. Its worker needs this queue's release, or is switched off"
}

func (q *Queue) moveAlerts() (out []contract.Alert) {
	for _, id := range slices.Sorted(maps.Keys(q.following)) {
		if f := q.following[id]; f.rounds > 1 {
			out = append(out, contract.Alert{Code: contract.AlertQueueMovePending, Owner: contract.OwnerOperator, Machine: id, Since: f.since, Text: unmoved(id)})
		}
	}
	return out
}
