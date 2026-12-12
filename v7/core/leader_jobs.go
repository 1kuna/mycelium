package core

import (
	"context"
	"encoding/json"
	"errors"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// ReadIndex precedes the local snapshot. The snapshot can be newer, but
// must still match this term's published memory. The projection releases
// q.mu before reading history, pieces, logs or ledger rows on the same tx.
// Neither that work nor the portability callback occupies the Raft owner.
func currentJob[T any](ctx context.Context, l *Leader, id string, project func(queueView, *store.Job) (T, error)) (T, error) {
	var zero, out T
	if _, err := l.read(ctx, func(*store.Tx) ([]byte, error) { return nil, nil }); err != nil {
		return zero, err
	}
	err := l.driver.LocalSnapshot(func(tx *store.Tx) error {
		l.q.mu.Lock()
		if err := l.checkImage(tx); err != nil {
			l.q.mu.Unlock()
			return err
		}
		view := boundView(l.q, tx)
		j, err := view.find(id)
		if err != nil {
			l.q.mu.Unlock()
			return err
		}
		out, err = project(view, j)
		return err
	})
	if ctx.Err() != nil {
		return zero, ctx.Err()
	}
	if l.driver.LeaderTerm() != l.term {
		return zero, shared.ErrUnavailable
	}
	if err != nil {
		return zero, err
	}
	return out, nil
}

func (l *Leader) Job(ctx context.Context, id string) (contract.Job, error) {
	return currentJob(ctx, l, id, func(q queueView, j *store.Job) (contract.Job, error) {
		return q.readJob(j, nil)
	})
}

func (l *Leader) Logs(ctx context.Context, id string, after int64) ([]contract.Log, error) {
	return currentJob(ctx, l, id, func(q queueView, j *store.Job) ([]contract.Log, error) {
		q.mu.Unlock()
		return q.logs(j.ID, after)
	})
}

func (l *Leader) Ledger(ctx context.Context, id string, after, highWater, limit int) (contract.LedgerPage, error) {
	return currentJob(ctx, l, id, func(q queueView, j *store.Job) (contract.LedgerPage, error) {
		q.mu.Unlock()
		return q.ledger(j.ID, j.Queued, after, highWater, limit)
	})
}

// Keep only the exact ID in the receipt. A retry targets the same job
// even after its state changes or its original prefix becomes ambiguous.
func (l *Leader) changeJob(ctx context.Context, op store.Operation, fn func(decision) (*store.Job, error)) (contract.Job, error) {
	reply, err := l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		j, err := fn(d)
		if err != nil {
			return nil, err
		}
		return []byte(j.ID), nil
	})
	if err != nil {
		return contract.Job{}, err
	}
	return l.Job(ctx, string(reply.Value))
}

var errNeedsPreparation = errors.New("submission needs preparation")

func (l *Leader) Submit(ctx context.Context, request contract.SubmitRequest) (contract.Job, error) {
	op, r, err := ownRequest(ctx, "submit", request)
	if err != nil {
		return contract.Job{}, err
	}
	a := foldSubmission(r)
	// Check both retry identities before file I/O. A cancelled key may
	// need a real write even here. A miss rolls back without a proposal.
	job, err := l.changeJob(ctx, op, func(d decision) (*store.Job, error) {
		j, err := d.replay(a)
		if j == nil && err == nil {
			return nil, errNeedsPreparation
		}
		return j, err
	})
	if err != errNeedsPreparation {
		return job, err
	}
	prepErr := l.q.prepareSubmission(ctx, a)
	if r.Replicas && prepErr == nil {
		l.q.planMu.Lock()
		defer l.q.planMu.Unlock()
		l.q.refreshEstimator()
	}
	for {
		view := queueView{l.q, l.driver.LocalSnapshot}
		rows, err := view.producerRows(a.spec.After)
		if err != nil {
			return contract.Job{}, err
		}
		job, err := l.changeJob(ctx, op, func(d decision) (*store.Job, error) {
			if prepErr != nil {
				if j, err := d.replay(a); j != nil || err != nil {
					return j, err
				}
				return nil, prepErr
			}
			return d.admit(a, rows)
		})
		if err != errProducerChanged {
			return job, err
		}
	}
}

func (l *Leader) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	op, req, err := ownRequest(ctx, "pause", struct {
		ID      string
		Request contract.PauseJobRequest
	}{id, r})
	if err != nil {
		return contract.Job{}, err
	}
	return l.changeJob(ctx, op, func(d decision) (*store.Job, error) {
		return d.pauseJob(req.ID, req.Request)
	})
}

func (l *Leader) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	op, req, err := ownRequest(ctx, "resume", struct {
		ID      string
		Request contract.ResumeJobRequest
	}{id, r})
	if err != nil {
		return contract.Job{}, err
	}
	return l.changeJob(ctx, op, func(d decision) (*store.Job, error) {
		return d.resumeJob(req.ID, req.Request)
	})
}

func (l *Leader) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	op, _, err := ownRequest(ctx, "cancel", id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	return l.cancel(ctx, op, func(d decision) (contract.Cancellation, error) { return d.cancelID(id) })
}

func (l *Leader) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	op, _, err := ownRequest(ctx, "cancel-key", [2]string{project, key})
	if err != nil {
		return contract.Cancellation{}, err
	}
	return l.cancel(ctx, op, func(d decision) (contract.Cancellation, error) { return d.cancelKey(project, key) })
}

func (l *Leader) cancel(ctx context.Context, op store.Operation, fn func(decision) (contract.Cancellation, error)) (contract.Cancellation, error) {
	reply, err := l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		c, err := fn(d)
		if err != nil {
			return nil, err
		}
		return json.Marshal(c)
	})
	if err != nil {
		return contract.Cancellation{}, err
	}
	var c contract.Cancellation
	if err := json.Unmarshal(reply.Value, &c); err != nil {
		return contract.Cancellation{}, err
	}
	if c.JobID == nil {
		return c, nil
	}
	// Release evidence can advance after the first acknowledgement.
	return currentJob(ctx, l, *c.JobID, func(q queueView, j *store.Job) (contract.Cancellation, error) {
		defer q.mu.Unlock()
		return q.cancellation(j), nil
	})
}
