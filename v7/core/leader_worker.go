package core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// One receipt per machine survives inventory removal. Only evidence of
// reconciliation can be replayed. Actions belong to the original call.
type checkinReceipt struct {
	Ledger                    string
	Retired                   []string
	ReleaseAcks, DeletionAcks []contract.AttemptRef
}

const checkinPrefix = "checkin/"

const completePrefix = "complete/"

// Complete has a natural retry identity: one immutable result per attempt.
// A conflicting result cannot replace that receipt, even after a rebind.
func (l *Leader) Complete(ctx context.Context, request contract.AttemptResult) error {
	op, r, err := ownRequest(ctx, "complete", request)
	if err != nil {
		return err
	}
	op.ID, op.Session, op.Round = completePrefix+store.AttemptID(r.Ref), "result", 1
	var epoch uint64
	var files contract.FileManifest
	var statErr error
	for {
		reply, err := l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
			settled, err := d.publicationFence(r.Ref, r.Machine, r.Session)
			if err != nil {
				return nil, err
			}
			if settled {
				return []byte("stale"), nil
			}
			if files == nil {
				epoch = d.epoch
				return nil, errNeedsPreparation
			}
			return nil, d.complete(r, epoch, files, statErr)
		})
		if err == errNeedsPreparation {
			// A receipt hit skips even the file checks. Re-enter the owner
			// after verification to check custody and retention again.
			files = resultFiles(r)
			statErr = l.q.statAll(ctx, "outputs", true, files)
			continue
		}
		if errors.Is(err, store.ErrOperationConflict) || err == nil && string(reply.Value) == "stale" {
			return contract.ErrStale
		}
		return err
	}
}

func (q *Queue) loadCheckins(tx *store.Tx) error {
	return tx.Scan("receipts", "id GLOB ?", []any{checkinPrefix + "*"}, func(id string, data []byte) error {
		var r store.Receipt
		if err := json.Unmarshal(data, &r); err != nil {
			return err
		}
		if r.Round == 0 {
			return nil
		}
		var saved checkinReceipt
		if err := json.Unmarshal(r.Outcome, &saved); err != nil {
			return err
		}
		machine := strings.TrimPrefix(id, checkinPrefix)
		b := q.contacts[machine]
		if r.ID != id || r.Session == "" || saved.Ledger == "" ||
			b.session != "" && (b.session != r.Session || b.ledger != saved.Ledger) {
			return errors.New("core: inconsistent check-in binding")
		}
		b.session, b.ledger, b.round, b.retired = r.Session, saved.Ledger, r.Round, saved.Retired
		q.contacts[machine] = b
		return nil
	})
}

func (b machineContact) admits(c contract.Checkin) bool {
	if b.ledger != "" && b.ledger != c.Ledger {
		return false
	}
	if b.session == c.Session {
		return c.Round > b.round
	}
	return (b.session == "" || c.PreviousSession == b.session) &&
		!slices.Contains(b.retired, c.Session) && !slices.Contains(b.previous, c.Session)
}

type roundArrival struct {
	round uint64
	at    time.Time
}

// The writer can be stalled on another proposal. A prospective round
// protects custody from its first arrival only, including on timeout.
func (q *Queue) noteRound(c contract.Checkin) time.Time {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	now := q.clock.Now()
	b, ok := q.contacts[c.Machine]
	if !ok || !b.admits(c) {
		return now
	}
	if seen := b.seen[c.Session]; c.Round <= seen.round {
		return seen.at
	}
	if b.seen == nil {
		b.seen = make(map[string]roundArrival)
	}
	b.seen[c.Session] = roundArrival{c.Round, now}
	b.arrived = now
	q.contacts[c.Machine] = b
	return now
}

// Recheck on the owner. A competing round or successor may have committed
// since arrival. Keep retired sessions after the worker clears Previous.
func (q *Queue) advanceRound(c contract.Checkin) (checkinReceipt, error) {
	q.contactMu.Lock()
	b := q.contacts[c.Machine]
	q.contactMu.Unlock()
	if !b.admits(c) {
		return checkinReceipt{}, apiErr(409, contract.CodeMachineSessionConflict, "stale worker session or check-in round")
	}
	retired := b.retired
	if b.round == 0 {
		retired = slices.Clone(b.previous)
	}
	if b.session != "" && b.session != c.Session {
		retired = append(slices.Clone(retired), b.session)
	}
	return checkinReceipt{Ledger: c.Ledger, Retired: retired}, nil
}

func (l *Leader) Checkin(ctx context.Context, request contract.Checkin) (contract.CheckinReply, error) {
	if request.Machine == "" || request.Session == "" || request.Ledger == "" || request.Round == 0 {
		return contract.CheckinReply{}, fieldErr(contract.CodeRequestInvalid, "checkin", "replicated check-in requires machine, session, ledger and round")
	}
	if err := ctx.Err(); err != nil {
		return contract.CheckinReply{}, err
	}
	// The retry flag describes this delivery. Hash the original inventory
	// so a lost reply still matches its receipt, even across an election.
	retry := request.Retry
	request.Retry = false
	op, c, err := ownRequest(ctx, "checkin", request)
	if err != nil {
		return contract.CheckinReply{}, err
	}
	op.ID, op.Session, op.Round = checkinPrefix+c.Machine, c.Session, c.Round
	if retry {
		c.Sample.MemoryStale = true
	}
	q := l.q
	arrived := q.noteRound(c)
	var reply contract.CheckinReply
	var saved checkinReceipt
	var changed bool
	result, err := l.commit(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		var err error
		saved, err = q.advanceRound(c)
		if err != nil {
			return nil, err
		}
		changed, err = d.reconcileCheckin(c, q.clock.Now(), &reply)
		if err != nil {
			return nil, err
		}
		saved.ReleaseAcks, saved.DeletionAcks = reply.ReleaseAcks, reply.DeletionAcks
		return json.Marshal(saved)
	}, func() {
		q.contactMu.Lock()
		b := q.contacts[c.Machine]
		if b.session != c.Session {
			b.arrived = time.Time{}
			b.seen = nil
		}
		b.session, b.ledger, b.previous = c.Session, c.Ledger, q.machines[c.Machine].rec.Previous
		b.round, b.retired = c.Round, saved.Retired
		q.contacts[c.Machine] = b
		q.contactMu.Unlock()
		q.publishCheckin(c, arrived, changed, &reply)
		m := q.machines[c.Machine]
		for _, r := range c.Attempts {
			if r.Phase == contract.PhaseRefused && r.Cause.ReservationSuperseded() {
				m.replanRAM = true
			}
		}
		if m.replanRAM && !c.Sample.MemoryStale {
			m.replanRAM = false
			go l.replan()
		}
	})
	if errors.Is(err, store.ErrOperationConflict) {
		return contract.CheckinReply{}, apiErr(409, contract.CodeMachineSessionConflict, "stale or conflicting worker round")
	}
	if err != nil {
		return contract.CheckinReply{}, err
	}
	if result.Replayed {
		if err := json.Unmarshal(result.Value, &saved); err != nil {
			return contract.CheckinReply{}, err
		}
		reply.ReleaseAcks, reply.DeletionAcks = saved.ReleaseAcks, saved.DeletionAcks
		reply.Period, reply.CustodyProofs = busyPeriod, true
	}
	reply.Binding = &contract.CheckinBinding{
		Cluster: l.driver.Cluster(), Term: l.term, Machine: c.Machine, Ledger: c.Ledger,
		Session: c.Session, Round: c.Round, Replayed: result.Replayed,
	}
	return reply, nil
}
