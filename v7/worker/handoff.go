package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// The check-in loop owns one outstanding round. Only the first round
// crosses a restart. Once its session is confirmed a successor can name
// that session directly, regardless of later replies lost in transit.
type workerRounds struct {
	number     uint64
	highest    uint64
	confirmed  uint64
	pending    *contract.Checkin
	freshUntil time.Time
}

type handoff struct {
	Cluster, Machine, Ledger, Session string
	Term                              uint64
	Pending                           *contract.Checkin `json:",omitempty"`
}

func (w *worker) handoffPath() string {
	return filepath.Join(w.cfg.Node.StateRoot, "handoff")
}

func (w *worker) loadHandoff() (string, error) {
	data, err := os.ReadFile(w.handoffPath())
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	var h handoff
	if err := json.Unmarshal(data, &h); err != nil {
		return "", fmt.Errorf("worker: read handoff: %w", err)
	}
	if h.Cluster != w.cfg.Cluster || h.Machine != w.cfg.Node.Host || h.Ledger == "" || h.Ledger != w.ledger || h.Session == "" {
		return "", errors.New("worker: handoff does not match cluster, machine or custody ledger")
	}
	if c := h.Pending; c != nil {
		if c.Machine != h.Machine || c.Ledger != h.Ledger || c.Session != h.Session || c.Round != 1 || c.Inventory == nil || !c.LedgerComplete {
			return "", errors.New("worker: invalid pending handoff")
		}
	} else if h.Term == 0 {
		return "", errors.New("worker: unconfirmed handoff")
	}
	w.rounds = workerRounds{highest: h.Term, confirmed: h.Term, pending: h.Pending}
	return h.Session, nil
}

func (w *worker) saveHandoff(session string, pending *contract.Checkin) error {
	data, err := json.Marshal(handoff{
		Cluster: w.cfg.Cluster, Machine: w.cfg.Node.Host, Ledger: w.ledger,
		Session: session, Term: w.rounds.highest, Pending: pending,
	})
	if err != nil {
		return err
	}
	return replaceFile(w.handoffPath(), data, w.syncFile)
}

func (w *worker) initLedger(dir string) (string, error) {
	var predecessor string
	if w.cfg.Cluster != "" {
		var err error
		if predecessor, err = w.loadHandoff(); err != nil {
			return "", err
		}
		if err := localfs.SyncParent(dir); err != nil {
			return "", err
		}
	} else if w.ledger != "" {
		return "", nil
	}
	if w.ledger == "" {
		w.ledger = w.session
	}
	// Also persist a ledger inherited from a standalone installation.
	return predecessor, replaceFile(filepath.Join(dir, ledgerName), []byte(w.ledger), w.syncFile)
}

func (w *worker) nextCheckin(ctx context.Context) (contract.Checkin, error) {
	var c contract.Checkin
	if w.rounds.pending == nil {
		c = w.checkin()
	}
	c.LedgerComplete = w.ledgerComplete()
	if !c.LedgerComplete {
		w.setLaunchReady(false)
		if w.cfg.Cluster != "" {
			return contract.Checkin{}, errors.New("worker: custody ledger unavailable")
		}
	}
	if w.rounds.pending != nil {
		retry := *w.rounds.pending
		retry.Retry = true
		return retry, nil
	}
	if c.LedgerComplete && len(w.legacyReleases) > 0 {
		probe, cancel := context.WithTimeout(ctx, w.currentPeriod())
		c.LegacyReleases = w.verifiedLegacyReleases(probe)
		cancel()
	}
	if w.cfg.Cluster == "" {
		return c, nil
	}
	c.Round = w.rounds.number + 1
	// Freeze nested sample and attempt data for a byte-identical retry.
	data, err := json.Marshal(c)
	if err != nil {
		return contract.Checkin{}, err
	}
	var frozen contract.Checkin
	if err := json.Unmarshal(data, &frozen); err != nil {
		return contract.Checkin{}, err
	}
	frozen.PreparationLog = c.PreparationLog // immutable, acknowledged by pointer
	if !w.saved {
		if err := w.saveHandoff(c.Session, &frozen); err != nil {
			return contract.Checkin{}, err
		}
	}
	w.rounds.pending = &frozen
	w.rounds.number = c.Round
	if !c.Sample.MemoryStale && w.clock.Now().After(w.rounds.freshUntil) {
		// The first intent write itself can outlast the capacity sample.
		frozen.Retry = true
	}
	return frozen, nil
}

// Confirm the successor before exposing any directives. If a previous
// process died mid-handoff, resolve its exact first round (committed or
// not) and take a fresh inventory under this process's own session.
func (w *worker) confirmRound(c contract.Checkin, reply contract.CheckinReply) error {
	b := reply.Binding
	if b == nil || b.Cluster != w.cfg.Cluster || b.Machine != c.Machine || b.Ledger != c.Ledger ||
		b.Session != c.Session || b.Round != c.Round || b.Term == 0 || b.Term < w.rounds.highest || !reply.CustodyProofs {
		return errors.New("worker: invalid replicated check-in reply")
	}
	w.rounds.highest = b.Term
	if !w.ledgerComplete() {
		w.setLaunchReady(false)
		return errors.New("worker: custody ledger changed during check-in")
	}
	if !w.saved || b.Term != w.rounds.confirmed {
		if err := w.saveHandoff(c.Session, nil); err != nil {
			return err
		}
		w.rounds.confirmed = b.Term
	}
	w.rounds.pending = nil
	w.saved = c.Session == w.session
	return nil
}
