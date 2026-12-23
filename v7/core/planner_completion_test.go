package core

import (
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Only project opportunities have durable endpoints. A later plan can
// replace a defect or a legitimate wait without preserving its duration.
func replayOpportunities(t *testing.T, v *paged.View, from, until time.Time) error {
	if cutoff := until.Add(-contract.CapacityWindow); from.Before(cutoff) {
		from = cutoff
	}
	closed, err := (queueView{pin: v}).capacityHistory(from, until)
	if err != nil {
		return err
	}
	var history planHistory
	if err := readJSON(v, planKey, &history); err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	view := contract.View{At: until, CapacityHistory: closed, CapacitySpells: history.Spells}
	byHost := view.OpportunityHours("", from)
	var hours float64
	for _, h := range byHost {
		hours += h
	}
	t.Logf("recorded project opportunities over %s: %.6f slot-hours on %d machines", until.Sub(from), hours, len(byHost))
	return nil
}

// Count submissions once, including fan-out and pipeline parents. The live
// index includes blocked and paused work absent from the planner's ranking.
type replayCohort map[string]bool

func openingCohort(v *paged.View) (replayCohort, error) {
	live := replayCohort{}
	err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return err
		}
		live[id] = true
		return nil
	})
	return live, err
}

type completionReport struct {
	opening, arrivals, succeeded, cancelled, failed, pending int
	last                                                     time.Time
}

func (r completionReport) elapsed(from time.Time) string {
	if r.succeeded == 0 || r.succeeded != r.opening+r.arrivals || r.last.Before(from) {
		return "unavailable"
	}
	return r.last.Sub(from).String()
}

func (r *completionReport) read(v *paged.View, live replayCohort, start, end int64) error {
	cohort := maps.Clone(live)
	seen := start
	err := planRowsAfter(v, store.Ledger, store.AfterRow(store.Ledger, start), func(pin *paged.View, row int64) error {
		if row != seen+1 {
			return fmt.Errorf("incomplete replay window: missing ledger row %d", seen+1)
		}
		seen = row
		id, err := deliveryColumn(pin, store.Ledger, row, "job")
		if err != nil {
			return err
		}
		if _, found := cohort[id]; found {
			return nil
		}
		// A late release for an already terminal job is not an arrival.
		first, err := firstRow(v, store.Ledger, "job", id)
		if err != nil {
			return err
		}
		if first == 0 || first > row {
			return errors.New("inconsistent replay ledger index")
		}
		cohort[id] = first == row
		return nil
	})
	if err != nil {
		return err
	}
	if seen != end {
		return errors.New("incomplete replay window: ledger counter disagrees with retained history")
	}
	for id, include := range cohort {
		if !include {
			continue
		}
		j, err := loadControl(v, id)
		if err != nil {
			return err
		}
		if j.Parent != "" || j.Pipeline != nil {
			continue
		}
		if live[id] {
			r.opening++
		} else {
			r.arrivals++
		}
		switch j.State {
		case contract.StateSucceeded:
			if j.FinishedAt == nil || j.FinishedAt.IsZero() {
				return errors.New("accepted submission lacks finish time")
			}
			r.succeeded++
			if j.FinishedAt.After(r.last) {
				r.last = *j.FinishedAt
			}
		case contract.StateCancelled:
			r.cancelled++
		case contract.StateFailed:
			r.failed++
		default:
			r.pending++
		}
	}
	return nil
}

func TestReplayCompletion(t *testing.T) {
	t.Parallel()
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			checkReplayCompletion(t, partial)
		})
	}
}

func checkReplayCompletion(t *testing.T, partial bool) {
	source := newEnv(t)
	first := source.submit(spec("running"))
	ref := source.start("m1", "s1")
	from := source.clock.Now()
	source.clock.Advance(time.Minute)
	must(t, source.complete("m1", "s1", ref, true, contract.OutcomeAccepted, nil))
	source.submit(spec("next"))
	ref = source.start("m1", "s1")
	source.clock.Advance(time.Minute)
	must(t, source.complete("m1", "s1", ref, true, contract.OutcomeAccepted, nil))
	if partial {
		waiting := spec("waiting")
		waiting.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		source.submit(waiting)
		cancel := source.submit(spec("withdrawn"))
		_, err := source.q.Cancel(source.ctx, cancel.ID)
		must(t, err)
	}
	e, _, _ := migrateCommands(t, source)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		live, err := openingCohort(v)
		if err != nil || (partial && len(live) != 3) || (!partial && len(live) != 0) {
			t.Fatalf("live jobs %d, err %v", len(live), err)
		}
		var end replayCursor
		must(t, end.read(v))
		start, err := firstRow(v, store.Ledger, "job", first.ID)
		must(t, err)
		var report completionReport
		must(t, report.read(v, replayCohort{first.ID: true}, start, end.ledger))
		if report.opening != 1 || report.succeeded != 2 {
			t.Fatalf("cohort %+v", report)
		}
		if !partial && (report.arrivals != 1 || report.elapsed(from) != "2m0s") {
			t.Fatalf("complete cohort %+v", report)
		}
		if partial && (report.arrivals != 3 || report.pending != 1 || report.cancelled != 1 || report.elapsed(from) != "unavailable") {
			t.Fatalf("incomplete cohort %+v", report)
		}
		if report.last.Sub(from) != 2*time.Minute {
			t.Fatalf("last accepted %v", report.last)
		}
		return nil
	}))
}
