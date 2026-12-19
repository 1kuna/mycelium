package core

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Use the grant's route and queue clock for prediction. The worker duration
// is the label, never a feature. A first-root grant has no available prefix
// at grant time, but its result can still teach later grants.
type replayRun struct {
	at      time.Time
	variant contract.Variant
	result  contract.Observation
}

type durationErrors struct {
	known    int
	absolute float64
}

func (e *durationErrors) add(estimate, actual time.Duration) {
	if estimate != contract.Unknown {
		e.known++
		e.absolute += (estimate - actual).Abs().Seconds()
	}
}

func (e durationErrors) String() string {
	if e.known == 0 {
		return "0 known, MAE unavailable"
	}
	return fmt.Sprintf("%d known, MAE %.3fs", e.known, e.absolute/float64(e.known))
}

func replayDurations(t *testing.T, dir string, first paged.Root, from time.Time, baseline *learn.State, openingCount int) error {
	return paged.ReadBackup(t.Context(), dir, func(v *paged.View) error {
		last := v.Root()
		if last.Cluster != first.Cluster || last.Sequence <= first.Sequence {
			return errors.New("replay requires a later projection from the same cluster")
		}
		var clock int64
		if err := readJSON(v, decisionClock, &clock); err != nil {
			return err
		}
		until := time.Unix(0, clock).UTC()
		if !until.After(from) {
			return errors.New("replay end must follow the starting clock")
		}
		var report durationReport
		if err := report.read(v, from, until, baseline, openingCount); err != nil {
			return err
		}
		t.Logf("duration window %s to %s, accepted %d, already granted %d, eligible %d, matched opening %s, matched rolling %s, newly predictable %s",
			from.UTC(), until.UTC(), report.accepted, report.earlier, report.accepted-report.earlier, report.frozen, report.rolling, report.newlyKnown)
		return nil
	})
}

type durationReport struct {
	accepted, earlier           int
	frozen, rolling, newlyKnown durationErrors
}

func (r *durationReport) read(v *paged.View, from, until time.Time, baseline *learn.State, openingCount int) error {
	var observations []contract.Observation
	var runs []replayRun
	var state struct{ Folded int64 }
	if _, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil {
		return err
	}
	total := state.Folded
	err := planRows(v, store.Observations, func(pin *paged.View, row int64) error {
		total++
		// Skip historical recipes without opening their immutable records.
		at, err := readInt(pin, store.Observations, row, "at")
		if err != nil || at <= from.UnixNano() || at > until.UnixNano() {
			return err
		}
		o, err := readObservation(v, pin, row)
		if err != nil {
			return err
		}
		if o.At.UnixNano() != at {
			return fmt.Errorf("observation %d disagrees with its recorded time", row)
		}
		observations = append(observations, o)
		if o.Outcome != contract.OutcomeAccepted {
			return nil
		}
		r.accepted++
		j, err := loadControl(v, o.Job)
		if err != nil {
			return err
		}
		a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: o.Job, Attempt: j.Attempt})
		if err != nil {
			return err
		}
		if !ok || a.Outcome != o.Outcome || a.EndedAt == nil || !a.EndedAt.Equal(o.At) ||
			a.Machine != o.Machine || a.VariantKey != o.Variant || a.GrantedAt.After(o.At) || a.GrantedAt.IsZero() {
			return fmt.Errorf("observation %d has no matching accepted grant", row)
		}
		if !a.GrantedAt.After(from) {
			r.earlier++
			return nil
		}
		variant := contract.Variant{Target: a.Target, Cards: max(len(a.Devices), a.DeviceCount)}
		if contract.VariantKeyOn(variant, o.Platform) != o.Variant || o.Work == "" || o.Run < 0 {
			return fmt.Errorf("observation %d lacks comparable route timing", row)
		}
		runs = append(runs, replayRun{a.GrantedAt, variant, o})
		return nil
	})
	if err != nil {
		return err
	}
	// Retention transfers a row to Folded in the same commit. Timestamp
	// filtering alone cannot detect missing rows inside the replay window.
	if delta := total - int64(openingCount); delta != int64(len(observations)) {
		return fmt.Errorf("incomplete replay window: observation count changed by %d, found %d in range", delta, len(observations))
	}
	r.compare(baseline, runs, observations)
	return nil
}

func (r *durationReport) compare(baseline *learn.State, runs []replayRun, observations []contract.Observation) {
	slices.SortStableFunc(observations, func(a, b contract.Observation) int { return a.At.Compare(b.At) })
	slices.SortStableFunc(runs, func(a, b replayRun) int { return a.at.Compare(b.at) })
	rolling := baseline.Clone()
	for _, run := range runs {
		// An equal timestamp cannot prove which transaction committed first.
		n := 0
		for n < len(observations) && observations[n].At.Before(run.at) {
			n++
		}
		if n > 0 {
			rolling.Fold(observations[:n], nil)
			observations = observations[n:]
		}
		o := run.result
		input := contract.EstimateInput{Job: o.Job, Work: o.Work}
		m := contract.MachineView{ID: o.Machine, Inventory: contract.Inventory{Kind: o.Platform}}
		opening := baseline.Estimate(input, run.variant, m).Duration
		latest := rolling.Estimate(input, run.variant, m).Duration
		if opening == contract.Unknown {
			r.newlyKnown.add(latest, o.Run)
		} else {
			r.frozen.add(opening, o.Run)
			r.rolling.add(latest, o.Run)
		}
	}
}

func TestReplayDurationCausality(t *testing.T) {
	v := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}}
	run := func(job string, grant, end int) replayRun {
		return replayRun{t0.Add(time.Duration(grant) * time.Second), v, contract.Observation{
			At: t0.Add(time.Duration(end) * time.Second), Job: job, Work: "same", Variant: contract.VariantKey(v),
			Machine: "host", Outcome: contract.OutcomeAccepted, Run: time.Duration(end-grant) * time.Second,
		}}
	}
	first, concurrent, later := run("a", 1, 11), run("b", 11, 30), run("c", 12, 26)
	base := new(learn.State)
	var report durationReport
	report.compare(base, []replayRun{later, concurrent, first},
		[]contract.Observation{concurrent.result, later.result, first.result})
	if report.frozen.known != 0 || report.newlyKnown.known != 1 || report.newlyKnown.absolute != 4 || len(base.Routes) != 0 {
		t.Fatalf("report %+v prior routes %d", report, len(base.Routes))
	}
	// Compare both estimators on the same jobs once history exists.
	prior := run("prior", -30, -10)
	base.Fold([]contract.Observation{prior.result}, nil)
	report = durationReport{}
	report.compare(base, []replayRun{first, later}, []contract.Observation{first.result, later.result})
	if report.frozen.known != 2 || report.rolling.known != 2 || report.frozen.absolute != 16 ||
		report.rolling.absolute >= report.frozen.absolute || report.newlyKnown.known != 0 {
		t.Fatalf("matched forecasts: %+v", report)
	}
}

func TestReplayDurationProjection(t *testing.T) {
	source := newEnv(t)
	// One result predates the window and has since been folded.
	source.submit(spec("earlier"))
	prior := source.start("m1", "s1")
	source.clock.Advance(time.Minute)
	must(t, source.complete("m1", "s1", prior, true, contract.OutcomeAccepted, nil))
	source.clock.Advance(time.Second)
	from := source.clock.Now()
	must(t, source.q.foldObservations(source.q.db, from))
	for i := range 2 {
		source.clock.Advance(time.Second)
		source.submit(spec("compute"))
		ref := source.start("m1", "s1")
		if i == 1 {
			must(t, source.complete("m1", "s1", ref, false, contract.OutcomeHostFault, nil))
			source.clock.Advance(time.Second)
			ref = source.start("m1", "s1")
			if ref.Attempt != 2 {
				t.Fatalf("want retried grant, got %+v", ref)
			}
		}
		source.clock.Advance(time.Minute)
		must(t, source.complete("m1", "s1", ref, true, contract.OutcomeAccepted, nil))
	}
	e, _, _ := migrateCommands(t, source)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var report durationReport
		var incomplete durationReport
		err := incomplete.read(v, t0, source.clock.Now(), new(learn.State), 0)
		if err == nil || !strings.Contains(err.Error(), "incomplete replay window") {
			t.Fatalf("window missing a folded result: %v", err)
		}
		if err := report.read(v, from, source.clock.Now(), source.q.learned, 1); err != nil {
			return err
		}
		if report.accepted != 2 || report.earlier != 0 || report.newlyKnown.known != 1 || report.newlyKnown.absolute != 0 {
			t.Fatalf("migrated history: %+v", report)
		}
		return nil
	}))
}
