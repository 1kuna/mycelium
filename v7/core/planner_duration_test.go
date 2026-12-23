package core

import (
	"cmp"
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

// Queue-wide append counters survive retention. A completion can enter
// writer admission with a timestamp older than an already committed grant.
type replayCursor struct {
	observations, ledger int64
}

func (c *replayCursor) read(v *paged.View) error {
	for table, dest := range map[string]*int64{store.Observations: &c.observations, store.Ledger: &c.ledger} {
		err := store.LookupRows(v, "sqlite_sequence", "name", table, func(row int64) error {
			n, err := readInt(v, "sqlite_sequence", row, "seq")
			*dest = n
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type replayRun struct {
	grant, accepted int64
	variant         contract.Variant
	result          contract.Observation
}

func (r *replayRun) readOrder(v *paged.View, a *store.Attempt) error {
	return store.LookupRows(v, store.Ledger, "job", a.Ref.Job, func(row int64) error {
		var e contract.LedgerEntry
		if err := readWorkerJSON(v, store.Column(store.Ledger, row, "data"), &e); err != nil {
			return err
		}
		if e.Attempt == a.Ref.Attempt && e.Kind == "state" {
			switch {
			case e.State == string(contract.StateRunning) && e.At.Equal(a.GrantedAt) && strings.HasPrefix(e.Reason, "granted:"):
				r.grant = row
			case e.State == string(contract.StateSucceeded) && e.At.Equal(r.result.At):
				r.accepted = row
			}
		}
		return nil
	})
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

type replayHistory struct {
	prior    *learn.State
	retained []contract.Observation
}

func replayWindow(t *testing.T, dir string, first paged.Root, from time.Time, baseline replayHistory, opening replayCursor, live replayCohort) error {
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
		if err := replayOpportunities(t, v, from, until); err != nil {
			return err
		}
		var end replayCursor
		if err := end.read(v); err != nil {
			return err
		}
		var observed completionReport
		if err := observed.read(v, live, opening.ledger, end.ledger); err != nil {
			return err
		}
		t.Logf("observed submissions: opening %d, arrivals %d, accepted %d, pending %d, failed %d, cancelled %d, completion %s",
			observed.opening, observed.arrivals, observed.succeeded, observed.pending, observed.failed, observed.cancelled, observed.elapsed(from))
		var report durationReport
		if err := report.read(v, baseline, opening, end); err != nil {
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

func (r *durationReport) read(v *paged.View, baseline replayHistory, opening, end replayCursor) error {
	var runs []replayRun
	seen := opening.observations
	err := planRowsAfter(v, store.Observations, store.AfterRow(store.Observations, seen), func(pin *paged.View, row int64) error {
		if row != seen+1 {
			return fmt.Errorf("incomplete replay window: missing observation %d", seen+1)
		}
		seen = row
		o, err := readObservation(v, pin, row)
		if err != nil {
			return err
		}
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
		variant := contract.Variant{Target: a.Target, Cards: max(len(a.Devices), a.DeviceCount)}
		if contract.VariantKeyOn(variant, o.Platform) != o.Variant || o.Work == "" || o.Run < 0 {
			return fmt.Errorf("observation %d lacks comparable route timing", row)
		}
		run := replayRun{variant: variant, result: o}
		if err := run.readOrder(v, &a.Attempt); err != nil {
			return err
		}
		if run.grant <= 0 || run.accepted <= max(run.grant, opening.ledger) || run.accepted > end.ledger {
			return fmt.Errorf("observation %d lacks ordered grant and acceptance evidence", row)
		}
		runs = append(runs, run)
		return nil
	})
	if err != nil {
		return err
	}
	if seen != end.observations || end.ledger < opening.ledger {
		return errors.New("incomplete replay window: counters disagree with retained history")
	}
	r.compare(baseline, runs, opening.ledger)
	return nil
}

func (r *durationReport) compare(baseline replayHistory, runs []replayRun, opening int64) {
	// Only accepted results advance the learner's command duration.
	results := slices.Clone(runs)
	slices.SortFunc(results, func(a, b replayRun) int { return cmp.Compare(a.accepted, b.accepted) })
	slices.SortFunc(runs, func(a, b replayRun) int { return cmp.Compare(a.grant, b.grant) })
	// Ledger order determines visibility. BuildCommitted orders all visible
	// samples by timestamp, including those retained at the opening root.
	visible := slices.Clip(baseline.retained)
	frozen := learn.BuildCommitted(baseline.prior, visible)
	rolling := frozen
	for _, run := range runs {
		if run.grant <= opening {
			r.earlier++
			continue
		}
		before := len(visible)
		for len(results) > 0 && results[0].accepted < run.grant {
			visible = append(visible, results[0].result)
			results = results[1:]
		}
		if len(visible) != before {
			rolling = learn.BuildCommitted(baseline.prior, visible)
		}
		o := run.result
		input := contract.EstimateInput{Job: o.Job, Work: o.Work}
		m := contract.MachineView{ID: o.Machine, Inventory: contract.Inventory{Kind: o.Platform}}
		initial := frozen.Estimate(input, run.variant, m).Duration
		latest := rolling.Estimate(input, run.variant, m).Duration
		if initial == contract.Unknown {
			r.newlyKnown.add(latest, o.Run)
		} else {
			r.frozen.add(initial, o.Run)
			r.rolling.add(latest, o.Run)
		}
	}
}

func TestReplayDurationCausality(t *testing.T) {
	t.Parallel()
	v := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}}
	run := func(job string, grant, end int) replayRun {
		return replayRun{int64(grant), int64(end), v, contract.Observation{
			At: t0.Add(time.Duration(end) * time.Second), Job: job, Work: "same", Variant: contract.VariantKey(v),
			Machine: "host", Outcome: contract.OutcomeAccepted, Run: time.Duration(end-grant) * time.Second,
		}}
	}
	first, concurrent, later := run("a", 1, 11), run("b", 10, 30), run("c", 12, 26)
	base := new(learn.State)
	var report durationReport
	// The first result was stamped before the concurrent grant, but
	// committed after it. Only the later grant may learn from it.
	first.result.At = t0.Add(9 * time.Second)
	report.compare(replayHistory{prior: base}, []replayRun{later, concurrent, first}, 0)
	if report.frozen.known != 0 || report.newlyKnown.known != 1 || report.newlyKnown.absolute != 4 || len(base.Routes) != 0 {
		t.Fatalf("report %+v prior routes %d", report, len(base.Routes))
	}
	// A grant from the opening projection can teach later grants but
	// cannot be scored using the history after its own grant.
	report = durationReport{}
	report.compare(replayHistory{prior: base}, []replayRun{first, later}, first.grant)
	if report.earlier != 1 || report.newlyKnown.known != 1 || report.newlyKnown.absolute != 4 {
		t.Fatalf("already running at opening: %+v", report)
	}
	// Two visible results committed in reverse timestamp order. Production
	// weights them by timestamp, keeping commit order only for ties.
	slow := run("slow", 2, 102)
	slow.result.At = first.result.At.Add(-time.Second)
	next := run("next", 103, 163)
	expected := learn.BuildCommitted(base, []contract.Observation{first.result, slow.result})
	want := expected.Estimate(contract.EstimateInput{Job: "next", Work: "same"}, v, contract.MachineView{ID: "host"}).Duration
	report = durationReport{}
	report.compare(replayHistory{prior: base}, []replayRun{next, slow, first}, 0)
	if report.newlyKnown.known != 1 || report.newlyKnown.absolute != (want-next.result.Run).Abs().Seconds() {
		t.Fatalf("out-of-order completion: %+v, want prediction %v", report, want)
	}
	// The same ordering applies when the first sample was still retained
	// at the opening root and the second arrived afterward.
	report = durationReport{}
	report.compare(replayHistory{retained: []contract.Observation{first.result}}, []replayRun{next, slow}, first.accepted)
	if report.earlier != 1 || report.newlyKnown.known != 0 || report.rolling.absolute != (want-next.result.Run).Abs().Seconds() {
		t.Fatalf("out-of-order across opening: %+v", report)
	}
	// Compare both estimators on the same jobs once history exists.
	prior := run("prior", -30, -10)
	base.Fold([]contract.Observation{prior.result}, nil)
	report = durationReport{}
	report.compare(replayHistory{prior: base}, []replayRun{first, later}, 0)
	if report.frozen.known != 2 || report.rolling.known != 2 || report.frozen.absolute != 16 ||
		report.rolling.absolute >= report.frozen.absolute || report.newlyKnown.known != 0 {
		t.Fatalf("matched forecasts: %+v", report)
	}
}

func TestReplayDurationProjection(t *testing.T) {
	t.Parallel()
	source := newEnv(t)
	// One result predates the window and has since been folded.
	source.submit(spec("earlier"))
	prior := source.start("m1", "s1")
	source.clock.Advance(time.Minute)
	must(t, source.complete("m1", "s1", prior, true, contract.OutcomeAccepted, nil))
	source.clock.Advance(time.Second)
	from := source.clock.Now()
	must(t, source.q.foldObservations(source.q.db, from))
	source.submit(spec("compute"))
	first := source.start("m1", "s1")
	source.clock.Advance(time.Minute)
	source.submit(spec("compute"))
	source.clock.Advance(time.Second)
	second := source.start("m2", "s2")
	// Recreate a completion stamped before the second grant but committed
	// afterward. Neither of these commands could see a completed sibling.
	source.clock.Advance(-time.Second)
	must(t, source.complete("m1", "s1", first, true, contract.OutcomeAccepted, nil))
	source.clock.Advance(time.Minute + time.Second)
	must(t, source.complete("m2", "s2", second, true, contract.OutcomeAccepted, nil))
	source.submit(spec("compute"))
	ref := source.start("m1", "s1")
	must(t, source.complete("m1", "s1", ref, false, contract.OutcomeHostFault, nil))
	source.clock.Advance(time.Second)
	ref = source.start("m1", "s1")
	if ref.Attempt != 2 {
		t.Fatalf("want retried grant, got %+v", ref)
	}
	source.clock.Advance(time.Minute)
	must(t, source.complete("m1", "s1", ref, true, contract.OutcomeAccepted, nil))
	e, _, _ := migrateCommands(t, source)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		var report durationReport
		var end replayCursor
		must(t, end.read(v))
		var incomplete durationReport
		err := incomplete.read(v, replayHistory{}, replayCursor{}, end)
		if err == nil || !strings.Contains(err.Error(), "incomplete replay window") {
			t.Fatalf("window missing a folded result: %v", err)
		}
		if err := report.read(v, replayHistory{prior: source.q.learned}, replayCursor{observations: 1}, end); err != nil {
			return err
		}
		if report.accepted != 3 || report.earlier != 0 || report.newlyKnown.known != 1 || report.newlyKnown.absolute != 0 {
			t.Fatalf("migrated history: %+v", report)
		}
		return nil
	}))
}
