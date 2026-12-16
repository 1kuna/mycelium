package core

import (
	"errors"
	"io"
	"math"
	"reflect"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

var errPlanChanged = errors.New("prepared queue decision changed before admission")

type planGuard struct {
	rows         map[paged.Key][32]byte
	named        map[[2]string][32]byte
	machines     map[string]placementSample
	starts       map[string]bool
	attempts     map[paged.Key][32]byte
	custody      map[paged.Key]bool
	jobs         map[string]bool
	observations [32]byte
	indexed      bool
	placement    bool
}

func liveAttemptDigests(v *paged.View) (map[paged.Key][32]byte, error) {
	digests := map[paged.Key][32]byte{}
	for after := (paged.Key{}); ; {
		next, data, err := store.NextLiveAttempt(v, after)
		if err == io.EOF {
			return digests, nil
		}
		if err != nil {
			return nil, err
		}
		after = next
		if data != (paged.Key{}) {
			digest, err := store.DataDigest(v, data)
			if err != nil {
				return nil, err
			}
			digests[data] = digest
		}
	}
}

func observationDigest(v *paged.View) ([32]byte, bool, error) {
	first := store.Column(store.Observations, math.MinInt64, "data")
	first.Ordinal = 0
	last := store.AfterRow(store.Observations, math.MaxInt64)
	return v.RangeDigest(first, last)
}

func recordDigest(v *paged.View, key paged.Key) ([32]byte, error) {
	digest, err := store.DataDigest(v, key)
	if errors.Is(err, paged.ErrMissing) {
		err = nil
	}
	return digest, err
}

func namedRowDigest(v *paged.View, table, id string) ([32]byte, error) {
	key, err := store.PagedData(v, table, id)
	if errors.Is(err, paged.ErrMissing) {
		return [32]byte{}, nil
	}
	if err != nil {
		return [32]byte{}, err
	}
	return recordDigest(v, key)
}

// Capture the records changed by the prepared edits and the authority those
// edits use. New queued rows cannot alter an existing grant or timer edit.
func preparePlanGuard(v *paged.View, a *adminCommand) (*planGuard, error) {
	p := a.planning
	g := &planGuard{
		rows: map[paged.Key][32]byte{}, named: map[[2]string][32]byte{}, machines: map[string]placementSample{},
		starts: map[string]bool{}, custody: map[paged.Key]bool{}, jobs: map[string]bool{}, placement: a.op == command.Plan,
	}
	remember := func(key paged.Key) error {
		digest, err := recordDigest(v, key)
		g.rows[key] = digest
		return err
	}
	rememberRow := func(table, id string) error {
		digest, err := namedRowDigest(v, table, id)
		g.named[[2]string{table, id}] = digest
		return err
	}
	var err error
	g.attempts, err = liveAttemptDigests(v)
	if err != nil {
		return nil, err
	}
	if g.placement {
		g.observations, g.indexed, err = observationDigest(v)
		if err != nil {
			return nil, err
		}
		for _, row := range [][2]string{{store.Policies, "policy"}, {store.Settings, learnedSetting}} {
			if err := rememberRow(row[0], row[1]); err != nil {
				return nil, err
			}
		}
		if err := remember(planKey); err != nil {
			return nil, err
		}
		for _, start := range p.plan.Starts {
			g.starts[start.Machine] = true
		}
	}
	w := p.write
	if w == nil {
		return g, nil
	}
	hosts := map[string]bool{}
	for id, j := range w.jobs {
		g.jobs[id] = true
		if j.Parent != "" {
			g.jobs[j.Parent] = true
		}
		if a := p.grants[store.AttemptID(contract.AttemptRef{Job: id, Attempt: j.Attempt})]; a.Machine != "" {
			hosts[a.Machine] = true
		}
	}
	for _, attempt := range w.attempts {
		g.jobs[attempt.Ref.Job], hosts[attempt.Machine] = true, true
	}
	for id := range w.machines {
		hosts[id] = true
	}
	for id := range g.jobs {
		key, err := store.PagedData(v, store.Jobs, id)
		if errors.Is(err, paged.ErrMissing) && a.op == command.Replicas {
			continue
		}
		if err != nil {
			return nil, err
		}
		key, err = store.LiveJobData(v, store.RowNumber(key))
		if err != nil {
			return nil, err
		}
		if err := remember(key); err != nil {
			return nil, err
		}
	}
	for id := range w.usage {
		if err := rememberRow(store.Usage, id); err != nil {
			return nil, err
		}
	}
	for id := range hosts {
		if err := rememberRow(store.Machines, id); err != nil {
			return nil, err
		}
		sample, err := readPlacementSample(v, id)
		if err != nil {
			return nil, err
		}
		g.machines[id] = sample
	}
	for key, id := range p.grantKeys {
		a := p.grants[id]
		if hosts[a.Machine] || g.jobs[a.Ref.Job] {
			g.custody[key] = true
		}
	}
	if a.op == command.Replicas {
		for _, grant := range w.attempts {
			g.starts[grant.Machine] = true
		}
	}
	return g, nil
}

func readPlacementSample(v *paged.View, id string) (placementSample, error) {
	var sample placementSample
	err := readWorkerJSON(v, workerKey(workerSample, id), &sample)
	if errors.Is(err, paged.ErrMissing) {
		err = nil
	}
	return sample, err
}

// A fresh report with the same placement evidence does not supersede a
// grant. Carry its sequence into the grant fence. Resource, evidence and
// custody changes are still checked, without expanding their dictionaries.
func (s placementSample) placementInputs() placementSample {
	s.Gaps, s.Period, s.LastSeen = nil, 0, time.Time{}
	r := s.Report
	r.Sample.Sequence, r.Sample.At, r.Sample.DiskAt = 0, time.Time{}, time.Time{}
	s.Report = contract.Checkin{
		Machine: r.Machine, Session: r.Session, Ledger: r.Ledger, LedgerComplete: r.LedgerComplete,
		Sample: r.Sample, Evidence: r.Evidence, Incomplete: r.Incomplete, Ready: r.Ready, Cached: r.Cached,
		SetupPermits: r.SetupPermits, Prewarm: r.Prewarm, SupportsSharedHost: r.SupportsSharedHost,
		PublicEnvironments: r.PublicEnvironments, Environments: r.Environments, BuildStaging: r.BuildStaging,
	}
	return s
}

func (s placementSample) contactAllowance() time.Duration {
	host := machine{period: s.Period, gaps: s.Gaps}
	return host.allowance()
}

func (g *planGuard) validate(v *paged.View, p *planExecution, rebased bool, term uint64, now time.Time) error {
	if rebased {
		for row, expected := range g.named {
			actual, err := namedRowDigest(v, row[0], row[1])
			if err != nil {
				return err
			}
			if actual != expected {
				return errPlanChanged
			}
		}
		for key, expected := range g.rows {
			actual, err := recordDigest(v, key)
			if err != nil {
				return err
			}
			if actual != expected {
				return errPlanChanged
			}
		}
		attempts, err := liveAttemptDigests(v)
		if err != nil {
			return err
		}
		for key := range g.custody {
			if attempts[key] != g.attempts[key] {
				return errPlanChanged
			}
		}
		for key, digest := range attempts {
			if digest == g.attempts[key] {
				continue
			}
			var a store.PagedAttempt
			if err := readWorkerJSON(v, key, &a); err != nil {
				return err
			}
			if a.KeptRef != 0 {
				if err := restoreAttempt(v, &a, 3); err != nil {
					return err
				}
			}
			if _, relevant := g.machines[a.Machine]; relevant || g.jobs[a.Ref.Job] {
				return errPlanChanged
			}
		}
		if g.placement {
			digest, indexed, err := observationDigest(v)
			if err != nil {
				return err
			}
			if !indexed || !g.indexed || digest != g.observations {
				return errPlanChanged
			}
		}
	}
	samples := map[string]placementSample{}
	for id, expected := range g.machines {
		actual := expected
		if rebased {
			var err error
			actual, err = readPlacementSample(v, id)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(expected.placementInputs(), actual.placementInputs()) ||
				actual.Report.Sample.At.Before(expected.Report.Sample.At) || actual.Report.Sample.DiskAt.Before(expected.Report.Sample.DiskAt) ||
				!g.starts[id] && actual.contactAllowance() > expected.contactAllowance() {
				return errPlanChanged
			}
		}
		if g.starts[id] {
			if actual.Term != term || actual.Lost || actual.LastSeen.IsZero() || now.Sub(actual.LastSeen) > actual.contactAllowance() {
				return errPlanChanged
			}
			samples[id] = actual
		}
	}
	if p.write != nil {
		for id, attempt := range p.write.attempts {
			if sample, ok := samples[attempt.Machine]; ok && p.grants[id].Ref != attempt.Ref {
				attempt.PlannedOn.Sequence = sample.Report.Sample.Sequence
			}
		}
	}
	return nil
}
