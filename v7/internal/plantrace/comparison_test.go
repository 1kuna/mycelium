package plantrace_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/plantrace"
	"mycelium/v7/plan"
)

// A changed grant can invalidate subsequent observed completions. Preserve
// the queued job, remove that exact attempt's charges and never borrow its
// recorded release to settle a different start.
type pendingStart struct {
	ref   contract.AttemptRef
	grant contract.Start
}

type comparison struct {
	snapshot  contract.Snapshot
	candidate contract.Plan
	pending   []pendingStart
	delivered map[contract.AttemptRef]bool
	offers    int

	openings                      map[string]*contract.Opening
	deferred                      map[contract.AttemptRef]contract.JobView
	alternate                     map[string]contract.RunningAttempt
	firstDeferral, firstUncertain uint64
	plans                         int
	baseline                      bool
	first                         map[string]time.Time
	heads                         map[string]uint64
	classes                       map[string]string
}

func newComparison() *comparison {
	return &comparison{
		delivered: map[contract.AttemptRef]bool{},
		deferred:  map[contract.AttemptRef]contract.JobView{},
		alternate: map[string]contract.RunningAttempt{},
		first:     map[string]time.Time{},
		heads:     map[string]uint64{},
		classes:   map[string]string{},
	}
}

func (c *comparison) uncertain(seq uint64) {
	if c.firstUncertain == 0 {
		c.firstUncertain = seq
	}
}

func (c *comparison) project(seq uint64, input contract.Snapshot) contract.Snapshot {
	s := input
	s.ProtectOpenings = !c.baseline
	s.Jobs = slices.Clone(input.Jobs)
	s.Machines = slices.Clone(input.Machines)
	s.Usage = maps.Clone(input.Usage)
	if s.Usage == nil {
		s.Usage = map[string]float64{}
	}
	present := map[string]bool{}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		present[j.ID] = true
		if j.Running != nil {
			a := j.Running
			if waiting, ok := c.deferred[a.Ref]; ok {
				if !a.Launching {
					slots := float64(max(1, len(a.Devices)))
					seconds := max(0, s.Now.Sub(a.StartedAt).Seconds())
					s.Usage[j.Project] = max(0, s.Usage[j.Project]-slots*seconds)
				}
				*j = waiting
			}
		}
		j.Opening = c.openings[j.ID]
		if a, ok := c.alternate[j.ID]; ok {
			j.State = contract.StateRunning
			j.Running = &a
		}
	}
	for ref, j := range c.deferred {
		if !present[ref.Job] {
			// The observed attempt ended. Its final contribution to the
			// decayed project usage is absent from the sample stream.
			c.uncertain(seq)
			j.Opening = c.openings[j.ID]
			if a, ok := c.alternate[j.ID]; ok {
				j.State = contract.StateRunning
				j.Running = &a
			}
			s.Jobs = append(s.Jobs, j)
			present[j.ID] = true
		}
	}
	for i := range s.Machines {
		m := &s.Machines[i]
		m.Running = slices.DeleteFunc(slices.Clone(m.Running), func(a contract.RunningAttempt) bool {
			_, skip := c.deferred[a.Ref]
			return skip
		})
		c.removeDeferredReadings(m)
		for _, id := range slices.Sorted(maps.Keys(c.alternate)) {
			a := c.alternate[id]
			if a.Machine == m.ID {
				m.Running = append(m.Running, a)
			}
		}
	}
	slices.SortFunc(s.Jobs, func(a, b contract.JobView) int { return strings.Compare(a.ID, b.ID) })
	return s
}

func (c *comparison) removeDeferredReadings(m *contract.MachineView) bool {
	removed := false
	m.Sample.Pools = slices.Clone(m.Sample.Pools)
	m.Sample.Attempts = slices.DeleteFunc(slices.Clone(m.Sample.Attempts), func(reading contract.AttemptReading) bool {
		if _, skip := c.deferred[reading.Ref]; !skip {
			return false
		}
		for k := range m.Sample.Pools {
			p := &m.Sample.Pools[k]
			p.FreeBytes += min(reading.Footprint[p.Name], p.CapacityBytes-min(p.FreeBytes, p.CapacityBytes))
		}
		// Instantaneous CPU usage cannot be inferred from cumulative
		// CPU-seconds. Leave that room unavailable in the projection.
		removed = true
		return true
	})
	return removed
}

func sameGrant(a, b contract.Start) bool {
	return a.Job == b.Job && a.Variant == b.Variant && a.Machine == b.Machine &&
		slices.Equal(a.Devices, b.Devices) && maps.Equal(a.Expected, b.Expected) &&
		a.Cores == b.Cores && a.Whole == b.Whole && a.Prepare == b.Prepare &&
		a.AfterPrewarm == b.AfterPrewarm && maps.Equal(a.WholePeaks, b.WholePeaks)
}

func (c *comparison) decide(seq uint64, d *plantrace.Decision) error {
	s := c.project(seq, d.Input)
	p := plan.New().Plan(s)
	// Bound the unknown instantaneous CPU contribution of a deferred
	// attempt. If even giving back all CPUs leaves the decision unchanged,
	// the missing reading cannot account for an earlier start here.
	upper := s
	upper.Machines = slices.Clone(s.Machines)
	changed := false
	for i, m := range d.Input.Machines {
		if len(m.Sample.Attempts) != len(s.Machines[i].Sample.Attempts) {
			upper.Machines[i].Sample.FreeCPUs = float64(m.Inventory.LogicalCPUs)
			changed = true
		}
	}
	if changed {
		optimistic := plan.New().Plan(upper)
		if !reflect.DeepEqual(optimistic.Starts, p.Starts) || !reflect.DeepEqual(optimistic.Openings, p.Openings) ||
			!slices.Equal(optimistic.Stops, p.Stops) || !reflect.DeepEqual(optimistic.PrewarmJobs, p.PrewarmJobs) {
			c.uncertain(seq)
		}
	}
	if errs := plan.Check(s, p); len(errs) > 0 {
		return fmt.Errorf("candidate invariant failure at event %d", seq)
	}
	if len(c.deferred) == 0 && len(c.alternate) == 0 && !slices.Equal(p.Ranked, d.Ranked) {
		return fmt.Errorf("rank changed on identical inputs at event %d", seq)
	}
	if !slices.Equal(p.Stops, d.Stops) || !reflect.DeepEqual(p.PrewarmJobs, d.PrewarmJobs) {
		c.uncertain(seq)
	}
	c.plans++
	for id := range p.Openings {
		if c.heads[id] == 0 && c.first[id].IsZero() {
			c.heads[id] = seq
		}
	}
	c.openings = p.Openings
	c.candidate = p
	c.snapshot = s
	for i := range c.snapshot.Jobs {
		j := &c.snapshot.Jobs[i]
		j.Opening = c.openings[j.ID]
	}
	jobs := map[string]contract.JobView{}
	for _, j := range s.Jobs {
		jobs[j.ID] = j
		c.classes[j.ID] = j.Class
	}
	for i, st := range d.Starts {
		if slices.ContainsFunc(p.Starts, func(x contract.Start) bool { return sameGrant(st, x) }) {
			continue
		}
		if c.firstDeferral == 0 {
			c.firstDeferral = seq
		}
		c.deferred[d.Grants[i]] = jobs[st.Job]
	}
	for _, st := range p.Starts {
		if index := slices.IndexFunc(d.Starts, func(x contract.Start) bool { return sameGrant(st, x) }); index >= 0 {
			c.pending = append(c.pending, pendingStart{ref: d.Grants[index], grant: st})
			continue
		}
		// A counterfactual grant still needs a legal first offer. Keep it
		// charged across plans and never infer an exit from the recording.
		ref := contract.AttemptRef{Job: st.Job, Attempt: -1}
		c.pending = append(c.pending, pendingStart{ref: ref, grant: st})
		c.alternate[st.Job] = contract.RunningAttempt{
			Ref: ref, Machine: st.Machine,
			Class: jobs[st.Job].Class, Variant: st.Variant, Devices: st.Devices, Whole: st.Whole,
			Cores: st.Cores, Expected: st.Expected, Launching: true, StartedAt: s.Now,
		}
	}
	return nil
}

// The recording revision must reproduce its own decisions before this
// comparison can count as evidence. Report only counts and event numbers.
func TestRecordedOpenings(t *testing.T) {
	path := os.Getenv("MYCE_REPLAY_INPUT")
	if path == "" {
		t.Skip("requires a private queue recording")
	}
	if err := compareRecording(t, path, os.Getenv("MYCE_REPLAY_SHA256")); err != nil {
		t.Fatal(err)
	}
}

func compareRecording(t *testing.T, path, digest string) error {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal("cannot open recording")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, plantrace.MaxBytes+1))
	if err != nil || len(data) > plantrace.MaxBytes || fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		t.Fatal("recording differs from private handoff or exceeds capture cap")
	}
	baseline, err := plantrace.Verify(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	stream := bytes.NewReader(data)
	observed, candidate := newComparison(), newComparison()
	observed.baseline = true
	for seq := uint64(1); ; seq++ {
		e, err := plantrace.Read(stream)
		if err != nil || e.Sequence != seq {
			t.Fatalf("incomplete event %d", seq)
		}
		if e.Complete != nil {
			break
		}
		for _, run := range []*comparison{observed, candidate} {
			if e.Contact != nil {
				run.checkin(e)
			}
			if e.Plan != nil {
				if err := run.decide(seq, e.Plan); err != nil {
					return err
				}
			}
		}
	}
	if observed.offers != baseline.Started || observed.firstUncertain != 0 {
		return fmt.Errorf("indeterminate baseline delivery at event %d", observed.firstUncertain)
	}
	return verdict(t, observed, candidate)
}

// Compare delivery opportunities, never planned grants. Identify work by
// ordinal in the private report so no job or machine names leave the trace.
func verdict(t *testing.T, observed, candidate *comparison) error {
	t.Helper()
	t.Logf("%d plans, %d heads, %d baseline and %d candidate deliveries, first deferral %d",
		candidate.plans, len(candidate.heads), observed.offers, candidate.offers, candidate.firstDeferral)
	if candidate.firstUncertain != 0 {
		return fmt.Errorf("indeterminate from event %d", candidate.firstUncertain)
	}
	var delayed, exercised, unresolved int
	for i, id := range slices.Sorted(maps.Keys(candidate.classes)) {
		before, after := observed.first[id], candidate.first[id]
		head := candidate.heads[id]
		class := candidate.classes[id]
		if head != 0 && after.IsZero() && before.IsZero() {
			unresolved++
			t.Logf("piece %d still waiting in both schedules", i)
			continue
		}
		if head != 0 || !before.Equal(after) {
			t.Logf("piece %d class %s opening event %d baseline %v candidate %v", i, class, head, before, after)
		}
		if head != 0 && !after.IsZero() && (before.IsZero() || after.Before(before)) {
			exercised++
		}
		if before.IsZero() {
			continue
		}
		if !after.IsZero() && after.Before(before) {
			t.Logf("piece %d delivery improvement %v", i, before.Sub(after))
		}
		if after.IsZero() || after.After(before) {
			if after.IsZero() {
				t.Logf("piece %d missing delivery by capture end", i)
			} else {
				t.Logf("piece %d delivery delay %v", i, after.Sub(before))
			}
			if head != 0 || class == "production" || class == "interactive" {
				delayed++
			}
		}
	}
	if delayed != 0 {
		return fmt.Errorf("%d protected deliveries delayed", delayed)
	}
	if exercised == 0 {
		return fmt.Errorf("no evidence: no earlier protected delivery")
	}
	if unresolved != 0 {
		return fmt.Errorf("indeterminate: %d heads still waiting at capture end", unresolved)
	}
	if candidate.offers < observed.offers {
		return fmt.Errorf("fill regressed: %d versus %d deliveries", candidate.offers, observed.offers)
	}
	return nil
}

// Reconstruct the preparation cost from the candidate recipe and the
// worker's current staging measurements, in the planner's rank order.
func (c *comparison) builderInputs(m contract.MachineView, jobs map[string]*contract.JobView) ([]string, uint64) {
	builds := c.candidate.PrewarmJobs[m.ID]
	var heads []string
	for _, id := range c.candidate.Ranked {
		if slices.Contains(builds, id) {
			break
		}
		j := jobs[id]
		if j != nil && j.State == contract.StateQueued && j.Opening != nil {
			heads = append(heads, id)
		}
	}
	recipe := c.candidate.Prewarm[m.ID]
	disk := recipe.PreparationDisk(0, m.BuildStaging)
	for _, id := range builds {
		j := jobs[id]
		if j == nil || j.State != contract.StateQueued {
			continue
		}
		for _, v := range j.Variants {
			v = v.ForInventory(m.Inventory)
			if missing := v.MissingBeforeGrant(j.Ephemeral, &m, m.Ready); missing != nil && missing.Key == recipe.Key {
				disk = max(disk, recipe.PreparationDisk(v.MinScratch, m.BuildStaging))
			}
		}
	}
	return heads, disk
}

// Check each first offer against the paired reading. The last decision
// already includes older grants, so replace only unsent local charges
// and replay them in durable order. Earlier peer offers keep their slots.
func (c *comparison) checkin(e plantrace.Event) {
	report := e.Contact
	m := report.Machine
	if c.plans == 0 {
		return
	}
	cpuUnknown := c.removeDeferredReadings(&m)
	s := c.snapshot
	jobs := slices.Clone(s.Jobs)
	byID := map[string]*contract.JobView{}
	for i := range jobs {
		byID[jobs[i].ID] = &jobs[i]
	}
	pending := map[contract.AttemptRef]bool{}
	for _, x := range c.pending {
		pending[x.ref] = true
		j := byID[x.ref.Job]
		if j == nil {
			c.uncertain(e.Sequence)
			return
		}
		j.Running = nil
	}
	for _, old := range s.Machines {
		if old.ID != m.ID {
			continue
		}
		for _, a := range old.Running {
			if !pending[a.Ref] {
				m.Running = append(m.Running, a)
			}
		}
	}
	for _, phase := range report.Reports {
		if phase.Phase == contract.PhaseReleased {
			m.Running = slices.DeleteFunc(m.Running, func(a contract.RunningAttempt) bool { return a.Ref == phase.Ref })
			if j := byID[phase.Ref.Job]; j != nil && j.Running != nil && j.Running.Ref == phase.Ref {
				j.Running = nil
			}
		}
		for i := range m.Running {
			a := &m.Running[i]
			if a.Ref != phase.Ref {
				continue
			}
			if phase.Started {
				a.Launching = false
			}
			if phase.Phase == contract.PhaseExited {
				a.Exited = true
			}
			if j := byID[a.Ref.Job]; j != nil && j.Running != nil && j.Running.Ref == a.Ref {
				current := *a
				j.Running = &current
			}
		}
	}
	d := plan.NewDelivery(e.At, s.Policy, m, jobs)
	if !c.baseline {
		d.ProtectOpenings()
	}
	for _, peer := range s.Machines {
		if peer.ID != m.ID {
			peer.Running = slices.DeleteFunc(slices.Clone(peer.Running), func(a contract.RunningAttempt) bool { return pending[a.Ref] })
			d.IncludePeer(peer)
		}
	}
	preparation := report.Preparation
	admitBuilder := func() {
		recipe := c.candidate.Prewarm[m.ID]
		if recipe == nil || recipe.Key != preparation {
			c.uncertain(e.Sequence)
			return
		}
		heads, disk := c.builderInputs(m, byID)
		if !d.AdmitPreparation(heads, preparation, disk) {
			c.uncertain(e.Sequence)
		}
	}
	for _, x := range c.pending {
		st := x.grant
		if st.Machine != m.ID {
			d.ReservePeer(st)
			continue
		}
		if m.Sample.MemoryStale || m.AwaitingRAM {
			if slices.Contains(report.Starts, x.ref) {
				c.uncertain(e.Sequence)
			}
			continue
		}
		if preparation != "" && preparation == st.AfterPrewarm {
			admitBuilder()
			preparation = ""
		}
		why, _ := d.Check(st)
		if why != "" {
			if cpuUnknown || slices.Contains(report.Starts, x.ref) {
				c.uncertain(e.Sequence)
			}
			continue
		}
		if c.baseline && !slices.Contains(report.Starts, x.ref) {
			// A missing offer despite a fit indicates an unmodelled gate.
			c.uncertain(e.Sequence)
			continue
		}
		if !c.first[st.Job].IsZero() {
			// Retry history cannot be inferred from a different first start.
			c.uncertain(e.Sequence)
		} else {
			c.first[st.Job] = e.At
		}
		c.delivered[x.ref] = true
		c.offers++
		a := contract.RunningAttempt{Ref: x.ref, Machine: m.ID, Variant: st.Variant, Class: byID[st.Job].Class,
			Cores: st.Cores, Devices: st.Devices, Expected: st.Expected, Whole: st.Whole, Launching: true, StartedAt: e.At}
		m.Running = append(m.Running, a)
		byID[st.Job].Running = &a
	}
	if preparation != "" {
		admitBuilder()
	}
	c.pending = slices.DeleteFunc(c.pending, func(x pendingStart) bool { return c.delivered[x.ref] })
	c.snapshot.Jobs = jobs
	for i := range c.snapshot.Machines {
		if c.snapshot.Machines[i].ID == m.ID {
			c.snapshot.Machines[i] = m
		}
	}
}

func TestOpeningComparison(t *testing.T) {
	now := time.Unix(10, 0).UTC()
	m := contract.MachineView{ID: "a", Fresh: true, Lending: true, Role: "node",
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 2, RAMBytes: 8 << 30},
		Sample:    contract.Sample{At: now, FreeCPUs: 2, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 8 << 30}}}}
	j := contract.JobView{ID: "work", Project: "p", Class: "experiment", Queued: now, State: contract.StateQueued, Ready: true,
		Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 2, FirstRunHost: 1 << 30}}}
	s := contract.Snapshot{Now: now, Jobs: []contract.JobView{j}, Machines: []contract.MachineView{m}}
	ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
	t.Run("builder after protected head", func(t *testing.T) {
		head := j
		head.Opening = &contract.Opening{Machine: m.ID, Cores: 2, Expected: map[string]uint64{"ram": 1 << 30}}
		builder := j
		builder.ID = "builder"
		candidate := contract.Plan{
			Ranked:      []string{head.ID, builder.ID},
			Prewarm:     map[string]*contract.EnvironmentRecipe{m.ID: {Key: "image"}},
			PrewarmJobs: map[string][]string{m.ID: {builder.ID}},
		}
		for _, cores := range []int{3, 2} {
			worker := m
			worker.Inventory.LogicalCPUs = 3
			worker.Sample.FreeCPUs = float64(cores)
			c := comparison{plans: 1, candidate: candidate, snapshot: contract.Snapshot{Jobs: []contract.JobView{head, builder}}}
			c.checkin(plantrace.Event{At: now, Sequence: 2, Contact: &plantrace.Contact{Machine: worker, Preparation: "image"}})
			if (c.firstUncertain != 0) != (cores == 2) {
				t.Fatalf("cores=%d, uncertainty=%d", cores, c.firstUncertain)
			}
		}
	})
	t.Run("builder before first head", func(t *testing.T) {
		candidate := contract.Plan{
			Ranked:      []string{"builder", j.ID},
			Prewarm:     map[string]*contract.EnvironmentRecipe{m.ID: {Key: "image"}},
			PrewarmJobs: map[string][]string{m.ID: {"builder"}},
		}
		for _, cores := range []int{3, 2} {
			worker := m
			worker.Inventory.LogicalCPUs = 3
			worker.Sample.FreeCPUs = float64(cores)
			st := contract.Start{Job: j.ID, Machine: m.ID, Cores: 2, Expected: map[string]uint64{"ram": 1 << 30}, AfterPrewarm: "image"}
			c := comparison{plans: 1, candidate: candidate, snapshot: s, first: map[string]time.Time{}, delivered: map[contract.AttemptRef]bool{},
				pending: []pendingStart{{ref: ref, grant: st}}}
			c.snapshot.Machines = slices.Clone(s.Machines)
			c.checkin(plantrace.Event{At: now, Sequence: 2, Contact: &plantrace.Contact{Machine: worker, Preparation: "image", Starts: []contract.AttemptRef{ref}}})
			if (c.firstUncertain != 0) != (cores == 2) || (c.offers == 1) != (cores == 3) {
				t.Fatalf("cores=%d, uncertainty=%d, offers=%d", cores, c.firstUncertain, c.offers)
			}
		}
	})
	p := plan.New().Plan(s)
	if len(p.Starts) != 1 {
		t.Fatalf("fixture failed: %+v", p)
	}
	dec := &plantrace.Decision{Input: s, Grants: []contract.AttemptRef{ref}, Starts: p.Starts, Ranked: p.Ranked, PrewarmJobs: p.PrewarmJobs}
	recorder := plantrace.New()
	recorder.Record(plantrace.Event{At: now, Plan: dec})
	recorder.Record(plantrace.Event{At: now, Contact: &plantrace.Contact{Machine: m, Starts: []contract.AttemptRef{ref}}})
	recorder.Record(plantrace.Event{At: now, Contact: &plantrace.Contact{Machine: m, Reports: []plantrace.Phase{{Ref: ref, Started: true}}}})
	recorder.Close()
	var buf bytes.Buffer
	if err := recorder.Write(&buf, plantrace.MaxBytes); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "recording")
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if err := compareRecording(t, path, fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))); err == nil || !strings.Contains(err.Error(), "no evidence") {
		t.Fatalf("unchanged schedule verdict: %v", err)
	}
	for _, lost := range []bool{true, false} {
		c := newComparison()
		if err := c.decide(1, dec); err != nil {
			t.Fatal(err)
		}
		contact := plantrace.Contact{Machine: m, Starts: []contract.AttemptRef{ref}}
		if lost {
			contact.Machine.Sample.FreeCPUs = 1
		}
		c.checkin(plantrace.Event{At: now, Sequence: 2, Contact: &contact})
		if (c.offers == 1) == lost || (c.firstUncertain != 0) != lost {
			t.Fatalf("lost=%v, confirmed=%d, uncertainty=%d", lost, c.offers, c.firstUncertain)
		}
	}
	c := comparison{deferred: map[contract.AttemptRef]contract.JobView{ref: j}}
	a := contract.RunningAttempt{Ref: ref, Machine: m.ID, StartedAt: now, Expected: map[string]uint64{"ram": 1 << 30}}
	s.Now = now.Add(time.Second)
	s.Usage = map[string]float64{"p": 2}
	s.Jobs[0].Running = &a
	s.Jobs[0].State = contract.StateRunning
	s.Machines[0].Running = []contract.RunningAttempt{a}
	s.Machines[0].Sample.Pools[0].FreeBytes -= 1 << 30
	s.Machines[0].Sample.Attempts = []contract.AttemptReading{{Ref: ref, Footprint: a.Expected}}
	projected := c.project(3, s)
	if projected.Jobs[0].Running != nil || projected.Usage["p"] != 1 || len(projected.Machines[0].Running) != 0 ||
		len(projected.Machines[0].Sample.Attempts) != 0 || projected.Machines[0].Sample.Pools[0].FreeBytes != 8<<30 ||
		s.Machines[0].Sample.Pools[0].FreeBytes != 7<<30 || c.firstUncertain != 0 {
		t.Fatal("deferred attempt changed the baseline or kept its charge")
	}
	s.Jobs = nil
	if later := c.project(4, s); c.firstUncertain != 4 || len(later.Jobs) != 1 || later.Jobs[0].State != contract.StateQueued {
		t.Fatal("observed completion removed a deferred job")
	}
}

// The head waits for a one-shot holder on A. A peer can take the last
// project slot now, or after the limit increases. In the latter schedule
// the head can launch as soon as the holder exits.
func TestOpeningDeliveryOutcome(t *testing.T) {
	for _, class := range []string{"experiment", "production"} {
		t.Run(class, func(t *testing.T) {
			now := time.Unix(100, 0).UTC()
			machine := func(id string) contract.MachineView {
				return contract.MachineView{ID: id, Fresh: true, Lending: true, Role: "node",
					Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 2, RAMBytes: 8 << 30},
					Sample:    contract.Sample{At: now, FreeCPUs: 2, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 8 << 30}}}}
			}
			job := func(id, host string, cores int) contract.JobView {
				return contract.JobView{ID: id, Project: "p", Class: class, Queued: now, PinHost: host, State: contract.StateQueued, Ready: true,
					Variants: []contract.Variant{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: cores, FirstRunHost: 1 << 30}}}
			}
			head, peer, holder := job("head", "a", 2), job("peer", "b", 1), job("holder", "a", 1)
			head.Queued = now.Add(-time.Hour)
			holder.Project = "other"
			head.Work = "head"
			peer.Work = "peer"
			holder.Work = "holder"
			run := func(j *contract.JobView, m *contract.MachineView) {
				a := contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Machine: m.ID, Class: j.Class, Cores: 1, Expected: map[string]uint64{"ram": 1 << 30}, StartedAt: now}
				j.State, j.Running = contract.StateRunning, &a
				m.Running = []contract.RunningAttempt{a}
				m.Sample.FreeCPUs--
			}
			a, b := machine("a"), machine("b")
			run(&holder, &a)
			a.Sample.Attempts = []contract.AttemptReading{{Ref: holder.Running.Ref, Footprint: holder.Running.Expected, Clean: true}}
			a.Sample.Pools[0].FreeBytes -= 1 << 30
			var events []plantrace.Event
			decision := func(limit int, jobs ...contract.JobView) {
				a.Sample.At, b.Sample.At = now, now
				s := contract.Snapshot{Now: now, Machines: []contract.MachineView{a, b}, Jobs: jobs, Policy: contract.Policy{Limits: map[string]int{"p": limit}}}
				p := plan.New().Plan(s)
				d := &plantrace.Decision{Input: s, Starts: p.Starts, Ranked: p.Ranked, Stops: p.Stops, PrewarmJobs: p.PrewarmJobs}
				for _, st := range p.Starts {
					d.Grants = append(d.Grants, contract.AttemptRef{Job: st.Job, Attempt: 1})
				}
				events = append(events, plantrace.Event{At: now, Plan: d})
			}
			contact := func(m contract.MachineView, offer string, started string) {
				m.Running = nil
				c := &plantrace.Contact{Machine: m}
				if offer != "" {
					c.Starts = []contract.AttemptRef{{Job: offer, Attempt: 1}}
				}
				if started != "" {
					c.Reports = []plantrace.Phase{{Ref: contract.AttemptRef{Job: started, Attempt: 1}, Started: true}}
				}
				events = append(events, plantrace.Event{At: now, Contact: c})
			}
			decision(1, head, peer, holder)
			contact(b, peer.ID, "")
			run(&peer, &b)
			b.Sample.Attempts = []contract.AttemptReading{{Ref: peer.Running.Ref, Footprint: peer.Running.Expected, Clean: true}}
			b.Sample.Pools[0].FreeBytes -= 1 << 30
			now = now.Add(time.Second)
			a = machine("a")
			decision(1, head, peer)
			contact(a, "", "")
			contact(b, "", peer.ID)
			now = now.Add(time.Second)
			decision(2, head, peer)
			contact(a, head.ID, "")
			contact(b, "", peer.ID)
			contact(a, "", head.ID)
			observed, candidate := newComparison(), newComparison()
			observed.baseline = true
			for i, e := range events {
				e.Sequence = uint64(i + 1)
				for _, c := range []*comparison{observed, candidate} {
					if e.Plan != nil {
						if err := c.decide(e.Sequence, e.Plan); err != nil {
							t.Fatal(err)
						}
					} else {
						c.checkin(e)
					}
				}
			}
			if observed.first[head.ID].Sub(candidate.first[head.ID]) != time.Second || candidate.first[peer.ID].Sub(observed.first[peer.ID]) != 2*time.Second {
				t.Fatalf("baseline %v, candidate %v, openings %v", observed.first, candidate.first, candidate.heads)
			}
			// Exercise the same framing, digest, custody and baseline checks
			// as a private capture, draining the bounded writer between events.
			var data bytes.Buffer
			synctest.Test(t, func(t *testing.T) {
				rec := plantrace.New()
				done := make(chan error, 1)
				go func() { done <- rec.Write(&data, plantrace.MaxBytes) }()
				for _, e := range events {
					rec.Record(e)
					synctest.Wait()
				}
				rec.Close()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
			path := filepath.Join(t.TempDir(), "interval")
			if err := os.WriteFile(path, data.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			err := compareRecording(t, path, fmt.Sprintf("%x", sha256.Sum256(data.Bytes())))
			if class == "production" {
				if err == nil || !strings.Contains(err.Error(), "protected deliveries delayed") {
					t.Fatalf("production verdict: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}
