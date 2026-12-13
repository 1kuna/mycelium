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

	openings                       map[string]*contract.Opening
	deferred                       map[contract.AttemptRef]contract.JobView
	alternate                      map[string]contract.RunningAttempt
	firstDeferral                  uint64
	firstUncertain                 uint64
	plans, protected               int
	starts, observed               int
	production, observedProduction int
}

func (c *comparison) uncertain(seq uint64) {
	if c.firstUncertain == 0 {
		c.firstUncertain = seq
	}
}

func (c *comparison) project(seq uint64, input contract.Snapshot) contract.Snapshot {
	s := input
	s.ProtectOpenings = true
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
			c.uncertain(seq)
			return true
		})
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

func sameGrant(a, b contract.Start) bool {
	return a.Job == b.Job && a.Variant == b.Variant && a.Machine == b.Machine &&
		slices.Equal(a.Devices, b.Devices) && maps.Equal(a.Expected, b.Expected) &&
		a.Cores == b.Cores && a.Whole == b.Whole && a.Prepare == b.Prepare &&
		a.AfterPrewarm == b.AfterPrewarm && maps.Equal(a.WholePeaks, b.WholePeaks)
}

func (c *comparison) decide(seq uint64, d *plantrace.Decision) error {
	s := c.project(seq, d.Input)
	p := plan.New().Plan(s)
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
	c.protected += len(p.Openings)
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
	}
	for i, st := range d.Starts {
		c.observed++
		if jobs[st.Job].Class == "production" {
			c.observedProduction++
		}
		if slices.ContainsFunc(p.Starts, func(x contract.Start) bool { return sameGrant(st, x) }) {
			continue
		}
		if c.firstDeferral == 0 {
			c.firstDeferral = seq
		}
		c.deferred[d.Grants[i]] = jobs[st.Job]
	}
	for _, st := range p.Starts {
		c.starts++
		if jobs[st.Job].Class == "production" {
			c.production++
		}
		if index := slices.IndexFunc(d.Starts, func(x contract.Start) bool { return sameGrant(st, x) }); index >= 0 {
			c.pending = append(c.pending, pendingStart{ref: d.Grants[index], grant: st})
			continue
		}
		// A different grant has no measured runtime, start acknowledgement
		// or release. Keep it charged until the end of this sensitivity run.
		c.uncertain(seq)
		c.alternate[st.Job] = contract.RunningAttempt{
			Ref: contract.AttemptRef{Job: st.Job, Attempt: -1}, Machine: st.Machine,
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
	compareRecording(t, path, os.Getenv("MYCE_REPLAY_SHA256"))
}

func compareRecording(t *testing.T, path, digest string) {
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
	c := comparison{delivered: map[contract.AttemptRef]bool{}, deferred: map[contract.AttemptRef]contract.JobView{}, alternate: map[string]contract.RunningAttempt{}}
	for seq := uint64(1); ; seq++ {
		e, err := plantrace.Read(stream)
		if err != nil || e.Sequence != seq {
			t.Fatalf("incomplete event %d", seq)
		}
		if e.Complete != nil {
			break
		}
		if e.Contact != nil {
			c.checkin(e)
		}
		if e.Plan != nil {
			if err := c.decide(seq, e.Plan); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Logf("%d plans, %d protected head observations, %d confirmed baseline starts, %d candidate grants, first deferral %d", c.plans, c.protected, baseline.Started, c.starts, c.firstDeferral)
	if c.firstUncertain != 0 {
		t.Fatalf("indeterminate from event %d", c.firstUncertain)
	}
	if c.offers != baseline.Started || len(c.pending) > 0 {
		t.Fatalf("only %d of %d recorded starts had legal candidate deliveries", c.offers, baseline.Started)
	}
	if c.production < c.observedProduction || c.starts < c.observed {
		t.Fatal("production or fill regressed")
	}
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
	d.ProtectOpenings()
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
		if !slices.Contains(report.Starts, x.ref) {
			// A check-in may predate the earliest legal offer, e.g. while
			// waiting for a fresh sample. Keep the grant pending.
			continue
		}
		if why != "" {
			c.uncertain(e.Sequence)
			continue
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
			c := comparison{plans: 1, candidate: candidate, snapshot: s, delivered: map[contract.AttemptRef]bool{},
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
	compareRecording(t, path, fmt.Sprintf("%x", sha256.Sum256(buf.Bytes())))
	for _, lost := range []bool{true, false} {
		c := comparison{delivered: map[contract.AttemptRef]bool{}}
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
		s.Machines[0].Sample.Pools[0].FreeBytes != 7<<30 || c.firstUncertain != 3 {
		t.Fatal("deferred attempt changed the baseline or kept its charge")
	}
	s.Jobs = nil
	if later := c.project(4, s); len(later.Jobs) != 1 || later.Jobs[0].State != contract.StateQueued {
		t.Fatal("observed completion removed a deferred job")
	}
}
