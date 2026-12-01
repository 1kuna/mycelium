package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// Synthetic retained queue: eight current jobs, sixteen workers and independent
// per-execution storage, work, alert and efficiency evidence. No fleet data.
func retainedStatusFixture(tb testing.TB, retained int) *Queue {
	tb.Helper()
	c := &fakeClock{now: time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(tb.TempDir(), "queue.db"), tb.TempDir(), c)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { q.Close() })
	q.s.WorkObservations = map[string]WorkObservation{}
	q.s.StorageObservations = map[string]StorageObservation{}
	q.efficiencyView = &EfficiencyReport{At: c.Now(), Restrictions: []ProjectRestrictions{{Project: "example", UnjustifiedHostPins: 3}}}
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("worker-%02d", i)
		q.s.Machines[id] = &Machine{ID: id, HostID: id, GPU: "fake", LastSeen: c.Now(), TotalMemoryGB: 24, FreeMemoryGB: 16, HostAvailableMemoryGB: 32, FreeHostMemoryGB: 24}
	}
	for i := 0; i < retained; i++ {
		id := fmt.Sprintf("history-%05d", i)
		q.s.Jobs[id] = &Job{ID: id, State: "succeeded", ReleaseConfirmed: true, Queued: c.Now().Add(-time.Duration(i+1) * time.Second), Spec: Spec{Project: "example", Name: id}, Attempt: 1}
		q.s.WorkObservations[id] = WorkObservation{Job: id, Machine: "worker-00", Attempt: 1, Samples: 8, LastSeconds: 20, RecordedAt: c.Now(), Key: ObservationKey{Work: id, Hardware: strings.Repeat("h", 64), Fingerprint: strings.Repeat("f", 64), Environment: strings.Repeat("e", 64), Configuration: strings.Repeat("c", 64)}}
		q.s.StorageObservations[id] = StorageObservation{RecordedAt: c.Now(), Execution: Execution{ID: id, Attempt: 1}, LowerBoundReason: strings.Repeat("retained evidence ", 32)}
		q.s.Health.Events = append(q.s.Health.Events, HealthAlert{DeliveryID: id, Kind: "production_attempt_lost", JobID: id, At: c.Now(), Delivered: true})
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprintf("current-%02d", i)
		q.s.Jobs[id] = &Job{ID: id, State: "running", Machine: fmt.Sprintf("worker-%02d", i), Queued: c.Now(), StartedAt: statusTestTime(c.Now()), Spec: Spec{Project: "example", Name: id}, Attempt: 1}
	}
	return q
}

func statusTestTime(t time.Time) *time.Time { return &t }

func TestStatusCompactRetainedEvidence(t *testing.T) {
	small := retainedStatusFixture(t, 8)
	large := retainedStatusFixture(t, 8000)
	// Retained driver snapshots must stay out of the default fleet response.
	large.s.Machines["worker-00"].Devices = []MachineDevice{{ID: "0", FaultEvidence: []*FaultEvidence{{Event: "retained-driver-event", Host: map[string]string{"meminfo": strings.Repeat("0", 8192)}}}}}
	small.s.Machines["worker-00"].Devices = []MachineDevice{{ID: "0"}}
	smallJSON, err := small.cachedStatusJSON()
	if err != nil {
		t.Fatal(err)
	}
	largeJSON, err := large.cachedStatusJSON()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(largeJSON, "retained-driver-event") || len(large.s.Machines["worker-00"].Devices[0].FaultEvidence) != 1 {
		t.Fatal("compact projection leaked or mutated fault evidence")
	}
	// Only the retained count's decimal width changes. No retained collection
	// should enter the default capture, projection, or wire response.
	if len(largeJSON) > len(smallJSON)+16 {
		t.Fatalf("retention amplified default: %d -> %d", len(smallJSON), len(largeJSON))
	}
	refreshAllocs := func(q *Queue) float64 {
		// OS admission probes allocate and yield independently of retained
		// evidence. Admit once before measuring response construction.
		ctx, release, err := q.requestBudgets.projectionContext(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		return testing.AllocsPerRun(3, func() {
			allocation := projectionAllocation(ctx)
			mark := allocation.markProjection()
			defer allocation.rewindProjection(mark)
			q.statusCache.data = ""
			if _, err := q.cachedStatusJSON(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
	smallAllocs, largeAllocs := refreshAllocs(small), refreshAllocs(large)
	// Two times the small capture allows runtime noise while detecting a return
	// to per-retained-row copies (a 1000-fold fixture cardinality difference).
	if largeAllocs > 2*smallAllocs {
		t.Fatalf("retention amplified construction allocations: %.0f -> %.0f", smallAllocs, largeAllocs)
	}
	var s Snapshot
	if err = json.Unmarshal([]byte(largeJSON), &s); err != nil {
		t.Fatal(err)
	}
	if len(s.Jobs) != 8 || len(s.Machines) != 16 || s.Summary.RetainedJobs != 8008 || s.Efficiency != nil || len(s.WorkCurves) != 0 || len(s.StorageObservations) != 0 || len(s.HealthAlerts) != 0 || s.FileStore != nil {
		t.Fatal("default retained diagnostics or hid current work")
	}
	if len(large.s.WorkObservations) != 8000 || len(large.s.Health.Events) != 8000 {
		t.Fatal("projection changed retained evidence")
	}
	// Published inputs must stay cold: default status never materializes the
	// immutable retained generation just to omit it again at encoding time.
	q, c := fixture(t)
	j := submit(t, q, spec("experiment"))
	const workKey = "work_observations/cold-status-curve"
	if err := q.update(func() error {
		q.touchCatalog(workKey)
		q.s.WorkObservations = map[string]WorkObservation{
			"cold-status-curve": {Job: j.ID, RecordedAt: c.Now(), Samples: 3},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := q.readGeneration
	record := readGet(before.root, workKey)
	if record == nil || record.decoded.Load() {
		t.Fatal("fixture must publish a cold diagnostic record")
	}
	_ = readStatusOptions(t, q, "")
	if before.state.Jobs != nil || before.liveState.Jobs != nil || record.decoded.Load() {
		t.Fatal("default materialized retained jobs or diagnostic planning inputs")
	}
	q.statusCache.data = ""
	if err := q.update(func() error {
		q.touchMachine("ghost")
		q.s.Machines["ghost"] = &Machine{ID: "ghost", Gone: true, Replacement: &MachineReplacement{Machine: "worker", Device: "0"}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Duplicate conditions fold into one group per kind (live: 18 work profiles
	// with one regression were 18 lines); recipe identities never leak.
	since := c.Now()
	// Status reads committed state; commit the job mutation.
	if err := q.update(func() error {
		q.touchJob(j.ID)
		q.s.Jobs[j.ID].Attempt = 1
		q.s.Jobs[j.ID].State = "failed" // Pending physical cleanup stays visible.
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Commit maintenance clears managed conditions that have no live source,
	// so publish these grouping inputs directly as committed base state.
	q.mu.Lock()
	q.s.Health.Conditions = map[string]healthCondition{
		"recipe/worker/private/path":              {Active: true, Since: since},
		"recipe/peer/" + strings.Repeat("ab", 16): {Active: true, Since: since},
		"efficiency/work:profile:" + strings.Repeat("1", 64) + ":declared/reservation_gap_gb": {Active: true, Since: since.Add(time.Minute)},
		"efficiency/work:profile:" + strings.Repeat("2", 64) + ":learned/reservation_gap_gb":  {Active: true, Since: since},
		"efficiency/worker/wasted_attempts":                                                   {Active: true, Since: since},
		"efficiency/project:p/wait_holds_seconds":                                             {Active: false, Since: since},
	}
	q.publishReadRecords(map[string][]byte{"state": nil})
	q.publishReadRuntime()
	q.mu.Unlock()
	current := readStatusOptions(t, q, "")
	data, _ := json.Marshal(current.Summary)
	want := []StatusAlertGroup{
		{Kind: "efficiency/reservation_gap_gb", Count: 2, Since: since},
		{Kind: "recipe", Count: 2, Since: since, Scopes: map[string]int{"worker": 1, "peer": 1}},
		{Kind: "efficiency/wasted_attempts", Count: 1, Since: since, Scopes: map[string]int{"worker": 1}},
	}
	if len(current.Jobs) != 1 || strings.Contains(string(data), "private") || strings.Contains(string(data), "profile") || len(current.Summary.Alerts) != len(want) {
		t.Fatal("cleanup/alert projection", string(data))
	}
	for i, g := range current.Summary.Alerts {
		if g.Kind != want[i].Kind || g.Count != want[i].Count || !g.Since.Equal(want[i].Since) || !maps.Equal(g.Scopes, want[i].Scopes) {
			t.Fatalf("alert group %d: %+v want %+v", i, g, want[i])
		}
	}
	if slices.ContainsFunc(current.Machines, func(m *Machine) bool { return m.ID == "ghost" }) {
		t.Fatal("default listed a replaced worker identity")
	}
	if section := readStatusOptions(t, q, "?sections=machines"); slices.ContainsFunc(section.Machines, func(m *Machine) bool { return m.ID == "ghost" }) {
		t.Fatal("machines section listed a replaced worker identity")
	}
	if full := readStatusOptions(t, q, "?detail=full"); !slices.ContainsFunc(full.Machines, func(m *Machine) bool { return m.ID == "ghost" }) {
		t.Fatal("full status hid replaced worker history")
	}
}
