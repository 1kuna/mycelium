package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Synthetic retained queue: eight current jobs, sixteen workers and independent
// per-execution storage, work and alert evidence. No fleet data.
func retainedStatusFixture(tb testing.TB, retained int) *Queue {
	q, c := fixture(tb)
	q.s.WorkObservations = map[string]WorkObservation{}
	q.s.StorageObservations = map[string]StorageObservation{}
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
		id, now := fmt.Sprintf("current-%02d", i), c.Now()
		q.s.Jobs[id] = &Job{ID: id, State: "running", Machine: fmt.Sprintf("worker-%02d", i), Queued: now, StartedAt: &now, Spec: Spec{Project: "example", Name: id}, Attempt: 1}
	}
	return q
}

func TestStatusCompactRetainedEvidence(t *testing.T) {
	small := retainedStatusFixture(t, 8)
	large := retainedStatusFixture(t, 8000)
	// Retained driver snapshots must stay out of the default fleet response.
	large.s.Machines["worker-00"].Devices = []MachineDevice{{ID: "0", FaultEvidence: []*FaultEvidence{{Event: "retained-driver-event", Host: map[string]string{"meminfo": strings.Repeat("0", 8192)}}}}}
	small.s.Machines["worker-00"].Devices = []MachineDevice{{ID: "0"}}
	smallJSON := statusViewResponse(t, small, "/api/status?view=snapshot")
	largeJSON := statusViewResponse(t, large, "/api/status?view=snapshot")
	if strings.Contains(largeJSON, "retained-driver-event") || len(large.s.Machines["worker-00"].Devices[0].FaultEvidence) != 1 {
		t.Fatal("compact projection leaked or mutated fault evidence")
	}
	// Only the retained count's decimal width should change the response size.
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
			q.statusCache.key = planKey{}
			if _, err := q.cachedStatus(false, ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
	smallAllocs, largeAllocs := refreshAllocs(small), refreshAllocs(large)
	// Allow runtime noise while detecting copies across 1000 times more rows.
	if largeAllocs > 2*smallAllocs {
		t.Fatalf("retention amplified construction allocations: %.0f -> %.0f", smallAllocs, largeAllocs)
	}
	var s Snapshot
	if err := json.Unmarshal([]byte(largeJSON), &s); err != nil {
		t.Fatal(err)
	}
	if len(s.Jobs) != 8 || len(s.Machines) != 16 || s.Summary.RetainedJobs != 8008 || len(s.WorkCurves) != 0 || len(s.StorageObservations) != 0 || len(s.HealthAlerts) != 0 || s.FileStore != nil {
		t.Fatal("default retained diagnostics or hid current work")
	}
	if len(large.s.WorkObservations) != 8000 || len(large.s.Health.Events) != 8000 {
		t.Fatal("projection changed retained evidence")
	}
	// Default status never materializes the retained generation. The plan its
	// waiting row reads decodes only current work and the planner's catalogs.
	q, c := fixture(t)
	j := submit(t, q, spec("production"))
	before := q.readGeneration
	var compact CompactStatus
	for i, want := range []string{"150s left to start", "147s left to start"} {
		data := statusViewResponse(t, q, "/api/status")
		if err := json.Unmarshal([]byte(data), &compact); err != nil || len(compact.Jobs) != 1 || compact.Freshness == nil ||
			compact.Freshness.Cached != (i == 1) || !strings.Contains(strings.Join(compact.Lines(true), "\n"), want) ||
			!strings.Contains(statusViewResponse(t, q, "/"), want) {
			t.Fatalf("compact startup countdown missing %q on read %d: %s, %v", want, i, data, err)
		}
		c.Advance(3 * time.Second)
	}
	row := compact.Jobs[0]
	if row.StatusStartup == nil || !row.StartBy.Equal(*j.Spec.StartBy) || row.StartWindow != ProductionStartTimeout || row.StartCapacityBudget != ProductionStartTimeout ||
		row.StartCapacityWaiting || strings.Contains(row.Reason, "left to start") {
		t.Fatalf("compact startup evidence: %+v", row)
	}
	if before.state.Jobs != nil {
		t.Fatal("default materialized retained jobs")
	}
	if err := q.update(func() error {
		q.touchMachine("ghost")
		q.s.Machines["ghost"] = &Machine{ID: "ghost", Gone: true, Replacement: &MachineReplacement{Machine: "worker", Device: "0"}}
		row := q.touchJob(j.ID)
		row.Attempt, row.State = 1, "failed" // Pending physical cleanup stays visible.
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Synthetic conditions fold by kind. Publish directly to avoid maintenance clearing them.
	since := c.Now()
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
	summary, _ := json.Marshal(current.Summary)
	want := []StatusAlertGroup{
		{Kind: "efficiency/reservation_gap_gb", Count: 2, Since: since},
		{Kind: "recipe", Count: 2, Since: since, Scopes: map[string]int{"worker": 1, "peer": 1}},
		{Kind: "efficiency/wasted_attempts", Count: 1, Since: since, Scopes: map[string]int{"worker": 1}},
	}
	if len(current.Jobs) != 1 || strings.Contains(string(summary), "private") || strings.Contains(string(summary), "profile") || !reflect.DeepEqual(current.Summary.Alerts, want) {
		t.Fatal("cleanup/alert projection", string(summary))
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

// Lines is the text view: the same fields, reasons bounded to one line. The
// status page shows these same lines.
func (c CompactStatus) Lines(full bool) []string {
	var jobs, hyphas []string
	now := c.renderTime()
	for _, j := range c.Jobs {
		jobs = append(jobs, j.lines(full, now)...)
	}
	for _, p := range c.Paused {
		jobs = append(jobs, p.lines()...)
	}
	if jobs == nil {
		jobs = []string{"No jobs yet."}
	}
	for _, h := range c.Hyphas {
		hyphas = append(hyphas, "hypha "+h.ID+": "+h.summary())
		for _, d := range h.details() {
			hyphas = append(hyphas, "  "+d)
		}
	}
	return slices.Concat([]string{c.header()}, c.noticeLines(), jobs, hyphas, c.footerLines())
}
