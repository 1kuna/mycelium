package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func watchedMachineView(id string, cores int, free float64, running ...contract.RunningAttempt) contract.MachineView {
	return contract.MachineView{ID: id, Fresh: true, Lending: true, Running: running,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin"}, LogicalCPUs: cores, RAMBytes: 16 << 30, Devices: []contract.Device{{ID: "metal:0", Platform: "metal", Unified: true}}},
		Sample:    contract.Sample{At: t0, FreeCPUs: free, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}}}
}

func attempt(job string) contract.RunningAttempt {
	return contract.RunningAttempt{Ref: contract.AttemptRef{Job: job, Attempt: 1}, StartedAt: t0}
}

func TestWatchDoesNotShowAStaleMemoryReadingAsCurrent(t *testing.T) {
	m := watchedMachineView("worker", 4, 2)
	m.Sample.MemoryStale = true
	w := &Watch{}
	check := func(stale bool) {
		t.Helper()
		view := contract.View{At: t0, Machines: []contract.MachineView{m}}
		f := newFake()
		f.view = view
		h := Handler(f, fakeBlobs{}, Options{Token: token})
		var status struct {
			Machines []machineRow `json:"machines"`
		}
		body := serve(h, call{method: "GET", path: "/api/status?sections=machines"}).Body
		if err := json.Unmarshal(body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		report := status.Machines[0]
		p := seePicture(t, w, contract.Snapshot{Now: t0, Machines: view.Machines}, contract.Plan{}, nil)
		got := p.Machines[0]
		if report.Sample.MemoryStale != stale || report.FreeMemoryGB != 12 {
			t.Fatalf("machine report lost sample provenance: %+v", report)
		}
		if stale {
			if got.MemUsed != nil || got.Used == nil {
				t.Fatalf("stale RAM should hide only the memory reading: %+v", got)
			}
		} else if got.MemUsed == nil || float64(got.Memory-*got.MemUsed)/gib != report.FreeMemoryGB {
			t.Fatalf("fresh Watch memory %+v disagrees with machine report %+v", got, report)
		}
	}
	check(true)
	m.Sample.MemoryStale = false
	check(false)
}

func TestWatchAndMachineStatusUseOneMemoryTotal(t *testing.T) {
	m := watchedMachineView("worker", 4, 2)
	m.Inventory.Devices = []contract.Device{{ID: "card:0", Platform: "cuda", MemoryBytes: 8 * gib}}
	m.Sample.Pools[0].CapacityBytes = 14 * gib
	m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: "card:0", CapacityBytes: 7 * gib, FreeBytes: 4 * gib})
	v := contract.View{At: t0, Machines: []contract.MachineView{m}}
	row := machineRows(v)[0]
	p := seePicture(t, &Watch{}, contract.Snapshot{Now: t0, Machines: v.Machines}, contract.Plan{}, nil)
	worker, card := p.Machines[0], p.Machines[0].Graphics[0]
	if worker.MemUsed == nil || float64(worker.Memory)/gib != row.TotalMemoryGB ||
		float64(worker.Memory-*worker.MemUsed)/gib != row.FreeMemoryGB {
		t.Fatalf("host memory does not reconcile: Watch %+v, status %+v", worker, row)
	}
	if card.MemUsed == nil || float64(card.Memory)/gib != row.Devices[0].TotalMemoryGB ||
		float64(card.Memory-*card.MemUsed)/gib != row.Devices[0].FreeMemoryGB {
		t.Fatalf("device memory does not reconcile: Watch %+v, status %+v", card, row.Devices[0])
	}
}

func seePicture(t *testing.T, w *Watch, s contract.Snapshot, p contract.Plan, runs []contract.Observation) picture {
	t.Helper()
	w.last.Store(&seen{s, p, runs})
	w.note()
	_, plain, _, err := w.picture()
	if err != nil {
		t.Fatal(err)
	}
	var out picture
	if err := json.Unmarshal(plain, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// A computer that goes takes its cores out of the whole, and its note counts
// only the jobs really seen elsewhere since.
func TestWatchFollowsWorkOffAComputerThatGoes(t *testing.T) {
	w := &Watch{}
	jobs := []contract.JobView{{ID: "a", Entry: "render", State: contract.StateRunning}, {ID: "b", Entry: "render", State: contract.StateRunning}, {ID: "c", Entry: "tests", State: contract.StateQueued}}
	one, two := watchedMachineView("Kims-Mac-mini.local-459f076b7394", 10, 2, attempt("a"), attempt("b")), watchedMachineView("tower", 8, 8)
	plan := contract.Plan{Ranked: []string{"c"}, Reasons: map[string]contract.Reason{"c": {Code: contract.ReasonWaitingForRoom}}}
	p := seePicture(t, w, contract.Snapshot{Now: t0, Machines: []contract.MachineView{one, two}, Jobs: jobs}, plan, []contract.Observation{})
	if m := p.Machines[0]; m.Name != "Kims Mac mini" || m.Running != 2 || *m.Used != 8 || *m.MemUsed != 4<<30 || m.Graphics[0].Busy != nil {
		t.Fatalf("machine drawn as %+v", m)
	}
	if p.Waiting.Total != 1 || p.Waiting.Next[0].Why != "every computer that can run it is full" || len(p.Notes) != 0 {
		t.Fatalf("waiting %+v, notes %+v", p.Waiting, p.Notes)
	}

	one.Silent, one.Fresh = true, false
	p = seePicture(t, w, contract.Snapshot{Now: t0.Add(10 * time.Second), Machines: []contract.MachineView{one, two}, Jobs: jobs}, plan, []contract.Observation{})
	if n := p.Notes[0]; n.Kind != "quiet" || n.Jobs != 2 || n.Moved != 0 {
		t.Fatalf("note %+v", n)
	}
	if h := p.History[len(p.History)-1]; h.Cores != 8 || h.Computers != 1 {
		t.Fatalf("the whole is %+v", h)
	}
	if p.Machines[0].Jobs[0].Phase != "lost" || p.Machines[0].Used != nil {
		t.Fatalf("a silent computer is drawn as working: %+v", p.Machines[0])
	}

	// Once the queue gives up on it, its old reservations are nobody's work.
	one.Running[0].Inactive, one.Running[1].Inactive = true, true
	two.Running = []contract.RunningAttempt{attempt("a")}
	p = seePicture(t, w, contract.Snapshot{Now: t0.Add(20 * time.Second), Machines: []contract.MachineView{one, two}, Jobs: jobs}, plan,
		[]contract.Observation{{Job: "b", Machine: "tower", Outcome: contract.OutcomeAccepted, At: t0.Add(15 * time.Second), Run: 5 * time.Second}})
	if p.Machines[0].Running != 0 || p.Machines[1].Running != 1 {
		t.Fatalf("a job is drawn on two computers: %+v", p.Machines)
	}
	if p.Notes[0].Moved != 2 || p.Done.Today != 1 {
		t.Fatalf("note %+v, done %+v", p.Notes[0], p.Done)
	}
}

func TestWatchSerializesZeroHandoffs(t *testing.T) {
	w := &Watch{}
	m := watchedMachineView("sample", 8, 2, attempt("work"))
	seePicture(t, w, contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}}, contract.Plan{}, nil)
	seePicture(t, w, contract.Snapshot{Now: t0.Add(time.Second)}, contract.Plan{}, nil)
	_, body, _, err := w.picture()
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Notes []struct {
			Moved *int `json:"moved"`
		} `json:"notes"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.Notes) != 1 || wire.Notes[0].Moved == nil || *wire.Notes[0].Moved != 0 {
		t.Fatalf("expected an explicit zero before observing a handoff: %s", body)
	}
}

// Runs count by when they finished, though a computer long out of touch
// reports old ones late. Paused jobs and jobs held to one full computer say so.
func TestWatchCountsLateReportsAndExplainsTiedJobs(t *testing.T) {
	run := func(job string, ago time.Duration) contract.Observation {
		return contract.Observation{Job: job, Machine: "tower", Outcome: contract.OutcomeAccepted, At: t0.Add(-ago), Run: time.Second}
	}
	s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{watchedMachineView("tower", 8, 0)}, Jobs: []contract.JobView{
		{ID: "tied", PinHost: "tower", State: contract.StateQueued}, {ID: "only", Allowed: []string{"tower"}, State: contract.StateQueued}, {ID: "off", State: contract.StatePaused}}}
	full := contract.Reason{Code: contract.ReasonWaitingForRoom, Machine: "tower"}
	p := seePicture(t, &Watch{}, s, contract.Plan{Reasons: map[string]contract.Reason{"tied": full, "only": full}},
		[]contract.Observation{run("a", time.Hour), run("late", 30*time.Hour), run("b", time.Minute)})
	if p.Done.Today != 2 || p.Done.By["tower"] != 2 {
		t.Errorf("finished %+v", p.Done)
	}
	if p.Waiting.Total != 2 || p.Waiting.Paused != 1 || len(p.Waiting.Why) != 1 || p.Waiting.Why[0].Text != "it's tied to tower, which is full" {
		t.Errorf("waiting %+v", p.Waiting)
	}
}

func TestWatchHistoryCountsOnlyJobsStillWaiting(t *testing.T) {
	s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{watchedMachineView("tower", 8, 8)}, Jobs: []contract.JobView{
		{ID: "starting", State: contract.StateQueued},
		{ID: "waiting", State: contract.StateQueued},
		{ID: "paused", State: contract.StatePaused},
	}}
	plan := contract.Plan{Starts: []contract.Start{{Job: "starting", Machine: "tower"}}}
	p := seePicture(t, &Watch{}, s, plan, nil)
	if p.Waiting.Total != 1 || p.History[0].Waiting != p.Waiting.Total {
		t.Fatalf("history waiting = %d, current waiting = %d, want 1 in both", p.History[0].Waiting, p.Waiting.Total)
	}
}

func TestWatchHistoryContinuesAfterClockMovesBack(t *testing.T) {
	w := &Watch{}
	snap := contract.Snapshot{Now: t0}
	seePicture(t, w, snap, contract.Plan{}, nil)
	snap.Now = t0.Add(-time.Hour)
	w.noted.Store(t0.UnixNano())
	w.See(snap, contract.Plan{}, nil)
	if got := w.noted.Load(); got != snap.Now.UnixNano() {
		t.Fatalf("notebook was not scheduled at corrected time: %d", got)
	}
	p := seePicture(t, w, snap, contract.Plan{}, nil)
	if len(p.History) != 1 || p.History[0].At != snap.Now.Unix() {
		t.Fatalf("history after clock went back an hour: %+v", p.History)
	}
	snap.Now = snap.Now.Add(5 * time.Second)
	p = seePicture(t, w, snap, contract.Plan{}, nil)
	if len(p.History) != 2 || p.History[1].At != snap.Now.Unix() {
		t.Fatalf("history did not resume at the next sampling interval: %+v", p.History)
	}
}

func TestWatchShowsRecoveryForBlockedJobs(t *testing.T) {
	s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{watchedMachineView("worker", 8, 0)},
		Jobs: []contract.JobView{
			{ID: "piece", State: contract.StatePaused, Reason: &contract.Reason{
				Code: contract.ReasonPaused, Owner: contract.OwnerYou, Next: "myce resume parent"}},
			{ID: "render", State: contract.StateQueued},
			{ID: "retrying", State: contract.StateQueued},
		}}
	p := contract.Plan{Reasons: map[string]contract.Reason{
		"piece":    {Code: contract.ReasonPaused, Owner: contract.OwnerYou, Next: "myce resume piece"},
		"render":   {Code: contract.ReasonParityRequired, Owner: contract.OwnerYou, Next: "record approval with myce parity add"},
		"retrying": {Code: contract.ReasonRetrying, Owner: contract.OwnerMycelium, Next: "nothing"},
	}}
	w := &Watch{}
	w.last.Store(&seen{snap: s, plan: p})
	_, plain, _, err := w.picture()
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Waiting struct {
			Actions []struct{ Job, Next string }
		}
	}
	if err := json.Unmarshal(plain, &body); err != nil {
		t.Fatal(err)
	}
	a := body.Waiting.Actions
	if len(a) != 2 || a[0].Job != "piece" || a[0].Next != "myce resume parent" ||
		a[1].Job != "render" || a[1].Next != "record approval with myce parity add" {
		t.Fatalf("Watch recovery actions = %+v", a)
	}
}

// The saving compares measured runs, and one computer is credited with the
// most jobs it ever ran at once.
func TestWatchComparesWithTheQuickestComputerAlone(t *testing.T) {
	var runs []contract.Observation
	add := func(machine string, start, run int) {
		runs = append(runs, contract.Observation{Job: fmt.Sprint(len(runs)), Work: "w", Name: "p/render", Machine: machine, Outcome: contract.OutcomeAccepted,
			Run: time.Duration(run) * time.Second, At: t0.Add(time.Duration(start+run) * time.Second)})
	}
	for i := range 4 { // two at once on a, one at a time on b
		add("a", i*10, 10)
		add("a", i*10, 10)
		add("b", i*10, 10)
	}
	b := largestBatch(runs)
	if b == nil || b.Jobs != 12 || b.Shared != 2 || b.Took != 40 || b.Machine != "a" || b.Alone != 60 || b.Name != "render" {
		t.Fatalf("batch %+v", b)
	}
	if one := largestBatch(runs[:2]); one != nil {
		t.Fatalf("a saving from one computer: %+v", one)
	}
}

func TestWatchNeedsTheFleetTokenAndAnswersOncePerPlan(t *testing.T) {
	w := &Watch{}
	h := Handler(&fakeQueue{}, fakeBlobs{}, Options{Token: "secret", Watch: w})
	get := func(path, tag string, auth bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if auth {
			r.SetBasicAuth("myce", "secret")
		}
		if tag != "" {
			r.Header.Set("If-None-Match", tag)
		}
		out := httptest.NewRecorder()
		h.ServeHTTP(out, r)
		return out
	}
	for _, path := range []string{"/", "/api/watch"} {
		if got := get(path, "", false).Code; got != http.StatusUnauthorized {
			t.Fatalf("%s without the token: %d", path, got)
		}
	}
	if got := get("/api/watch", "", true).Code; got != http.StatusServiceUnavailable {
		t.Fatalf("before the first plan: %d", got)
	}
	w.last.Store(&seen{snap: contract.Snapshot{Now: t0}})
	first := get("/api/watch", "", true)
	unchanged := get("/api/watch", first.Header().Get("ETag"), true)
	if first.Code != http.StatusOK || unchanged.Code != http.StatusNotModified {
		t.Fatal("an unchanged picture was sent twice")
	}
	alerts := get("/api/status?sections=alerts", "", true)
	if alerts.Code != http.StatusOK {
		t.Fatalf("status alerts: %d", alerts.Code)
	}
	for name, response := range map[string]*httptest.ResponseRecorder{
		"picture":       first,
		"not modified":  unchanged,
		"status alerts": alerts,
	} {
		if got := response.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("%s Cache-Control = %q, want no-store", name, got)
		}
	}
	page := get("/", "", true)
	if page.Code != http.StatusOK || !strings.Contains(page.Header().Get("Content-Security-Policy"), "connect-src 'self'") {
		t.Fatalf("page %d %v", page.Code, page.Header())
	}
	body := strings.ReplaceAll(page.Body.String(), "http://www.w3.org/2000/svg", "")
	if found := regexp.MustCompile(`(?i)<script[^>]+src|<iframe|@import|url\(|https?://`).FindString(body); found != "" {
		t.Errorf("the page fetches from outside: %q", found)
	}
}

func TestWatchDoesNotSendMaintenanceNotes(t *testing.T) {
	w := &Watch{}
	m := watchedMachineView("example-machine", 8, 0)
	const privateNote = "repairing a synthetic maintenance note"
	m.Off = privateNote
	w.last.Store(&seen{snap: contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}}})
	h := Handler(&fakeQueue{}, fakeBlobs{}, Options{Token: "fixture-watch-token", Watch: w})
	r := httptest.NewRequest(http.MethodGet, "/api/watch", nil)
	r.SetBasicAuth("myce", "fixture-watch-token")
	response := httptest.NewRecorder()
	h.ServeHTTP(response, r)
	body := response.Body.String()
	if response.Code != http.StatusOK || !strings.Contains(body, `"state":"off"`) {
		t.Fatalf("watch did not report the machine as off: %d %s", response.Code, body)
	}
	if strings.Contains(body, privateNote) {
		t.Fatal("watch sent the private maintenance note")
	}
}

func bigQueue(jobs int) (contract.Snapshot, contract.Plan, []contract.Observation) {
	s, p := contract.Snapshot{Now: t0}, contract.Plan{Reasons: map[string]contract.Reason{}}
	for i := range 20 {
		m := watchedMachineView(fmt.Sprintf("machine-%02d", i), 16, 1)
		for k := range 12 {
			id := fmt.Sprintf("run-%02d-%02d", i, k)
			m.Running = append(m.Running, attempt(id))
			s.Jobs = append(s.Jobs, contract.JobView{ID: id, Entry: "render", State: contract.StateRunning})
		}
		s.Machines = append(s.Machines, m)
	}
	var runs []contract.Observation
	for i := range jobs {
		id := fmt.Sprintf("job-%05d", i)
		s.Jobs = append(s.Jobs, contract.JobView{ID: id, Entry: "render", State: contract.StateQueued, Queued: t0})
		p.Ranked, p.Reasons[id] = append(p.Ranked, id), contract.Reason{Code: contract.ReasonWaitingForRoom}
		runs = append(runs, contract.Observation{Job: "done-" + id, Work: "w", Name: "p/render", Machine: fmt.Sprintf("machine-%02d", i%20), Outcome: contract.OutcomeAccepted, Run: time.Minute, At: t0.Add(time.Duration(i-jobs) * time.Second)})
	}
	return s, p, runs
}

func TestWatchHistoryDoesNotCountUnmeasuredCoresAsBusy(t *testing.T) {
	w := &Watch{}
	m := watchedMachineView("sample", 8, 0)
	m.Sample = contract.Sample{}
	seePicture(t, w, contract.Snapshot{Now: t0, Machines: []contract.MachineView{m}}, contract.Plan{}, nil)
	_, body, _, err := w.picture()
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		History []struct {
			Cores int      `json:"cores"`
			Used  *float64 `json:"used"`
		} `json:"history"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		t.Fatal(err)
	}
	if len(wire.History) != 1 || wire.History[0].Cores != 8 || wire.History[0].Used != nil {
		t.Fatalf("wanted eight cores with no busy reading: %s", body)
	}
}

// What the queue pays inside its lock, and what one picture costs outside it.
func BenchmarkWatch5000(b *testing.B) {
	s, p, runs := bigQueue(5000)
	b.Run("under-the-lock", func(b *testing.B) {
		w := &Watch{}
		b.ReportAllocs()
		for b.Loop() {
			w.See(s, p, runs)
		}
	})
	b.Run("notebook", func(b *testing.B) {
		w := &Watch{}
		w.last.Store(&seen{s, p, runs})
		for b.Loop() {
			w.note()
		}
	})
	b.Run("picture", func(b *testing.B) {
		w := &Watch{}
		b.ReportAllocs()
		var plain, zipped []byte
		for b.Loop() {
			w.last.Store(&seen{s, p, runs})
			w.batchLen = 0
			_, plain, zipped, _ = w.picture()
		}
		b.ReportMetric(float64(len(plain)), "bytes")
		b.ReportMetric(float64(len(zipped)), "zipped-bytes")
	})
}

func TestWatchFollowsAcceptedWorkAcrossObservationRetention(t *testing.T) {
	w := &Watch{}
	s := contract.Snapshot{Now: t0, Machines: []contract.MachineView{
		watchedMachineView("one", 8, 7, attempt("moving")),
	}}
	p := contract.Plan{}
	expired := contract.Observation{Job: "expired", At: t0.Add(-48 * time.Hour)}
	retained := contract.Observation{Job: "retained", At: t0.Add(-time.Minute)}
	seePicture(t, w, s, p, []contract.Observation{expired, retained})

	s.Now = t0.Add(5 * time.Second)
	s.Machines = nil
	seePicture(t, w, s, p, []contract.Observation{expired, retained})

	s.Now = t0.Add(10 * time.Second)
	done := contract.Observation{Job: "moving", Outcome: contract.OutcomeAccepted, At: s.Now}
	picture := seePicture(t, w, s, p, []contract.Observation{retained, done})
	if note := picture.Notes[0]; note.Moved != 1 || note.Jobs != 1 {
		t.Fatalf("handoff count = %d of %d, want 1 of 1", note.Moved, note.Jobs)
	}
}

func TestWatchRefreshesWhenPlansShareATimestamp(t *testing.T) {
	w := &Watch{}
	h := Handler(&fakeQueue{}, fakeBlobs{}, Options{Token: token, Watch: w})
	now := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	w.last.Store(&seen{snap: contract.Snapshot{Now: now}})
	first := serve(h, call{method: "GET", path: "/api/watch"})
	w.last.Store(&seen{snap: contract.Snapshot{Now: now, Jobs: []contract.JobView{{ID: "new", State: contract.StateQueued}}}})
	next := serve(h, call{method: "GET", path: "/api/watch", header: map[string]string{"If-None-Match": first.Header().Get("ETag")}})
	if next.Code != http.StatusOK || !strings.Contains(next.Body.String(), `"total":1`) {
		t.Fatalf("after one queued job: HTTP %d, %s", next.Code, next.Body)
	}
}
