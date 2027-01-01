package api

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
)

func at(d time.Duration) *time.Time { t := t0.Add(d); return &t }

func TestStatusNamesAGuestKernelWithoutThePatch(t *testing.T) {
	v := statusFixture()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, body.Kernel), []byte("Linux version 6"), 0o600); err != nil {
		t.Fatal(err)
	}
	v.Machines[0].Inventory.GuestKernel = body.LockNames(dir)
	if detail := Status(v, nil).Machines[0].Detail; !strings.Contains(detail, "guests: jobs that lock files start over") {
		t.Fatalf("status: %q", detail)
	}
}

func TestStatusNamesWheelViewWithdrawalAndMissingStagingDependency(t *testing.T) {
	v := statusFixture()
	inv := &v.Machines[0].Inventory
	inv.IsolatedEnvironmentBuilds = "bounded staging requires fuse2fs on PATH"
	inv.WheelImageViewFailure = "the worker could not create a copy-on-write environment view"
	m := Status(v, nil).Machines[0]
	detail := m.Detail
	if !strings.Contains(detail, "wheel images: "+inv.WheelImageViewFailure) ||
		!strings.Contains(detail, "isolated builds: "+inv.IsolatedEnvironmentBuilds) {
		t.Fatalf("missing capability reason in status: %q", detail)
	}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["wheel_image_view_failure"] != inv.WheelImageViewFailure {
		t.Fatalf("missing structured capability reason in status: %s", data)
	}
}

func TestStatusReportsPackageCapabilities(t *testing.T) {
	v := statusFixture()
	machine := &v.Machines[0]
	machine.Inventory.Fingerprint = "test-worker"
	machine.Inventory.IsolatedEnvironmentBuilds = contract.IsolatedBuildProbePending
	m := Status(v, nil).Machines[0]
	if m.IsolatedPythonBuilds != contract.IsolatedBuildProbePending || m.NPMCacheProtection != "requires bubblewrap (bwrap)" {
		t.Fatalf("missing package prerequisites: %+v", m)
	}
	machine.Inventory.Sandbox = []string{"bwrap"}
	machine.Inventory.IsolatedEnvironmentBuilds = "ready"
	m = Status(v, nil).Machines[0]
	if m.IsolatedPythonBuilds != "ready" || m.NPMCacheProtection != "ready" {
		t.Fatalf("missing ready capabilities: %+v", m)
	}
	machine.Silent = true
	m = Status(v, nil).Machines[0]
	if m.IsolatedPythonBuilds != "" || m.NPMCacheProtection != "" {
		t.Fatalf("reported stale capabilities: %+v", m)
	}
}

func TestStatusKeepsReportedBinaryAndPendingServiceForSilentWorker(t *testing.T) {
	v := statusFixture()
	v.Machines[1].Version = "v7.0.1"
	v.Machines[1].Inventory.WorkerService = "pending: local unit differs from generated unit"
	for _, m := range Status(v, nil).Machines {
		if m.ID == v.Machines[1].ID {
			if m.State != "silent" || m.Version != v.Machines[1].Version || m.WorkerService != v.Machines[1].Inventory.WorkerService {
				t.Fatalf("lost the last report: %+v", m)
			}
			return
		}
	}
	t.Fatal("silent worker was omitted")
}

func TestWatchAndStatusHonorInventoryLending(t *testing.T) {
	m := watchedMachineView("worker", 4, 4)
	m.Inventory.Personal = true
	m.Lending = false
	v := contract.View{At: t0, Machines: []contract.MachineView{m}}
	f := newFake()
	f.view = v
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	body := serve(h, call{method: "GET", path: "/api/status?sections=machines,work"}).Body
	var status statusDoc
	if err := json.Unmarshal(body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	p := seePicture(t, &Watch{}, contract.Snapshot{Now: t0, Machines: v.Machines}, contract.Plan{}, nil)
	if status.Machines[0].State != "not lending" || status.Rows[0].Lending || status.Counts["available"] != 0 ||
		p.Machines[0].State != "resting" {
		t.Fatalf("inventory-only personal worker: status %+v, Watch %+v", status, p.Machines[0])
	}
}

// statusFixture: m1 runs production on cuda:0 and leaves cuda:1 idle beside
// a ready job after a fresh check-in (a defect); m2 is silent with two
// host-faulted jobs; m3 is off; one job waits on a NAS root; one is paused;
// one names a host without a reason.
func statusFixture() contract.View {
	by := t0.Add(10 * time.Minute)
	cuda := contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}}
	hostFault := &contract.Cause{Operation: "launch", Class: string(contract.OutcomeHostFault)}
	v := contract.View{
		OpenedAt: t0.Add(-time.Hour), At: t0,
		Machines: []contract.MachineView{
			{ID: "m1", Fresh: true, Version: "v7.0.1", Inventory: contract.Inventory{Kind: cuda, Devices: []contract.Device{{ID: "cuda:0"}, {ID: "cuda:1"}}},
				Sample: contract.Sample{At: t0.Add(-time.Second)}, Running: []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "run-prod", Attempt: 1}}}},
			{ID: "m2", Silent: true, Inventory: contract.Inventory{Kind: cuda, Devices: []contract.Device{{ID: "cuda:0", Fault: "xid 79"}}}, Sample: contract.Sample{At: t0.Add(-time.Hour)}},
			{ID: "m3", Off: "disk swap", Fresh: true, Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}}}},
		},
		Jobs: []contract.Job{
			{ID: "run-prod", State: contract.StateRunning, Machine: "m1", AllocatedDevices: []string{"cuda:0"}, StartedAt: at(-2 * time.Hour),
				Spec: contract.Spec{Name: "prod", Project: "a", Class: "production"}},
			{ID: "wait-room", State: contract.StateQueued, Queued: t0.Add(-4 * time.Hour), WaitingSince: t0.Add(-3 * time.Hour),
				VariantAdvice: []string{"1 machine has unused capacity. Add and test an xpu variant."},
				Spec:          contract.Spec{Name: "train", Project: "a", Priority: "experiment"}},
			{ID: "wait-nas", State: contract.StateQueued, WaitingSince: t0.Add(-time.Hour), Spec: contract.Spec{Name: "nas", Project: "b"}},
			{ID: "pinned", State: contract.StateQueued, WaitingSince: t0.Add(-time.Hour),
				Spec: contract.Spec{Name: "pin", Project: "b", Advanced: &contract.Advanced{Pin: &contract.Pin{Host: "m1"}}}},
			{ID: "held", State: contract.StatePaused, Hold: &contract.Hold{Kind: contract.ReasonPaused, Owner: contract.OwnerYou, Reason: "paused: later", Next: "myce resume held"},
				Spec: contract.Spec{Name: "held", Project: "b"}},
			{ID: "old-1", State: contract.StateFailed, Machine: "m2", AllocatedDevices: []string{"cuda:0"}, StartedAt: at(-3 * time.Hour), FinishedAt: at(-150 * time.Minute), ExecutionCause: hostFault,
				Spec: contract.Spec{Name: "old", Project: "a"}},
			{ID: "old-2", State: contract.StateFailed, Machine: "m2", AllocatedDevices: []string{"cuda:0"}, StartedAt: at(-2 * time.Hour), FinishedAt: at(-90 * time.Minute), ExecutionCause: hostFault,
				Spec: contract.Spec{Name: "old", Project: "a"}},
		},
		Plan: contract.Plan{
			At: t0,
			Reasons: map[string]contract.Reason{
				"wait-room": {Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium, Clears: "room frees", By: &by, Machine: "m1"},
				"wait-nas":  {Code: contract.ReasonStorageDown, Owner: contract.OwnerOperator, Clears: "the NAS root answers", Next: "reconnect the NAS"},
				"pinned":    {Code: contract.ReasonMachineOff, Owner: contract.OwnerOperator, Clears: "m1 back on", Next: "myce host on m1"},
			},
			Idle: []contract.IdleSlot{
				{Machine: "m1", Slot: "cuda:1", Job: "wait-room", Code: contract.ReasonWaitingForRoom, Legitimate: false},
				{Machine: "m2", Slot: "cpu", Job: "wait-nas", Code: contract.ReasonStorageDown, Legitimate: true},
				{Machine: "m1", Slot: "cpu", Job: "wait-room", Code: "missing_variant", Opportunity: true},
			},
		},
	}
	for i, j := range v.Jobs {
		if r, ok := v.Plan.Reasons[j.ID]; ok {
			v.Jobs[i].Hold = r.Hold()
		}
	}
	return v
}

func TestJobPriorityVisibleOrder(t *testing.T) {
	v := contract.View{At: t0, Plan: contract.Plan{Ranked: []string{"z", "y", "a"}}}
	for _, id := range []string{"a", "y", "z"} {
		level := "urgent"
		if id == "a" {
			level = "low"
		}
		v.Jobs = append(v.Jobs, contract.Job{ID: id, State: contract.StateQueued, Spec: contract.Spec{Class: "test", JobPriority: level}, Hold: &contract.Hold{Kind: contract.ReasonWaitingForRoom}})
	}
	status, health := Status(v, nil), healthOf(v, "", v.At.Add(-contract.HealthWindow), v.At)
	for i, id := range v.Plan.Ranked {
		if status.Jobs[i].ID != id || health.Waiting[i].ID != id || health.Waiting[i].Priority != status.Jobs[i].Priority {
			t.Fatalf("rank %d: %+v %+v", i, status.Jobs, health.Waiting)
		}
	}
}

func TestStatusCountsUnreasonedSystemTargets(t *testing.T) {
	linux := []contract.ExecutionTarget{{OS: "linux", Arch: "amd64"}, {OS: "linux", Arch: "arm64"}}
	for _, tc := range []struct {
		name string
		spec contract.Spec
		want bool
	}{
		{"one system across two architectures", contract.Spec{Targets: linux}, true},
		{"reasoned gate", contract.Spec{Targets: linux, RequirementReasons: map[string]string{"target": "native coverage"}}, false},
		{"backend only", contract.Spec{Targets: []contract.ExecutionTarget{{Platform: "cpu"}}}, false},
		{"two systems", contract.Spec{Targets: append(slices.Clone(linux), contract.ExecutionTarget{OS: "darwin"})}, false},
		{"native extension", contract.Spec{Targets: linux, Extension: "fixture@1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := unreasonedPin(tc.spec); got != tc.want {
				t.Fatalf("unreasoned pin = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestStatusDocument(t *testing.T) {
	s := Status(statusFixture(), &contract.CompactLocal{Queue: "http://127.0.0.1:7331"})
	if s.Counts["running"] != 1 || s.Counts["waiting"] != 3 || s.Counts["paused"] != 1 || s.Counts["available"] != 1 {
		t.Errorf("counts = %v", s.Counts)
	}
	n := s.Numbers
	// cuda:1 on m1: idle since wait-room began waiting, 3 h ago. m2's cpu slot
	// is legitimate; m2's last job ended before wait-nas began waiting 1 h ago.
	if n.IdleWhileWaitingDefectSlotHours != 3 || n.IdleWhileWaitingLegitimateSlotHours != 1 || n.IdleWhileWaitingOpportunitySlotHours != 3 || n.UnreasonedPins != 1 {
		t.Errorf("numbers = %+v", n)
	}
	if i := slices.IndexFunc(s.Jobs, func(j contract.CompactJob) bool { return j.ID == "wait-room" }); i < 0 || len(s.Jobs[i].VariantAdvice) != 1 {
		t.Errorf("missing wait-room advice in %+v", s.Jobs)
	}
	// 3 devices over 72 h = 216 device-hours; production used 2; others 1.
	if want := 1.0 / 214; math.Abs(n.GPUBusyShare-want) > 1e-9 {
		t.Errorf("gpu busy share %v, want %v", n.GPUBusyShare, want)
	}
	codes := map[string]string{}
	for _, a := range s.Alerts {
		codes[a.Code] = a.Machine
	}
	for code, machine := range map[string]string{"machine_silent": "m2", "device_fault": "m2", "host_faults": "m2", "storage_unavailable": "", "idle_while_waiting": "m1"} {
		if got, ok := codes[code]; !ok || got != machine {
			t.Errorf("alert %s on %q missing: %v", code, machine, s.Alerts)
		}
	}
	if s.Alerts[len(s.Alerts)-1].Code != "idle_while_waiting" {
		t.Errorf("Mycelium's own alert should sort after those needing someone: %v", s.Alerts)
	}
	states, versions := map[string]string{}, map[string]string{}
	for _, m := range s.Machines {
		states[m.ID], versions[m.ID] = m.State, m.Version
	}
	if versions["m1"] != "v7.0.1" { // the deploy receipt reads each machine's release here
		t.Errorf("machine versions = %v", versions)
	}
	if states["m1"] != "busy" || states["m2"] != "silent" || states["m3"] != "off" || s.Hosts["m3"] != "off: disk swap" {
		t.Errorf("machines = %+v hosts = %v", s.Machines, s.Hosts)
	}
	if len(s.Paused) != 1 || s.Paused[0].Reason != "paused: later" || s.Paused[0].Next != "myce resume held" {
		t.Errorf("paused = %+v", s.Paused)
	}
	var room contract.CompactJob
	for _, j := range s.Jobs {
		if j.ID == "wait-room" {
			room = j
		}
	}
	if room.Reason != "waiting_for_room (owner mycelium) on m1: room frees" || room.Since == nil || !room.Since.Equal(t0.Add(-3*time.Hour)) {
		t.Errorf("waiting job = %+v", room)
	}
	if s.Detail != "attention: m2 ended 2 retained jobs with host faults; next: check m2 and the retained job failures with myce status --history" {
		t.Errorf("detail = %q", s.Detail)
	}
	data, _ := json.Marshal(s)
	var menu struct {
		Jobs  []map[string]any `json:"jobs"`
		Local map[string]any   `json:"local"`
	}
	_ = json.Unmarshal(data, &menu)
	if menu.Local["queue"] != "http://127.0.0.1:7331" || menu.Jobs[0]["id"] == nil || menu.Jobs[0]["since"] == nil {
		t.Errorf("menu-bar fields missing: %s", data)
	}
}

func TestStatusDoesNotMarkOrdinaryHoldsOverdue(t *testing.T) {
	v := statusFixture()
	v.At = t0.Add(11 * time.Minute)
	s := Status(v, nil)
	for _, job := range s.Jobs {
		if job.ID == "wait-room" {
			if want := "waiting_for_room (owner mycelium) on m1: room frees"; job.Reason != want {
				t.Fatalf("reason %q, want %q", job.Reason, want)
			}
			return
		}
	}
	t.Fatal("missing waiting job")
}

// A defect idle slot alerts only after it survived a pass that followed the
// machine's fresh check-in.
func TestIdleAlertNeedsFreshCheckin(t *testing.T) {
	v := statusFixture()
	v.Machines[0].Sample.At = t0.Add(-4 * time.Hour) // last report before the spell began
	for _, a := range Alerts(v) {
		if a.Code == "idle_while_waiting" {
			t.Fatalf("alerted before a fresh check-in: %+v", a)
		}
	}
}

func TestQuarantineAlertPointsToDeviceInventory(t *testing.T) {
	v := contract.View{At: t0, Machines: []contract.MachineView{{
		ID: "worker", Fresh: true, Sample: contract.Sample{At: t0},
		Inventory: contract.Inventory{Devices: []contract.Device{{ID: "cuda:0", Fault: "driver_unavailable"}}},
	}}}
	doc := (&server{}).document(v, statusQuery{jobs: "active", sections: []string{"machines"}})
	if !strings.Contains(doc.Detail, "myce status --sections machines") ||
		doc.Rows[0].ID != "worker" || doc.Rows[0].Devices[0].Reason != "driver_unavailable" {
		t.Fatalf("quarantine recovery: %q, machine rows: %+v", doc.Detail, doc.Rows)
	}
}

func TestAPlannerCrashIsTheHeadline(t *testing.T) {
	s := Status(contract.View{At: t0, Plan: contract.Plan{Failed: &contract.PlanFailure{Since: t0, Text: "index out of range"}}}, nil)
	if !strings.Contains(s.Detail, "attention: the planner crashed, so nothing new starts") || !strings.Contains(s.Detail, "index out of range") {
		t.Errorf("detail = %q", s.Detail)
	}
}

func TestOkHeadline(t *testing.T) {
	s := Status(contract.View{At: t0}, nil)
	if s.Detail != "ok 0 running, 0 waiting, 0 paused on 0 available hyphae; next: submit work with myce run" {
		t.Errorf("detail = %q", s.Detail)
	}
}

func TestStatusAfterResumeBeforeReplan(t *testing.T) {
	for _, code := range []string{contract.ReasonPaused, contract.ReasonNeedsYou} {
		v := contract.View{
			Jobs: []contract.Job{{ID: "job", State: contract.StateQueued}},
			Plan: contract.Plan{Reasons: map[string]contract.Reason{
				"job": {Code: code, Owner: contract.OwnerYou, Next: "myce resume job"},
			}},
		}
		s := Status(v, nil)
		if len(s.Jobs) != 1 || s.Jobs[0].Reason != "" || s.Jobs[0].Next != "" || strings.Contains(s.Detail, "myce resume") {
			t.Errorf("status still shows %s after resume: %+v", code, s)
		}
	}
}

func TestCompactWaitAgeIgnoresPriorAttemptTimes(t *testing.T) {
	for _, state := range []contract.JobState{contract.StateQueued, contract.StatePaused} {
		t.Run(string(state), func(t *testing.T) {
			j := contract.Job{ID: "job", State: state, Attempt: 1, Machine: "worker",
				Queued: t0.Add(-time.Hour), AssignedAt: at(-40 * time.Minute),
				StartedAt: at(-30 * time.Minute), WaitingSince: t0.Add(-time.Minute)}
			f := newFake()
			f.jobs[j.ID], f.view.Jobs = j, []contract.Job{j}
			h := Handler(f, fakeBlobs{}, Options{Token: token})
			get := func(path string, dst any) {
				t.Helper()
				body := serve(h, call{method: "GET", path: path}).Body
				if err := json.Unmarshal(body.Bytes(), dst); err != nil {
					t.Fatal(err)
				}
			}
			var detail contract.Job
			var compact contract.CompactStatus
			get("/api/jobs/job", &detail)
			get("/api/status", &compact)
			rows := append(compact.Jobs, compact.Paused...)
			if len(rows) != 1 || detail.StartedAt == nil || !detail.StartedAt.Equal(*j.StartedAt) ||
				rows[0].Since == nil || !rows[0].Since.Equal(detail.WaitingSince) {
				t.Fatalf("compact rows %+v, detailed wait began %s with prior start %v", rows, detail.WaitingSince, detail.StartedAt)
			}
		})
	}
}

func TestCompactStatusCountsPendingReleasesSeparately(t *testing.T) {
	v := statusFixture()
	v.Machines[0].Running = append(v.Machines[0].Running,
		contract.RunningAttempt{Launching: true},
		contract.RunningAttempt{Inactive: true, UnconfirmedCustody: true},
		contract.RunningAttempt{Inactive: true})
	m := Status(v, nil).Machines[0]
	if m.Running != 1 || m.ReleasePending != 2 || m.State != "busy" || !strings.Contains(m.Detail, "pending release (2)") {
		t.Fatalf("compact machine status = %+v", m)
	}
}

func TestStatusQueries(t *testing.T) {
	f := newFake()
	f.view = statusFixture()
	h := Handler(f, fakeBlobs{}, Options{Token: token, Release: "v7.0.0"})
	get := func(q string) map[string]any {
		return decodeBody(t, serve(h, call{method: "GET", path: "/api/status" + q}))
	}

	whole := get("")
	if whole["queue_release"] != "v7.0.0" || whole["hyphas"] == nil || whole["jobs"] == nil || whole["idle"] != nil {
		t.Errorf("default document = %v", whole)
	}
	active := get("?jobs=active&limit=4")
	activePage := active["jobs_page"].(map[string]any)
	if activePage["total"] != float64(5) || activePage["returned"] != float64(4) || active["paused"] != nil {
		t.Fatalf("first active page = %v", active)
	}
	nextActive := activePage["next_before"].(string)
	lastActive := get("?jobs=active&limit=4&before=" + nextActive)
	if paused, ok := lastActive["paused"].([]any); !ok || len(paused) != 1 || paused[0].(map[string]any)["id"] != "held" || lastActive["jobs"] != nil {
		t.Fatalf("last active page = %v", lastActive)
	}
	jobsOnly := get("?sections=jobs")
	if jobsOnly["jobs"] == nil || jobsOnly["hyphas"] != nil || jobsOnly["alert_groups"] != nil || jobsOnly["counts"] != nil {
		t.Errorf("sections=jobs = %v", jobsOnly)
	}
	f.view.Plan.Capacity = []contract.CapacityAction{
		{Machine: "m2", Job: "wait-room", Cause: contract.CapacityVariant, Slots: []string{"cpu"}, Action: "other host"},
		{Machine: "m1", Job: "wait-room", Cause: contract.CapacityVariant, Slots: []string{"cuda:0"}, Action: "other card"},
		{Machine: "m1", Job: "wait-room", Cause: contract.CapacityVariant, Slots: []string{"cpu"}, Action: "Add and test a variant targeting cpu"},
	}
	idle := get("?sections=idle")
	slots := idle["idle"].(map[string]any)["slots"].([]any)
	if len(slots) != 3 || slots[0].(map[string]any)["hours"] != float64(3) || slots[2].(map[string]any)["opportunity"] != true {
		t.Errorf("idle slots = %v", slots)
	}
	room := slots[0].(map[string]any)
	storage := slots[1].(map[string]any)
	variant := slots[2].(map[string]any)
	if room["owner"] != "mycelium" || room["by"] == nil || room["clears"] != "room frees" ||
		storage["owner"] != "operator" || storage["next"] != "reconnect the NAS" ||
		variant["owner"] != "consumer" || variant["next"] != "Add and test a variant targeting cpu" || variant["by"] != nil {
		t.Fatalf("idle actions = %v", slots)
	}
	f.view.Policy.Allow = map[string][]string{"a": {"m2"}}
	restricted := get("?sections=idle")["idle"].(map[string]any)["slots"].([]any)
	if restricted[2].(map[string]any)["next"] != "myce status wait-room" {
		t.Fatalf("suggested a variant after policy excluded the machine: %v", restricted)
	}
	f.view.Policy.Allow = nil
	f.view.Plan.Idle[1].Machine = "m1"
	f.view.Plan.Idle[2].Slot = "cuda:1"
	for i := range f.view.Jobs {
		if f.view.Jobs[i].ID == "wait-nas" {
			f.view.Jobs[i].Hold.Scope = "m2"
		}
	}
	other := get("?sections=idle")["idle"].(map[string]any)["slots"].([]any)
	if other[1].(map[string]any)["next"] != "myce status wait-nas" || other[2].(map[string]any)["next"] != "myce status wait-room" {
		t.Fatalf("borrowed advice from another route: %v", other)
	}
	f.view = statusFixture()
	rows := func(m map[string]any) int {
		a, _ := m["jobs"].([]any)
		b, _ := m["paused"].([]any)
		return len(a) + len(b)
	}
	page1 := get("?jobs=all&limit=2")
	next := page1["jobs_page"].(map[string]any)["next_before"].(string)
	page2 := get("?jobs=all&limit=10&before=" + next)
	last := page2["jobs_page"].(map[string]any)
	if n1, n2 := rows(page1), rows(page2); n1 != 2 || n2 != 5 || last["next_before"] != nil || last["total"] != float64(7) || last["returned"] != float64(5) || last["mode"] != "all" {
		t.Errorf("pages: %d then %d, last page %v", n1, n2, last)
	}
	if b := get("?project=b&jobs=active"); len(b["jobs"].([]any)) != 2 {
		t.Errorf("project filter = %v", b["jobs"])
	}
	full := get("?detail=full")
	if full["plan"] == nil || full["machines"] == nil || full["idle"] == nil || len(full["jobs"].([]any)) != 6 {
		t.Errorf("detail=full = %v", full)
	}

	w := serve(h, call{method: "GET", path: "/api/status", header: map[string]string{"Accept-Encoding": "br, gzip;q=0.8"}})
	if w.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("not gzipped: %v", w.Header())
	}
	z, err := gzip.NewReader(w.Body)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(z)
	if err != nil || !json.Valid(data) {
		t.Errorf("invalid gzip JSON response: %v", err)
	}
}

// sections=machines answers in r6.77's machines shape, which operator gates
// read per host: release, devices, and extension_reports with each
// registered extension's qualification on the host (cpu) and each device.
// A machine never heard from says so instead of a year-1 time.
func TestMachinesSectionKeepsR677Shape(t *testing.T) {
	f := newFake()
	xpu := contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "xpu"}}
	variant := func(p string) contract.ExtensionVariant {
		return contract.ExtensionVariant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: p}}
	}
	f.view = contract.View{At: t0,
		Machines: []contract.MachineView{
			{ID: "gpu-host", Fresh: true, Version: "v7.0.20261208-gabc123", Inventory: contract.Inventory{Kind: xpu, RAMBytes: 64 << 30,
				Devices: []contract.Device{{ID: "xpu:0", Platform: "xpu", MemoryBytes: 24 << 30}, {ID: "xpu:1", Platform: "xpu", MemoryBytes: 24 << 30}}},
				Sample:       contract.Sample{At: t0.Add(-time.Second)},
				BuildCleanup: &contract.BuildCleanupHold{Cause: contract.Cause{Code: contract.CauseBuildCleanup}, Owner: contract.OwnerOperator, Next: "inspect worker logs"},
				Ready:        []string{"qualified:d1/linux/amd64/xpu/1", "qualified:d1/linux/amd64/xpu/1/xpu:1", "qualified:d2/linux/amd64/xpu/1/xpu:0", "check_failed:d2/linux/amd64/xpu/1/xpu:0"}},
			{ID: "phantom", Silent: true, Inventory: contract.Inventory{Kind: contract.MachineKind{Platforms: []string{"cpu"}}}},
		},
		Extensions: []contract.Extension{
			{Name: "asr", Version: "1", Digest: "d1", Variants: []contract.ExtensionVariant{variant("xpu"), variant("cpu")}},
			{Name: "tts", Version: "2", Digest: "d2", Variants: []contract.ExtensionVariant{variant("xpu")}},
		},
	}
	h := Handler(f, fakeBlobs{}, Options{Token: token, Release: "v7.0.0"})
	var doc struct {
		Machines []machineRow `json:"machines"`
	}
	body := serve(h, call{method: "GET", path: "/api/status?sections=machines"}).Body
	if strings.Contains(body.String(), `"session":`) {
		t.Error("status exposed the worker session field")
	}
	if err := json.Unmarshal(body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Machines) != 2 || doc.Machines[0].ID != "gpu-host" {
		t.Fatalf("machines %+v", doc.Machines)
	}
	m := doc.Machines[0]
	if h := m.BuildCleanup; h == nil || h.Cause.Code != contract.CauseBuildCleanup || h.Owner != contract.OwnerOperator || h.Next == "" || doc.Machines[1].BuildCleanup != nil {
		t.Errorf("machine cleanup hold: %+v", h)
	}
	if m.Release == nil || m.Release.Commit != "abc123" || len(m.Devices) != 2 || m.GPU != "xpu" {
		t.Errorf("host row %+v", m)
	}
	got := map[string]string{}
	for _, r := range m.ExtensionReports {
		state := r.Reason
		if r.Qualified {
			state = "qualified"
		} else if r.CheckState == "failed" {
			state = "failed"
		}
		got[r.Device+" "+r.Digest] = state
	}
	want := map[string]string{" d1": reasonUnchecked, "xpu:0 d1": reasonUnchecked, "xpu:1 d1": "qualified", "xpu:0 d2": "failed", "xpu:1 d2": reasonUnchecked}
	if len(got) != len(want) {
		t.Errorf("host extension_reports %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("report %q = %q, want %q", k, got[k], v)
		}
	}
	if d := m.Devices[1]; len(d.ExtensionReports) != 2 || !d.ExtensionReports[0].Qualified || d.ExtensionReports[0].Name != "asr" {
		t.Errorf("device xpu:1 reports %+v", d.ExtensionReports)
	}
	if p := doc.Machines[1]; p.LastSeen != nil || !p.Suspect {
		t.Errorf("phantom row %+v", p)
	}
	if c := compactMachine(f.view, f.view.Machines[1]); c.Detail != "never checked in" {
		t.Errorf("phantom detail %q", c.Detail)
	}
}

func TestIdleSpellsUseLatestFinishOnEachSlot(t *testing.T) {
	v := contract.View{At: t0, Plan: contract.Plan{At: t0}}
	v.Jobs = []contract.Job{
		{ID: "early", Queued: t0.Add(-8 * time.Hour), WaitingSince: t0.Add(-5 * time.Hour)},
		{ID: "late", Queued: t0.Add(-time.Hour)},
		{Machine: "m", AllocatedDevices: []string{"cuda:0", "cuda:1"}, FinishedAt: at(-3 * time.Hour)},
		{Machine: "m", AllocatedDevices: []string{"cuda:1"}, FinishedAt: at(-2 * time.Hour)},
		{Machine: "m", FinishedAt: at(-30 * time.Minute)},
		{Machine: "other", AllocatedDevices: []string{"cuda:0"}, FinishedAt: at(-time.Minute)},
	}
	v.Plan.Idle = []contract.IdleSlot{
		{Machine: "m", Slot: "cuda:0", Job: "late", Legitimate: true},
		{Machine: "m", Slot: "cuda:1", Job: "early", Legitimate: true},
		{Machine: "m", Slot: "cpu", Job: "early", Legitimate: true},
		{Machine: "m", Slot: "cuda:0", Job: "early", Opportunity: true},
		{Machine: "m", Slot: "cuda:0", Job: "missing"},
	}
	spells := idleSpells(v)
	if len(spells) != 3 || spells[0].hours != 3 || !spells[0].defect || !spells[0].opportunity ||
		spells[1].hours != 2 || spells[2].hours != 0.5 {
		t.Fatalf("idle spells = %+v", spells)
	}
}

func TestStatusAndWatchHonorGzipPreference(t *testing.T) {
	watch := &Watch{}
	watch.last.Store(&seen{snap: contract.Snapshot{Now: t0}})
	h := Handler(newFake(), fakeBlobs{}, Options{Token: token, Watch: watch})
	for _, path := range []string{"/api/status", "/api/watch"} {
		for _, tc := range []struct{ header, encoding string }{
			{"br, GZIP;q=0.8", "gzip"},
			{"br, gzip;q=0.000, *;q=1", ""},
			{"x-gzip-example", ""},
		} {
			w := serve(h, call{method: "GET", path: path, header: map[string]string{"Accept-Encoding": tc.header}})
			if got := w.Header().Get("Content-Encoding"); w.Code != http.StatusOK || got != tc.encoding {
				t.Errorf("%s with %q: status %d, encoding %q, want %q", path, tc.header, w.Code, got, tc.encoding)
			}
		}
	}
}

func TestStatusRelativeWindowUsesQueueClock(t *testing.T) {
	f := newFake()
	now := time.Date(2027, time.January, 1, 0, 30, 0, 0, time.UTC)
	cutoff := now.Add(-time.Hour)
	project := contract.Spec{Project: "sample"}
	f.view = contract.View{At: now, Jobs: []contract.Job{
		{ID: "in", Spec: project, State: contract.StateSucceeded, Queued: cutoff},
		{ID: "out", Spec: project, State: contract.StateSucceeded, Queued: cutoff.Add(-time.Nanosecond)},
	}}
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	for _, since := range []string{"1h", cutoff.Format(time.RFC3339Nano)} {
		r := serve(h, call{method: "GET", path: "/api/status?project=sample&jobs=all&since=" + since})
		var doc statusDoc
		if err := json.Unmarshal(r.Body.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
		if r.Code != 200 || doc.JobsPage == nil || doc.JobsPage.Total != 1 || len(doc.Jobs) != 1 || doc.Jobs[0].ID != "in" {
			t.Fatalf("since %s: HTTP %d, %s", since, r.Code, r.Body)
		}
	}
}
