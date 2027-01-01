package env

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	planner "mycelium/v7/pour"
)

func fleet() contract.View {
	cuda := contract.MachineView{ID: "gpu-box", Fresh: true, Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}},
		LogicalCPUs: 32, RAMBytes: 128 << 30, Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}}}
	mac := contract.MachineView{ID: "owner-laptop-7", Fresh: true, Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}},
		LogicalCPUs: 12, RAMBytes: 64 << 30, Devices: []contract.Device{{ID: "metal:0", Platform: "metal", MemoryBytes: 64 << 30, Unified: true}}}}
	return contract.View{At: time.Unix(100, 0), Machines: []contract.MachineView{cuda, mac}}
}

func TestResolveNamesWhyEachMachineCan(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"spec": contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}, MinDeviceMemoryGB: 32}}})
	out, err := Resolve(t.Context(), body, fleet())
	if err != nil {
		t.Fatal(err)
	}
	r := out.(ResolveReport)
	if len(r.Resolved) != 1 || !strings.HasPrefix(r.Resolved[0], "owner-laptop-7 darwin/arm64/metal") || r.Hold != nil {
		t.Fatalf("resolved %v", r.Resolved)
	}
	for _, target := range r.Targets {
		if target.Machine == "gpu-box" && (target.Eligible || !strings.Contains(target.Reason, "device memory")) {
			t.Fatalf("gpu-box: %+v", target)
		}
	}
	// Raw specs, including those sent by an older client, must not qualify
	// a CPU because the requested card is too small.
	needs := contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu", "cuda", "metal"}}, MinDeviceMemoryGB: 32}
	body, _ = json.Marshal(map[string]any{"spec": contract.Spec{Needs: needs}})
	out, err = Resolve(t.Context(), body, fleet())
	if err != nil || len(out.(ResolveReport).Resolved) != 1 || out.(ResolveReport).Resolved[0] != r.Resolved[0] {
		t.Fatalf("device minimum bypassed: %+v, %v", out, err)
	}
	needs.Platform.Required = []string{"cpu", "cuda"}
	body, _ = json.Marshal(map[string]any{"spec": contract.Spec{Needs: needs}})
	out, err = Resolve(t.Context(), body, fleet())
	if err != nil {
		t.Fatal(err)
	}
	if mac := out.(ResolveReport).Targets[1]; mac.Target.Platform != "cuda" || mac.Eligible || !strings.Contains(mac.Reason, "darwin/arm64 (cpu, metal)") || !strings.Contains(mac.Reason, "native build") {
		t.Fatalf("missing implementation: %+v", mac)
	}
	// An incompatible machine needs a build for its own system, not the
	// first architecture in a universal binary.
	body, _ = json.Marshal(map[string]any{"spec": contract.Spec{Targets: []contract.ExecutionTarget{
		{OS: "darwin", Arch: "amd64"}, {OS: "darwin", Arch: "arm64"},
	}}})
	out, err = Resolve(t.Context(), body, fleet())
	if err != nil {
		t.Fatal(err)
	}
	targets := out.(ResolveReport).Targets
	if len(targets) != 2 || targets[0].Eligible || targets[0].Target != (contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}) ||
		!strings.Contains(targets[0].Reason, "linux/amd64") || !targets[1].Eligible {
		t.Fatalf("missing Linux build: %+v", targets)
	}
	// A pin folds as at submission; nothing fits a missing host.
	body, _ = json.Marshal(map[string]any{"spec": map[string]any{"needs": map[string]any{"platform": map[string]any{"required": []string{"cpu"}}},
		"advanced": map[string]any{"pin": map[string]any{"host": "elsewhere", "reason": "data_residency: stays"}}}})
	out, err = Resolve(t.Context(), body, fleet())
	if r := out.(ResolveReport); err != nil || len(r.Resolved) != 0 || r.Hold == nil || r.Hold.Kind != contract.ReasonCantRunAnywhere {
		t.Fatalf("pinned: %+v %v", r, err)
	}
	b, _ := json.Marshal(out)
	for _, field := range []string{`"observed_at"`, `"resolved"`, `"targets"`, `"findings"`, `"notes"`, `"hold"`} {
		if !strings.Contains(string(b), field) {
			t.Errorf("resolve reply lacks %s", field)
		}
	}
}

func TestResolveChecksSchedulingBeforeOfferingTargets(t *testing.T) {
	ref := `"reference":{"answer":{"sha256":"` + strings.Repeat("a", 64) + `"}}`
	for _, tc := range []struct {
		spec  string
		field string
	}{
		{`"class":"unknown"`, "class"},
		{`"class":"batch","priority":"production"`, "class"},
		{`"priority":"unknown"`, "priority"},
		{`"job_priority":"unknown"`, "job_priority"},
		{`"job_priority":"low"`, "job_priority"},
		{`"priority":"low"`, "job_priority"},
		{`"job_priority":"low","advanced":{"preemptible":true}`, ""},
		{`"run":{"command":["work"]},"wall_time":"0s"`, "wall_time"},
		{`"run":{"command":["work"]},"submission_key":"bad/key"`, "submission_key"},
		{`"job_priority":"low","advanced":{"resumable":true}`, "checkpoint"},
		{`"job_priority":"low","advanced":{"resumable":true,"checkpoint":"local_files"}`, ""},
		{`"advanced":{"resumable":true,"checkpoint":"local_files","resume_compatibility":{"checkpoint_format":"json","result_contract":"orders","targets":[{"target":{"os":"linux","arch":"arm64","platform":"cpu"},"environment":"stale","result_check":"restore"}]}}`, "resume_compatibility"},
		{`"advanced":{"resumable":true,"worker_data":"ephemeral"}`, "worker_data"},
		{`"class":"production","outputs":{"answer":"results"},` + ref, "reference"},
		{ref, "reference"},
		{`"outputs":{"answer":"results"},"reference":{"answer":{}}`, "reference"},
		{`"verified_only":true`, "verified_only"},
	} {
		body := []byte(`{"spec":{"needs":{"platform":{"required":["cpu"]}},` + tc.spec + `}}`)
		out, err := Resolve(t.Context(), body, fleet())
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if tc.field == "" {
			if len(r.Resolved) == 0 || len(r.Findings) != 0 {
				t.Errorf("%s refused: %+v", tc.spec, r)
			}
		} else if len(r.Targets) != 0 || len(r.Findings) != 1 || r.Findings[0].Field != tc.field {
			t.Errorf("%s: got %d targets and %+v", tc.spec, len(r.Targets), r.Findings)
		}
	}
}

func TestResolveRejectsInvalidPipelineBeforePlacement(t *testing.T) {
	const valid = `{"spec":{"project":"p","submission_key":"key","job_priority":"low","pipeline":{
		"stages":[{"name":"infer","job":{"run":{"command":["work"]}},
			"batch":{"protocol":1,"max_items":1}}],
		"tasks":[{"key":"one"}]}}}`
	for _, tc := range []struct{ old, replacement, field string }{
		{`"submission_key":"key",`, "", "submission_key"},
		{`"project":"p"`, `"project":"p","allowed_machines":["w"]`, "allowed_machines"},
		{`"run":`, `"pipeline":{},"run":`, "pipeline.stages[0].job"},
		{`"run":`, `"isolation":"ci","run":`, "pipeline.stages[0].job.isolation"},
		{`"protocol":1`, `"protocol":0`, "pipeline.stages[0].batch"},
		{`"name":"infer"`, `"name":"infer","from":{"x":"out"}`, "pipeline.stages[0].from"},
		{`["work"]`, `[]`, "pipeline.stages[0].job.run"},
		{`{"key":"one"}`, `{"key":"one"},{"key":"one"}`, "pipeline.tasks.key"},
		{`"key":"one"`, `"key":"one","units":{"missing":1}`, "pipeline.tasks.units"},
		{`"key":"one"`, `"key":"one","inputs":[{"stage":"infer","name":"dir"},{"stage":"infer","name":"dir/item"}]`, "pipeline.tasks.inputs"},
	} {
		body := strings.Replace(valid, tc.old, tc.replacement, 1)
		out, err := Resolve(t.Context(), []byte(body), fleet())
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if len(r.Resolved) != 0 || len(r.Targets) != 0 || len(r.Findings) != 1 || r.Findings[0].Field != tc.field {
			t.Errorf("invalid %s: got %d targets and %+v", tc.field, len(r.Targets), r.Findings)
		}
	}
}

func TestResolveIncludesFrozenInputsAndScratch(t *testing.T) {
	v := fleet()
	v.Machines = v.Machines[:1]
	volume := contract.DiskVolume{ID: "root", StateRoot: true, CacheRoot: true, LentBytes: 30 << 30, RoomBytes: 29 << 30}
	v.Machines[0].Sample = contract.Sample{Disk: []contract.DiskVolume{volume}, FreeCPUs: 8,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: 32 << 30}}}
	spec := contract.Spec{
		Files: contract.FileManifest{"input": {SizeBytes: 10 << 30, SHA256: strings.Repeat("b", 64)}},
		Disk:  &contract.DiskNeeds{ScratchBytes: 10 << 30},
	}
	// One cached download, one working copy, plus scratch.
	for _, fits := range []bool{true, false} {
		body, err := json.Marshal(resolveRequest{Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		out, err := Resolve(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		report := out.(ResolveReport)
		if len(report.Targets) != 1 || report.Targets[0].Eligible != fits {
			t.Fatalf("scratch %d: %+v", spec.Disk.ScratchBytes, report)
		}
		if strings.Contains(report.Targets[0].ResourceWait, "storage") != fits {
			t.Fatalf("temporary disk pressure confused with impossible loan: %+v", report)
		}
		spec.Disk.ScratchBytes++
	}
}

func TestResolveUsesTheSubmittedPriorityForCPUWaits(t *testing.T) {
	view := fleet()
	view.Machines = view.Machines[:1]
	m := &view.Machines[0]
	m.Inventory.LogicalCPUs = 8
	m.Sample.At = view.At
	m.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: m.Inventory.RAMBytes, FreeBytes: 64 << 30}}
	m.SetupPermits = 1
	ref := contract.AttemptRef{Job: "working", Attempt: 1}
	m.Running = []contract.RunningAttempt{{Ref: ref, Machine: m.ID, Class: "experiment", StartedAt: view.At.Add(-time.Minute)}}
	m.Sample.Attempts = []contract.AttemptReading{{Ref: ref, Clean: true}}

	for _, tc := range []struct {
		name, class, priority string
		free                  float64
		wait, alias           bool
	}{
		{name: "omitted", free: 2},
		{name: "normal", priority: "normal", free: 2},
		{name: "low", priority: "low", free: 2, wait: true},
		{name: "low alias", priority: "low", free: 2, wait: true, alias: true},
		{name: "ordinary with no free cores", wait: true},
		{name: "urgent with no free cores", priority: "urgent"},
		{name: "urgent alias with no free cores", priority: "urgent", alias: true},
		{name: "production with no free cores", class: "production"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m.Sample.FreeCPUs = tc.free
			m.Running[0].Cores = 8 - tc.free
			m.Sample.Attempts[0].Cores = m.Running[0].Cores
			spec := contract.Spec{Class: tc.class, JobPriority: tc.priority, Preemptible: tc.priority == "low",
				Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, CPUCores: 4, HostMemoryGB: 1}}
			if tc.alias {
				spec.Priority, spec.JobPriority = spec.JobPriority, ""
			}
			body, err := json.Marshal(resolveRequest{Spec: spec})
			if err != nil {
				t.Fatal(err)
			}
			out, err := Resolve(t.Context(), body, view)
			if err != nil {
				t.Fatal(err)
			}
			report := out.(ResolveReport)
			if len(report.Targets) != 1 || !report.Targets[0].Eligible {
				t.Fatalf("expected one eligible target: %+v", report)
			}
			got := report.Targets[0].ResourceWait
			if tc.wait && !strings.Contains(got, "processors are busy") || !tc.wait && got != "" {
				t.Fatalf("resource wait = %q, want CPU wait = %t", got, tc.wait)
			}
		})
	}
}

func TestResolveDistinguishesEligibilityFromCurrentRoom(t *testing.T) {
	v := fleet()
	m := v.Machines[1]
	m.Inventory.Kind.MemoryLayout = "unified"
	m.Inventory.RAMBytes = 24 << 30
	m.Inventory.Devices[0].MemoryBytes = 24 << 30
	v.Machines = nil
	for i, name := range []string{"full", "near", "fits"} {
		m.ID = name
		m.Sample.FreeCPUs = 6
		m.Sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 24 << 30, ReserveBytes: 3 << 30,
			FreeBytes: []uint64{3<<30 + 1, 10<<30 + 512<<20, 11 << 30}[i]}}
		v.Machines = append(v.Machines, m)
	}
	spec := contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"metal"}},
		MemoryGB: 6, HostMemoryGB: 2, CPUCores: 3}}
	check := func(want ...string) {
		t.Helper()
		body, err := json.Marshal(resolveRequest{Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		out, err := Resolve(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		report := out.(ResolveReport)
		if report.Hold != nil || len(report.Resolved) != len(want) || len(report.Targets) != len(want) {
			t.Fatalf("temporary contention changed eligibility: %+v", report)
		}
		for i, r := range report.Targets {
			if !r.Eligible || (r.ResourceWait == "") != (want[i] == "") || !strings.Contains(r.ResourceWait, want[i]) {
				t.Fatalf("%s: want wait containing %q, got %+v", r.Machine, want[i], r)
			}
		}
	}
	// On an otherwise empty machine pour caps the cold estimate at available RAM.
	check("", "", "")
	// A new project often needs its first PATH check. Report it separately
	// so it cannot hide a shortage or imply a wait for otherwise free RAM.
	spec.Needs.Tools = []string{"python3"}
	check("", "", "")
	spec.Needs.MemoryGB = 5
	v.Machines[2].Sample.MemoryStale = true
	check("", "", "no current RAM reading")
	v.Machines[0].Sample.Pools[0].FreeBytes = 12 << 30
	v.Machines[0].Sample.FreeCPUs = 2
	v.Machines[1].Running = []contract.RunningAttempt{{Expected: map[string]uint64{"ram": 1 << 30}}}
	check("", "needs 7.0 GiB", "no current RAM reading")
	v.Machines = v.Machines[1:2]
	v.Machines[0].Running = nil
	spec.Run.Command = []string{"measure"}
	variants, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Even a fresh request with lower hints keeps the measured peak.
	m = v.Machines[0]
	v.Estimator = learn.Build(nil, []contract.Observation{{
		At: v.At, Machine: m.ID, Platform: m.Inventory.Kind, Work: spec.SiblingRecipe(), MemoryWork: spec.MemoryRecipe(),
		Variant: contract.VariantKeyOn(variants[0], m.Inventory.Kind), Outcome: contract.OutcomeAccepted,
		Peaks: map[string]contract.PoolPeak{"ram": {Clean: true, Bytes: 9 << 30}},
	}}, v.At)
	check("needs 9.0 GiB")
}

func TestResolveRequiresRequestedVariantCores(t *testing.T) {
	v := fleet()
	v.Machines = v.Machines[:1]
	m := &v.Machines[0]
	m.Inventory.Sandbox = []string{"bwrap"}
	x := contract.Extension{Name: "demo", Version: "1", Variants: []contract.ExtensionVariant{{
		Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"},
		Needs:  contract.ResourceNeeds{CPUCores: 8},
	}}}
	body, err := json.Marshal(resolveRequest{Spec: contract.Spec{Project: "p", Extension: "demo@1"}, Recipe: &x})
	if err != nil {
		t.Fatal(err)
	}
	check := func(cores int, eligible bool, reason string) {
		t.Helper()
		m.Inventory.LogicalCPUs = cores
		out, err := Resolve(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if len(r.Targets) != 1 || r.Targets[0].Eligible != eligible || (r.Hold == nil) != eligible ||
			(len(r.Resolved) == 1) != eligible || !strings.Contains(r.Targets[0].Reason, reason) {
			t.Fatalf("resolve on %d cores: %+v", cores, r)
		}
	}
	check(4, false, "too few cores")
	check(8, true, "eligible")
	v.Policy.Allow = map[string][]string{"p": {"elsewhere"}}
	check(8, false, "allow-list")
}

func TestExtensionKeepsJobMinimums(t *testing.T) {
	v := fleet()
	v.Machines = v.Machines[:1]
	v.Machines[0].Inventory.Sandbox = []string{"bwrap"}
	x := contract.Extension{Name: "demo", Version: "1", Variants: []contract.ExtensionVariant{
		{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}},
		{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Needs: contract.ResourceNeeds{MinDeviceMemoryGB: 8}},
	}}
	for _, c := range []struct {
		needs contract.ResourceNeeds
		want  int
	}{
		{contract.ResourceNeeds{MinDeviceMemoryGB: 64}, 0},
		{contract.ResourceNeeds{MinDeviceMemoryGB: 16}, 1},
		{contract.ResourceNeeds{MinCPUCores: 33}, 0},
		{contract.ResourceNeeds{MinHostMemoryGB: 129}, 0},
		{contract.ResourceNeeds{GPU: &contract.GPUSelection{Shardable: true}}, 1},
		{contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu"}}}, 0},
		{contract.ResourceNeeds{Platform: contract.Platform{Any: true}}, 1},
		{contract.ResourceNeeds{Platform: contract.Platform{Preferred: []string{"cpu"}}}, 2},
		{contract.ResourceNeeds{}, 2},
	} {
		s := contract.Spec{Project: "p", Extension: "demo@1", Needs: c.needs}
		body, _ := json.Marshal(resolveRequest{Spec: s, Recipe: &x})
		out, err := Resolve(t.Context(), body, v)
		if err != nil || len(out.(ResolveReport).Resolved) != c.want {
			t.Errorf("job needs %+v got %+v, %v", c.needs, out, err)
		}
	}
	for _, id := range []string{"cuda:0", "cuda:1"} {
		s := contract.Spec{Project: "p", Extension: "demo@1", Needs: contract.ResourceNeeds{GPU: &contract.GPUSelection{Devices: []string{id}}},
			RequirementReasons: map[string]string{"device": "architecture: tested card"}}
		body, _ := json.Marshal(resolveRequest{Spec: s, Recipe: &x})
		out, err := Resolve(t.Context(), body, v)
		if err != nil || (len(out.(ResolveReport).Resolved) == 1) != (id == "cuda:0") {
			t.Fatalf("device %s: %+v, %v", id, out, err)
		}
	}
}

func TestResolveDistinguishesUncheckedToolsFromMissingTools(t *testing.T) {
	v := fleet()
	v.Machines = v.Machines[1:]
	inv := &v.Machines[0].Inventory
	body, err := json.Marshal(resolveRequest{Spec: contract.Spec{Needs: contract.ResourceNeeds{Tools: []string{"tar", "zip"}}}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(eligible bool, reason string, notes ...string) {
		t.Helper()
		out, err := Resolve(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if len(r.Targets) != 1 || r.Targets[0].Eligible != eligible || !strings.Contains(r.Targets[0].Reason, reason) ||
			(r.Hold == nil) != eligible || (len(r.Resolved) == 1) != eligible {
			t.Fatalf("want eligible=%v and reason containing %q, got %+v", eligible, reason, r)
		}
		if !slices.Equal(r.Notes, notes) {
			t.Fatalf("got notes %v, want %v", r.Notes, notes)
		}
	}
	check(true, "tools verified after submission: tar, zip")
	inv.ToolsAsked = []string{"zip"}
	check(false, "zip missing from", "No available worker has zip.")
	inv.Tools = []string{"zip"}
	check(true, "tools verified after submission: tar")
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, ToolsAsked: []string{"tar"}, Tools: []string{"zip"}}}
	check(false, "tar missing from", "No available worker has tar.")
	inv.Lanes[0].Tools = []string{"tar", "zip"}
	check(true, "eligible")
}

func TestJobPortabilityReportsConfirmedMissingTools(t *testing.T) {
	v := fleet()
	s := contract.Spec{Run: contract.RunSpec{Command: []string{"sh", "-c", "true"}},
		Needs: contract.ResourceNeeds{Tools: []string{"zip"}}}
	v.Machines[0].Inventory.ToolsAsked = []string{"zip"}
	missing := func() []string {
		r := JobPortability(contract.Job{Spec: s}, nil, nil, v)
		if r != nil {
			return r.MissingTools
		}
		return nil
	}
	if got := missing(); len(got) != 0 {
		t.Fatalf("an unchecked worker may have zip: %v", got)
	}
	v.Machines[1].Inventory.ToolsAsked = []string{"zip"}
	if got := missing(); !slices.Equal(got, []string{"zip"}) {
		t.Fatalf("both workers confirmed the tool is missing: %v", got)
	}
	inv := &v.Machines[0].Inventory
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, ToolsAsked: []string{"zip"}, ToolProbeFailed: true}}
	if got := missing(); len(got) != 0 {
		t.Fatalf("a failed recheck is not a confirmed miss: %v", got)
	}
	inv.Lanes = nil
	s.Needs.Tools = append(s.Needs.Tools, "uv")
	inv.ToolsAsked = []string{"zip", "uv"}
	if got := missing(); !slices.Equal(got, []string{"uv", "zip"}) {
		t.Fatalf("report all confirmed missing tools, including on the same worker: %v", got)
	}
	s.Class = "production"
	if got := missing(); len(got) != 0 {
		t.Fatalf("production submission changed: %v", got)
	}
}

func TestResolveToolHintsStayEligible(t *testing.T) {
	view := fleet()
	view.ToolChecks = map[string][]string{}
	tool := "project-tool"
	spec := contract.Spec{ToolHints: []string{tool}}
	resolve := func() ResolveReport {
		t.Helper()
		body, err := json.Marshal(resolveRequest{Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		out, err := Resolve(t.Context(), body, view)
		if err != nil {
			t.Fatal(err)
		}
		return out.(ResolveReport)
	}
	if got := resolve(); !got.ToolHintsPending || len(got.Resolved) != 2 || len(view.ToolChecks) != 2 {
		t.Fatalf("unchecked hints should only ask for probes: %+v", got)
	}
	clear(view.ToolChecks)
	for i := range view.Machines {
		view.Machines[i].Inventory.ToolsAsked = []string{tool}
	}
	if got := resolve(); got.ToolHintsPending || len(got.Resolved) != 2 || got.Hold != nil || len(got.Notes) != 1 || !strings.Contains(got.Notes[0], tool) {
		t.Fatalf("confirmed missing hints should keep both routes: %+v", got)
	}
	view.Machines[1].Inventory.Tools = []string{tool}
	if got := resolve(); len(got.Resolved) != 2 || got.Targets[1].ToolPreference != "matched" || len(got.Notes) != 0 {
		t.Fatalf("matched hints should show a preference: %+v", got)
	}
	view.Machines[1].Inventory.Tools = nil
	spec.Needs.Tools = []string{tool}
	if got := resolve(); len(got.Resolved) != 0 || got.Hold == nil {
		t.Fatalf("a declared tool should remain strict: %+v", got)
	}
	spec = contract.Spec{ToolHints: []string{"xcodebuild"}}
	xcode := &view.Machines[1].Inventory
	xcode.Kind.OS = "darwin"
	xcode.Tools = []string{"xcodebuild"}
	if got := resolve(); len(got.Resolved) != 1 || got.Targets[0].Eligible || got.Targets[1].ToolPreference != "required" {
		t.Fatalf("verified Mac tool should restrict placement: %+v", got)
	}
}

func TestResolveBindsComparisonToSelectedTools(t *testing.T) {
	view := fleet()
	view.Machines = view.Machines[:1]
	m := &view.Machines[0]
	m.Inventory.Fingerprint = "hardware"
	m.Inventory.Lanes = []contract.ExecutionLane{
		{Kind: m.Inventory.Kind},
		{Kind: contract.MachineKind{OS: "windows", Arch: "amd64", Platforms: []string{"cpu"}}, ToolVersions: map[string]string{"cc": "other-os"}},
	}
	lane := &m.Inventory.Lanes[0]
	spec := contract.Spec{
		Needs:     contract.ResourceNeeds{Tools: []string{"cc"}},
		Outputs:   map[string]string{"answer": "results"},
		Reference: contract.FileManifest{"answer": {SHA256: strings.Repeat("a", 64)}},
	}
	resolve := func() ResolveTarget {
		t.Helper()
		body, err := json.Marshal(resolveRequest{Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		out, err := Resolve(t.Context(), body, view)
		if err != nil {
			t.Fatal(err)
		}
		return out.(ResolveReport).Targets[0]
	}
	if pending := resolve(); !pending.Eligible || pending.Revision != "" {
		t.Fatalf("preview must show the route without a trial key before the tool probe: %+v", pending)
	}
	view.ToolChecks = map[string][]string{}
	if got := resolve(); got.Eligible || !strings.Contains(got.Reason, "cc") || strings.Join(view.ToolChecks[m.ID], ",") != "cc" {
		t.Fatalf("trial could be pinned before the compiler check: %+v, %v", got, view.ToolChecks)
	}
	clear(view.ToolChecks)
	lane.ToolsAsked = []string{"cc"}
	if got := resolve(); got.Eligible || !strings.Contains(got.Reason, "cc missing") || len(view.ToolChecks) != 0 {
		t.Fatalf("known missing tool should exclude only its route: %+v, %v", got, view.ToolChecks)
	}
	lane.Tools = []string{"cc"}
	if got := resolve(); got.Eligible || !strings.Contains(got.Reason, "identify") {
		t.Fatalf("presence alone qualified the compiler: %+v", got)
	}
	lane.ToolVersions = map[string]string{"cc": "a"}
	first := resolve()
	if got := resolve(); !got.Eligible || got.Revision != first.Revision || !contract.ValidSHA(got.Revision) {
		t.Fatalf("a repeated PATH answer would duplicate the first trial: %+v, %+v", first, got)
	}
	// A command exit leaves no output comparison. Repairing its compiler
	// must still produce a new trial, even when the worker is unchanged.
	lane.ToolVersions["cc"] = "repaired"
	if got := resolve(); !got.Eligible || got.Revision == first.Revision {
		t.Fatalf("a replacement would adopt the failed first trial: %+v", got)
	}
	// Neither attempt produced an output. Keep retrying each failed job
	// by its own key, until a different implementation has actually run.
	variants, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	v := variants[0]
	var failed learn.State
	// B was submitted while A was running. Committing A first must
	// not change which job a retry of B adopts.
	lane.ToolVersions["cc"] = "b"
	second := resolve()
	for _, trial := range []struct {
		version string
		target  ResolveTarget
	}{{"a", first}, {"b", second}} {
		lane.ToolVersions["cc"] = trial.version
		id := "private-" + trial.version
		failed.Fold([]contract.Observation{{
			Job: id, Work: spec.ComparisonWork(), Machine: m.ID, Platform: lane.Kind,
			Variant: contract.VariantKeyOn(v, lane.Kind), Outcome: contract.OutcomeJobFault,
			Comparison: contract.Comparison{Failed: &contract.FailedTrial{Fingerprint: m.Inventory.ComparisonFingerprint(v), Revision: trial.target.Revision, Job: id}},
		}}, nil)
		view.Estimator = learn.Build(&failed, nil, time.Now().AddDate(100, 0, 0))
		if after := resolve(); after.Revision != trial.target.Revision || after.Comparison != "unverified" || !after.Eligible {
			t.Fatalf("unchanged failure not recovered: %+v -> %+v", trial.target, after)
		}
		if trial.version == "a" {
			// A retry can also arrive before B completes.
			lane.ToolVersions["cc"] = "b"
			pending := spec
			pending.Trial = &contract.TrialIdentity{Scope: second.Scope, Revision: second.Revision}
			view.Jobs = []contract.Job{{Spec: pending, State: contract.StateRunning}}
			if got := resolve(); got.Revision != second.Revision {
				t.Fatalf("duplicate while B is running: %+v -> %+v", second, got)
			}
			spec.SubmissionKey = "other"
			if got := resolve(); got.Scope == second.Scope || got.Revision == second.Revision {
				t.Fatal("another invocation adopted B")
			}
			spec.SubmissionKey = ""
			lane.ToolVersions["cc"] = "c"
			if got := resolve(); got.Revision == second.Revision {
				t.Fatal("adopted an unrelated active trial")
			}
			view.Jobs = nil
		}
	}
	lane.ToolVersions["cc"] = "a"
	if got := resolve(); got.Revision == first.Revision || strings.Contains(got.Revision, "private-") || got.Comparison != "unverified" {
		t.Fatalf("rollback adopted the original failed trial: %+v", got)
	}
	record := func(job string, devices ...string) {
		t.Helper()
		variants, err := Variants(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		v := variants[0]
		view.Estimator = learn.Build(nil, []contract.Observation{{
			Job: job, Work: spec.ComparisonWork(), Machine: m.ID, Platform: lane.Kind,
			Variant: contract.VariantKeyOn(v, lane.Kind), Outcome: contract.OutcomeAccepted,
			Comparison: contract.Comparison{Matched: true, Devices: devices, Fingerprint: m.Inventory.ComparisonFingerprint(v)},
		}}, time.Now().AddDate(100, 0, 0))
	}
	record("private-first")
	lane.ToolVersions["nvcc"] = "unrelated"
	m.Inventory.Lanes[1].ToolVersions["cc"] = "other-os-changed"
	spec.VerifiedOnly = true
	if got := resolve(); !got.Eligible || got.Comparison != "matched" {
		t.Fatalf("unrelated executable erased a match: %+v", got)
	}
	lane.ToolVersions["cc"] = "b"
	changed := resolve()
	if changed.Eligible || changed.Comparison != "unverified" || changed.Revision == first.Revision || strings.Contains(changed.Revision, "private-first") {
		t.Fatalf("replacement inherited the old trial: %+v", changed)
	}
	lane.ToolVersions["cc"] = "c"
	if got := resolve(); got.Revision == changed.Revision {
		t.Fatalf("two replacements after one pass shared a failed trial: %+v", got)
	}
	record("private-second")
	lane.ToolVersions["cc"] = "a"
	if got := resolve(); got.Eligible || got.Revision == changed.Revision || got.Revision == first.Revision {
		t.Fatalf("rollback would adopt an obsolete trial: %+v", got)
	}
	spec.VerifiedOnly = false
	spec.Needs.Platform.Required = []string{"cuda"}
	spec.Needs.GPU = &contract.GPUSelection{Shardable: true}
	spec.Needs.MemoryGB = 40
	m.Inventory.Devices = append(m.Inventory.Devices, contract.Device{ID: "cuda:1", Platform: "cuda", MemoryBytes: 24 << 30})
	view.Estimator = nil
	initialPair := resolve()
	record("pair", "cuda:0", "cuda:1")
	if got := resolve(); got.Comparison != "matched" || len(got.Devices) != 2 {
		t.Fatalf("expected a matching pair: %+v", got)
	}
	lane.ToolVersions["cc"] = "replacement"
	if got := resolve(); !got.Eligible || got.Comparison != "unverified" || len(got.Devices) != 0 || got.Revision == initialPair.Revision {
		t.Fatalf("a new shard trial would adopt the original job: %+v", got)
	}
}

func TestVerifiedCardCosts(t *testing.T) {
	t.Run("different cards", func(t *testing.T) { verifiedCardCosts(t, false) })
	t.Run("same model with sharing", func(t *testing.T) { verifiedCardCosts(t, true) })
}

func TestPrivateEnvironmentSetup(t *testing.T) {
	view := fleet()
	view.Machines = view.Machines[:1]
	m := &view.Machines[0]
	m.Inventory.Fingerprint = "worker"
	s := contract.Spec{Project: "p", WorkerData: contract.WorkerDataEphemeral,
		Environment: contract.Environment{LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("--extra-index-url https://packages.example.org/simple\nidna==3.10\n")}},
		Outputs:   map[string]string{"result": "results"},
		Reference: contract.FileManifest{"result": {SHA256: strings.Repeat("d", 64)}}}
	variants, err := Variants(s, nil)
	if err != nil || len(variants) != 1 {
		t.Fatalf("variants: %v %v", variants, err)
	}
	v := variants[0]
	m.Ready = []string{v.Environment.Key} // a retained job built the same lock
	view.Estimator = learn.Build(nil, []contract.Observation{{
		At: view.At, Work: s.ComparisonWork(), Machine: m.ID, Platform: m.Inventory.Kind,
		Variant: contract.VariantKeyOn(v, m.Inventory.Kind), Outcome: contract.OutcomeAccepted,
		Fingerprint: m.Inventory.Fingerprint, Run: 3 * time.Second, Setup: 820 * time.Second,
		Comparison: contract.Comparison{Matched: true, Fingerprint: m.Inventory.ComparisonFingerprint(v)},
	}}, view.At)
	body, _ := json.Marshal(resolveRequest{Spec: s})
	raw, err := Resolve(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	report := raw.(ResolveReport)
	r := report.Targets[0]
	if !r.Eligible || r.ReadyCost == nil {
		t.Errorf("missing measured private route: %+v", r)
	} else if *r.ReadyCost != 823 {
		t.Errorf("private install plus run cost %gs, want 823s", *r.ReadyCost)
	}
	if len(report.Notes) != 1 || !strings.Contains(report.Notes[0], "SHA-256") || strings.Contains(report.Notes[0], "packages.example.org") {
		t.Errorf("want a private, actionable setup note, got %q", report.Notes)
	}
	raw, err = Portability(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	h := raw.(PortabilityReport).Targets[0].Hosts[0]
	if h.Prepared != "prepares each attempt" || h.Builds[v.Environment.Key] != "attempt" {
		t.Errorf("unexpected cache credit: %+v", h)
	}
	// An exact default-registry pin can still acquire verified wheels
	// after grant. Never recommend changing a usable lock.
	s.Environment.Files["requirements.txt"] = []byte("idna==3.10\n")
	body, _ = json.Marshal(resolveRequest{Spec: s})
	if raw, err = Resolve(t.Context(), body, view); err != nil || len(raw.(ResolveReport).Notes) != 0 {
		t.Errorf("unexpected reuse warning: %v %v", raw, err)
	}
}

func TestVerifiedSetupCost(t *testing.T) {
	view := fleet()
	view.Machines = view.Machines[:1]
	m := &view.Machines[0]
	m.Inventory.Fingerprint, m.Inventory.IsolatedEnvironmentBuilds = "worker", "ready"
	m.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, LentBytes: 128 << 30}}
	source := contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 400 << 20}
	data := contract.FileRef{SHA256: strings.Repeat("b", 64), SizeBytes: 200 << 20}
	m.Cached = []string{contract.FileKey(source)}
	for _, private := range []bool{false, true} {
		s := contract.Spec{Project: "p", Class: "experiment", VerifiedOnly: true,
			Environment: contract.Environment{LockFile: "requirements.txt", Python: "3.12",
				Files: map[string][]byte{"requirements.txt": []byte("idna==3.10 --hash=sha256:" + strings.Repeat("c", 64))}},
			Files:     contract.FileManifest{".myce-source.tar": source, "data": data, "copy": data},
			Outputs:   map[string]string{"result": "results"},
			Reference: contract.FileManifest{"result": {SHA256: strings.Repeat("d", 64)}}}
		if private {
			s.WorkerData = contract.WorkerDataEphemeral
		}
		variants, err := Variants(s, nil)
		if err != nil || len(variants) != 1 || variants[0].Environment.ImageKey == "" {
			t.Fatalf("expected one isolated image: %v %v", variants, err)
		}
		v := variants[0]
		m.Ready = []string{v.Environment.ImageKey}
		view.Estimator = learn.Build(nil, []contract.Observation{{
			At: view.At, Work: s.ComparisonWork(), Machine: m.ID, Platform: m.Inventory.Kind,
			Variant: contract.VariantKeyOn(v, m.Inventory.Kind), Outcome: contract.OutcomeAccepted,
			Fingerprint: m.Inventory.Fingerprint, Prepared: true, ReadyEnvironment: true, Run: 3 * time.Second,
			Setup: 2 * time.Second, Staging: time.Second, StagedBytes: 100 << 20,
			Comparison: contract.Comparison{Matched: true, Fingerprint: m.Inventory.ComparisonFingerprint(v)},
		}}, view.At)
		body, _ := json.Marshal(resolveRequest{Spec: s})
		resolve := func() ResolveTarget {
			t.Helper()
			raw, err := Resolve(t.Context(), body, view)
			if err != nil {
				t.Fatal(err)
			}
			return raw.(ResolveReport).Targets[0]
		}
		want := 6.0 // 3s run + 1s prepared launch + 2s missing data, once
		if private {
			want += 4 // must also fetch the source archive
		}
		target := resolve()
		if !target.Eligible || target.ReadyCost == nil || *target.ReadyCost != want {
			t.Errorf("private=%t: expected %gs from current files and prepared image, got %+v", private, want, target)
		}
		m.Ready = nil
		cold := resolve()
		if !cold.Eligible || cold.Comparison != "matched" || cold.ReadyCost != nil || !strings.Contains(cold.Reason, "setup") {
			t.Errorf("an eviction affects setup cost, not correctness: %+v", cold)
		}
		m.Inventory.IsolatedEnvironmentBuilds = "unavailable"
		changed := resolve()
		if changed.Eligible || changed.Comparison != "unverified" || changed.Revision == target.Revision {
			t.Errorf("a different preparation inherited the image trial: %+v", changed)
		}
		// On a newly registered worker an in-flight probe can change
		// the implementation between submission and the first result.
		s.VerifiedOnly = false
		body, _ = json.Marshal(resolveRequest{Spec: s})
		view.ToolChecks = make(map[string][]string)
		m.Inventory.IsolatedEnvironmentBuilds = "pending isolated build probe"
		pending := resolve()
		if _, waits := view.ToolChecks[m.ID]; !waits || pending.Eligible || !strings.Contains(pending.Reason, "probe") {
			t.Errorf("could run a needless trial before the worker selected its environment: %+v", pending)
		}
		clear(view.ToolChecks)
		m.Inventory.IsolatedEnvironmentBuilds = "ready"
		if got := resolve(); !got.Eligible || got.Comparison != "matched" || len(view.ToolChecks) != 0 {
			t.Errorf("pending probe prevented reuse once ready: %+v", got)
		}
		estimator := view.Estimator
		view.Estimator = nil
		image := resolve()
		m.Inventory.IsolatedEnvironmentBuilds = "unavailable"
		if local := resolve(); local.Revision == image.Revision || image.Revision != target.Revision {
			t.Errorf("unverified trial ignored selected preparation: image %+v, local %+v", image, local)
		}
		m.Inventory.IsolatedEnvironmentBuilds = "ready"
		view.Estimator = estimator
	}
}

func verifiedCardCosts(t *testing.T, shared bool) {
	view := fleet()
	view.Machines = view.Machines[:1]
	m := &view.Machines[0]
	m.Role, m.Lending = "node", true
	m.Inventory.Fingerprint, m.Inventory.Kind.MemoryLayout = "rig", "discrete"
	m.Inventory.Devices[0].Fingerprint = "older"
	m.Inventory.Devices = append(m.Inventory.Devices, contract.Device{ID: "cuda:1", Platform: "cuda", Fingerprint: "faster", MemoryBytes: 48 << 30})
	if shared {
		m.Inventory.Devices[1] = m.Inventory.Devices[0]
		m.Inventory.Devices[1].ID = "cuda:1"
	}
	m.Sample = contract.Sample{At: view.At, FreeCPUs: 32,
		Pools: []contract.Pool{{Name: "ram", FreeBytes: 128 << 30, CapacityBytes: 128 << 30}},
		Disk:  []contract.DiskVolume{{ID: "root", TotalBytes: 1000 << 30, FreeBytes: 500 << 30, RoomBytes: 460 << 30, LentBytes: 960 << 30}}}
	spec := contract.Spec{Project: "p", Class: "experiment", VerifiedOnly: true,
		Needs:     contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, MemoryGB: 4, HostMemoryGB: 2},
		Outputs:   map[string]string{"answer": "results"},
		Reference: contract.FileManifest{"answer": {SHA256: strings.Repeat("a", 64)}}}
	variants, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	v := variants[0]
	durations := []time.Duration{40 * time.Second, 2 * time.Second}
	var history []contract.Observation
	for i, d := range m.Inventory.Devices {
		m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: d.ID, FreeBytes: d.MemoryBytes, CapacityBytes: d.MemoryBytes})
		for k := range 24 {
			run := durations[i]
			var overlap *time.Duration
			if shared {
				overlap = new(time.Duration)
				if k%2 == 1 {
					run *= 64
					*overlap = run
				}
			}
			history = append(history, contract.Observation{
				Work: spec.ComparisonWork(), Machine: m.ID, Platform: m.Inventory.Kind, Run: run,
				Fingerprint: m.Inventory.Fingerprint, DeviceOverlap: overlap,
				Variant: contract.VariantKeyOn(v, m.Inventory.Kind), Outcome: contract.OutcomeAccepted,
				Comparison: contract.Comparison{Matched: true, Devices: []string{d.ID}, Fingerprint: m.Inventory.ComparisonFingerprint(v)},
			})
		}
	}
	var state learn.State
	state.Fold(history, nil)
	data, err := json.Marshal(&state)
	if err != nil {
		t.Fatal(err)
	}
	var restored learn.State
	if err := json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	view.Estimator = learn.Build(&restored, nil, time.Now().AddDate(100, 0, 0))
	body, _ := json.Marshal(resolveRequest{Spec: spec})
	raw, err := Resolve(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	report := raw.(ResolveReport)
	if len(report.Targets) != 2 {
		t.Fatalf("want both measured cards: %+v", report)
	}
	for i, target := range report.Targets {
		if !target.Eligible || target.ReadyCost == nil || *target.ReadyCost != durations[i].Seconds() || target.ResourceWait != "" {
			t.Errorf("card %v: want %v, got %v", target.Devices, durations[i], target)
		}
	}
	m.Running = []contract.RunningAttempt{{Devices: []string{"cuda:1"}, Whole: true}}
	busy, err := Resolve(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	routes := busy.(ResolveReport).Targets
	if routes[0].ResourceWait != "" || !routes[1].Eligible || !strings.Contains(routes[1].ResourceWait, "exclusive use") || !slices.Equal(routes[1].Devices, []string{"cuda:1"}) ||
		routes[1].Comparison != "matched" || routes[1].Revision != report.Targets[1].Revision {
		t.Fatalf("device wait changed measured eligibility or leaked to its peer: %+v", routes)
	}
	m.Running = nil
	j := contract.JobView{ID: "j", Project: "p", Class: spec.Class, State: contract.StateQueued, VerifiedOnly: true,
		Ready: true, Queued: view.At, Work: spec.ComparisonWork(), Variants: variants}
	e := view.Estimator.Estimate(contract.EstimateInput{Work: j.Work}, v, *m)
	j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.ID}: e}
	if shared {
		// A second command should take the other idle card.
		m.SetupPermits = 2
		next := j
		next.ID = "next"
		p := planner.New().Plan(contract.Snapshot{Now: view.At, Machines: view.Machines, Jobs: []contract.JobView{j, next}})
		if len(p.Starts) != 2 || p.Starts[0].Devices[0] == p.Starts[1].Devices[0] {
			t.Fatalf("selection did not account for the first start: %+v, %+v", p.Starts, p.Reasons)
		}
	}
	// The placement pass uses the variant estimate across both eligible cards.
	for _, want := range []string{"cuda:0", "cuda:1"} {
		s := contract.Snapshot{Now: view.At, Machines: view.Machines, Jobs: []contract.JobView{j}}
		p := planner.New().Plan(s)
		if len(p.Starts) != 1 || strings.Join(p.Starts[0].Devices, ",") != want {
			t.Fatalf("expected %s, got %v, %v", want, p.Starts, p.Reasons)
		}
		m.DevicesOff = map[string]string{want: "maintenance"}
	}
}

func TestResolveProductionApprovalByKind(t *testing.T) {
	view := fleet()
	x := fixtureExtension(t, "true")
	x.Files = nil // preview carries the frozen recipe, without its source files
	x.Variants = append(x.Variants, x.Variants[0])
	for i := range x.Variants {
		m := &view.Machines[i]
		m.Inventory.Sandbox = []string{"bwrap", "seatbelt"}
		x.Variants[i].Target = contract.ExecutionTarget{OS: m.Inventory.Kind.OS, Arch: m.Inventory.Kind.Arch, Platform: "cpu"}
	}
	body, err := json.Marshal(resolveRequest{Recipe: x, Spec: contract.Spec{
		Project: "p", Extension: "fixture@1", Class: "production",
	}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(want int) {
		t.Helper()
		out, err := Resolve(t.Context(), body, view)
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if r.Hold != nil || len(r.Resolved) != want || len(r.Targets) != 2 || !r.Targets[1].Eligible ||
			want == 1 && (r.Targets[0].Eligible || !strings.Contains(r.Targets[0].Reason, "linux/amd64/cpu")) {
			t.Fatalf("expected %d approved routes, got %+v", want, r)
		}
	}
	check(2) // legacy placement
	view.ApprovedKinds = func(project, work string) []string {
		if project != "p" || work != "extension:fixture" {
			t.Fatal("incorrect approval scope", project, work)
		}
		return []string{"mac,arm"}
	}
	check(1)
}

func TestResolveProductionNamedPixiPlatformRequiresApproval(t *testing.T) {
	view := fleet()
	manifest := []byte("[workspace]\nplatforms = ['linux-64', {name = 'mac', platform = 'osx-arm64'}]\n")
	targets := PixiManifestCoverage(manifest).Targets
	if len(targets) != 2 {
		t.Fatalf("expected both native platforms, got %+v", targets)
	}
	x := fixtureExtension(t, "true")
	x.Files = nil // read-only preview of a frozen recipe
	x.Variants = append(x.Variants, x.Variants[0])
	for i, target := range targets {
		target.Platform = "cpu"
		x.Variants[i].Target = target
		x.Variants[i].Environments = map[string]contract.EnvironmentRecipe{"tools": {
			Backend: "pixi", LockFile: "pixi.lock", Files: map[string][]byte{
				"pixi.toml": manifest,
				"pixi.lock": []byte("version: 7\nplatforms: [linux-64, {name: mac, subdir: osx-arm64}]\nenvironments: {}\npackages: []\n"),
			},
		}}
		view.Machines[i].Inventory.Sandbox = []string{"bwrap", "seatbelt"}
	}
	view.ApprovedKinds = func(project, work string) []string {
		return contract.ApprovedKinds([]contract.ParityApproval{
			{Project: "p", Work: "extension:fixture", Kind: "linux/amd64/cpu", Evidence: "comparison"},
		}, project, work)
	}
	body, err := json.Marshal(resolveRequest{Recipe: x, Spec: contract.Spec{
		Project: "p", Extension: "fixture@1", Class: "production",
	}})
	if err != nil {
		t.Fatal(err)
	}
	out, err := Resolve(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	r := out.(ResolveReport)
	if r.Hold != nil || len(r.Resolved) != 1 || !strings.Contains(r.Resolved[0], "linux/amd64/cpu") ||
		len(r.Targets) != 2 || r.Targets[1].Target.OS != "darwin" || r.Targets[1].Eligible ||
		!strings.Contains(r.Targets[1].Reason, "production approval") {
		t.Fatalf("expected Linux only and a missing Mac approval, got %+v", r)
	}
}

func TestPortabilityReportsTopLevelRequirementReasons(t *testing.T) {
	body := []byte(`{"requirement_reasons":{"host":"architecture: special hardware"}}`)
	out, err := Portability(t.Context(), body, fleet())
	if err != nil {
		t.Fatal(err)
	}
	got := out.(PortabilityReport).Requirements
	want := []PortabilityRequirement{{Constraint: "host", ReasonSource: "spec", Reason: "architecture"}}
	if !slices.Equal(got, want) {
		t.Fatalf("requirements %+v, want %+v", got, want)
	}
}

func TestPortabilityByMachineKind(t *testing.T) {
	x := fixtureExtension(t, "true")
	v := fleet()
	v.Machines[1].Inventory.Kind = contract.MachineKind{OS: x.Variants[0].Target.OS, Arch: x.Variants[0].Target.Arch, Platforms: []string{"cpu", "fake"}}
	v.Machines[1].Inventory.Devices = []contract.Device{{ID: "fake:0", Platform: "fake", MemoryBytes: 8 << 30}}
	v.Machines[1].Inventory.Sandbox = []string{"seatbelt"}
	v.Extensions = []contract.Extension{*x}
	body, _ := json.Marshal(map[string]any{"extension": "fixture@1"})
	out, err := Portability(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	r := out.(PortabilityReport)
	if len(r.Targets) != 1 || !r.Targets[0].Observed || len(r.Targets[0].Hosts) != 1 {
		t.Fatalf("%+v", r)
	}
	h := r.Targets[0].Hosts[0]
	if h.Host != "host-2" || h.Admission != "eligible" || h.Prepared != "builds on first use" || h.Qualification != "checks on first use" {
		t.Fatalf("host %+v", h)
	}
	b, _ := json.Marshal(out)
	if strings.Contains(string(b), v.Machines[1].ID) {
		t.Fatal("portability names a host")
	}

	// A legacy host pass and one current receipt must not qualify its sibling.
	m := &v.Machines[1]
	m.Inventory.Devices = append(m.Inventory.Devices, contract.Device{ID: "fake:1", Platform: "fake", MemoryBytes: 8 << 30})
	vt := contract.Variant{Extension: x.Digest, Target: x.Variants[0].Target, Cards: 1}
	m.Ready = []string{contract.ReadyKey(vt), contract.FailedKey(vt)}
	out, err = Portability(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	if got := out.(PortabilityReport).Targets[0].Hosts[0].Qualification; got != "failed" {
		t.Fatalf("conflicting host receipts reported %q", got)
	}
	m.Ready = []string{contract.ReadyKey(vt), contract.ReadyKey(vt) + "/fake:0"}
	// A check submitted on this host would bypass the entry's placement
	// rules. Keep the receipt visible without recommending that action.
	for _, spec := range []contract.Spec{
		{Extension: "fixture@1", ExcludedMachines: []string{m.ID}},
		{Extension: "fixture@1", Advanced: &contract.Advanced{Pin: &contract.Pin{Host: "elsewhere", Reason: "architecture: special hardware"}}},
	} {
		body, _ = json.Marshal(portabilityRequest{Spec: &spec, Coverage: true})
		out, err := Portability(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		target := out.(PortabilityReport).Targets[0]
		if target.NativeCheck != "" || !strings.HasPrefix(target.Hosts[0].DeviceChecks["fake:0"], "qualified (blocked:") {
			t.Fatalf("excluded host: %+v", target)
		}
	}
	body, _ = json.Marshal(map[string]any{"extension": "fixture@1", "coverage": true})
	// The qualified card can run the entry, but the unchecked sibling
	// cannot fit it. Check the proposed card's own capacity.
	x.Variants[0].Needs.MinDeviceMemoryGB = 4
	m.Inventory.Devices[1].MemoryBytes = 2 << 30
	out, err = Portability(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	target := out.(PortabilityReport).Targets[0]
	if target.NativeCheck != "" || target.Hosts[0].Admission != "eligible" ||
		!strings.Contains(target.Hosts[0].DeviceChecks["fake:1"], "device memory exceeds") {
		t.Fatalf("undersized sibling: %+v", target)
	}
	m.Inventory.Devices[1].MemoryBytes = 8 << 30
	for _, want := range []string{"unchecked", "failed", "failed (unavailable)", "failed (policy hold)"} {
		out, err := Portability(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		target := out.(PortabilityReport).Targets[0]
		checks := target.Hosts[0].DeviceChecks
		if checks["fake:0"] != "qualified" || checks["fake:1"] != want {
			t.Fatalf("want sibling %q: %v", want, checks)
		}
		if strings.Contains(target.NativeCheck, "--digest "+x.Digest) != (want == "unchecked" || want == "failed") {
			t.Fatalf("unexpected check for %s: %s", want, target.NativeCheck)
		}
		switch want {
		case "unchecked":
			m.Ready = append(m.Ready, contract.ReadyKey(vt)+"/fake:1", contract.FailedKey(vt)+"/fake:1")
		case "failed":
			m.DevicesOff = map[string]string{"fake:1": "maintenance"}
		case "failed (unavailable)":
			m.DevicesOff = nil
			m.Inventory.Devices[0].Identity = "left"
			m.Inventory.Devices[1].Identity = "right"
			v.Policy.ExtensionDeviceHolds = []contract.ExtensionDeviceHold{{Machine: m.ID, Identity: "right", Digest: x.Digest}}
		}
	}
}

func TestResolveRespectsNPMNodeLayerPlatforms(t *testing.T) {
	v := fleet()
	v.Machines[0].Inventory.Sandbox = []string{"bwrap"}
	v.Machines[1].Inventory.Sandbox = []string{"seatbelt"}
	body, _ := json.Marshal(resolveRequest{Spec: contract.Spec{Environment: contract.Environment{
		Backend: "npm", LockFile: "package-lock.json",
		Files: map[string][]byte{
			"package.json":      []byte(`{}`),
			"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
			"pixi.toml":         []byte("[workspace]"),
			"pixi.lock":         []byte("version: 6\nenvironments: {default: {packages: {linux-64: []}}}\npackages: []"),
		},
	}}})
	out, err := Resolve(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	r := out.(ResolveReport)
	if len(r.Resolved) != 1 || !strings.HasPrefix(r.Resolved[0], v.Machines[0].ID+" ") ||
		len(r.Targets) != 2 || r.Targets[1].Eligible || !strings.Contains(r.Targets[1].Reason, "locked Pixi Node layer does not cover") {
		t.Fatalf("resolve disagreed with the lock platform: %+v", r)
	}
}

func TestResolveUsesUVLockCoverage(t *testing.T) {
	const marker = `"platform_machine == 'arm64' and sys_platform == 'darwin'"`
	for _, tc := range []struct {
		name, lockHeader, class, workerData string
		lockFile, backend                   string
		pinned, linuxOnly, unmanaged        bool
		want                                int
	}{
		{name: "uv.lock with default backend", lockHeader: "supported-markers = [" + marker + "]", want: 1},
		{name: "uv.lock with explicit backend", backend: "uv", lockHeader: "supported-markers = [" + marker + "]", want: 1},
		{name: "pyproject.toml with default backend", lockFile: "pyproject.toml", lockHeader: "supported-markers = [" + marker + "]", want: 1},
		{name: "pyproject.toml with explicit backend", lockFile: "pyproject.toml", backend: "uv", lockHeader: "supported-markers = [" + marker + "]", want: 1},
		{name: "existing explicit Mac", lockHeader: "supported-markers = [" + marker + "]", pinned: true, want: 1},
		{name: "no Mac attached", lockHeader: "supported-markers = [" + marker + "]", linuxOnly: true},
		{name: "resolution markers alone", lockHeader: "resolution-markers = [" + marker + "]", want: 2},
		{name: "unrecognized marker", lockHeader: "supported-markers = [" + marker + `, "python_version >= '3.12'"]`, want: 2},
		{name: "empty marker list", lockHeader: "supported-markers = []", want: 2},
		{name: "no managed environment", lockHeader: "supported-markers = [" + marker + "]", unmanaged: true, want: 2},
		{name: "production", lockHeader: "supported-markers = [" + marker + "]", class: "production", want: 2},
		{name: "deadline", lockHeader: "supported-markers = [" + marker + "]", class: "deadline", want: 2},
		{name: "interactive", lockHeader: "supported-markers = [" + marker + "]", class: "interactive", want: 2},
		{name: "ephemeral", lockHeader: "supported-markers = [" + marker + "]", workerData: contract.WorkerDataEphemeral, want: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := fleet()
			if tc.linuxOnly {
				view.Machines = view.Machines[:1]
			}
			lock := tc.lockFile
			if lock == "" {
				lock = "uv.lock"
			}
			spec := contract.Spec{Class: tc.class, WorkerData: tc.workerData, Environment: contract.Environment{
				Backend: tc.backend, LockFile: "env/app/" + lock, Python: "3.12",
				Files: map[string][]byte{
					"uv.lock":        []byte("version = 1\n" + tc.lockHeader + "\n[[package]]\nname = \"app\"\n"),
					"pyproject.toml": []byte("[project]\nname = \"app\"\nversion = \"1.0.0\"\n"),
				},
			}}
			if tc.pinned {
				spec.Targets = []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64"}}
			}
			if tc.unmanaged {
				spec.Environment.LockFile = ""
			}
			body, err := json.Marshal(resolveRequest{Spec: spec})
			if err != nil {
				t.Fatal(err)
			}
			out, err := Resolve(t.Context(), body, view)
			if err != nil {
				t.Fatal(err)
			}
			report := out.(ResolveReport)
			if len(report.Resolved) != tc.want {
				t.Fatalf("want %d eligible routes, got %+v", tc.want, report)
			}
			if tc.want == 1 && !strings.Contains(report.Resolved[0], " darwin/arm64/cpu") {
				t.Fatalf("resolved the wrong route: %v", report.Resolved)
			}
			if tc.linuxOnly && (report.Hold == nil || len(report.Targets) != 1 ||
				!strings.Contains(report.Targets[0].Reason, "frozen uv lock does not cover linux/amd64; add the platform to tool.uv.environments in pyproject.toml and run uv lock")) {
				t.Fatalf("missing reason for no eligible worker: %+v", report)
			}
			if tc.linuxOnly {
				variants, err := previewVariants(spec, nil)
				if err != nil {
					t.Fatal(err)
				}
				job := contract.JobView{ID: "job", Project: "p", Class: "experiment", State: contract.StateQueued,
					Ready: true, Queued: view.At.Add(-time.Hour), Work: "job", Variants: variants}
				plan := planner.New().Plan(contract.Snapshot{Now: view.At, Machines: view.Machines, Jobs: []contract.JobView{job}})
				reason := plan.Reasons[job.ID]
				if len(plan.Starts) != 0 || reason.Code != contract.ReasonCantRunAnywhere ||
					!strings.Contains(reason.Detail, "frozen uv lock does not cover linux/amd64; add the platform to tool.uv.environments in pyproject.toml and run uv lock") {
					t.Fatalf("unexpected queued placement: starts=%v, reason=%+v", plan.Starts, reason)
				}
			}
		})
	}
}

func TestResolveUsesPixiManifestCoverage(t *testing.T) {
	const lock = "version: 7\nplatforms: [{name: native, subdir: osx-arm64}]\n" +
		"environments: {default: {packages: {native: []}}}\npackages: []"
	for _, tc := range []struct {
		manifest string
		want     int
	}{
		{manifest: "[workspace]\nplatforms = ['osx-arm64']", want: 1},
		{manifest: "[project]\nplatforms = ['osx-arm64']", want: 1},
		{manifest: "[workspace]\nplatforms = [{name = 'mac-ci', platform = 'osx-arm64', macos = '13.3'}]", want: 1},
		{manifest: "[workspace]\nplatforms = [{name = 'mac-ci'}]", want: 2},
		{manifest: "[workspace]\nplatforms = ['osx-arm64', 'linux-64']", want: 2},
		{manifest: "[workspace]\nplatforms = ['osx-arm64', 'unknown']", want: 2},
		{manifest: "[workspace]", want: 2},
		{manifest: "[workspace", want: 2},
	} {
		spec := contract.Spec{Environment: contract.Environment{Backend: "pixi", LockFile: "env/app/pixi.lock",
			Files: map[string][]byte{
				"pixi.lock": []byte(lock),
				"pixi.toml": []byte(tc.manifest),
			},
		}}
		body, err := json.Marshal(resolveRequest{Spec: spec})
		if err != nil {
			t.Fatal(err)
		}
		out, err := Resolve(t.Context(), body, fleet())
		if err != nil {
			t.Fatal(err)
		}
		report := out.(ResolveReport)
		if len(report.Resolved) != tc.want || tc.want == 1 && !strings.Contains(report.Resolved[0], " darwin/arm64/cpu") {
			t.Fatalf("coverage for %q: got %v, want %d eligible routes", tc.manifest, report.Resolved, tc.want)
		}
		if tc.want == 1 && !slices.ContainsFunc(report.Targets, func(route ResolveTarget) bool {
			return !route.Eligible && strings.Contains(route.Reason,
				"frozen Pixi workspace does not cover linux/amd64; add the platform to pixi.toml and run pixi lock")
		}) {
			t.Fatalf("missing Pixi platform repair: %+v", report.Targets)
		}
	}
}

func TestNPMNodeLayerPlacementUsesFrozenPlatforms(t *testing.T) {
	spec := contract.Spec{Environment: contract.Environment{Backend: "npm", LockFile: "package-lock.json", Files: map[string][]byte{
		"package.json":      []byte(`{}`),
		"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
		"pixi.toml":         []byte("[workspace]"),
		"pixi.lock":         []byte("version: 7\nplatforms: [{name: native, subdir: linux-64}]\nenvironments:\n  default:\n    channels: []\n    packages: {native: []}\npackages: []"),
	}}}
	variants, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if tools := variants[0].Tools; len(tools) != 0 {
		t.Fatalf("a Pixi layer that brings Node still needs the machine's %v", tools)
	}
	plain := spec
	plain.Environment.Files = maps.Clone(spec.Environment.Files)
	delete(plain.Environment.Files, "pixi.lock")
	delete(plain.Environment.Files, "pixi.toml")
	if vs, err := Variants(plain, nil); err != nil || !slices.Equal(vs[0].Tools, []string{"node", "npm"}) {
		t.Fatalf("an npm lock without its own Node must ask machines for one: %+v, %v", vs, err)
	}
	view := fleet()
	linux, mac := view.Machines[0], view.Machines[1]
	linux.ID, linux.Inventory.Sandbox = "z-linux", []string{"bwrap"}
	mac.ID, mac.Inventory.Sandbox = "a-mac", []string{"seatbelt"}
	j := contract.JobView{ID: "j", Project: "p", Class: "experiment", State: contract.StateQueued,
		Ready: true, Queued: view.At.Add(-time.Hour), Work: "w-j", Variants: variants}
	s := contract.Snapshot{Now: view.At, Machines: []contract.MachineView{mac, linux}, Jobs: []contract.JobView{j}}
	for i := range s.Machines {
		m := &s.Machines[i]
		m.Lending, m.Role = true, "node"
		m.Sample = contract.Sample{At: view.At, FreeCPUs: float64(m.Inventory.LogicalCPUs),
			Pools: []contract.Pool{{Name: "ram", FreeBytes: m.Inventory.RAMBytes, CapacityBytes: m.Inventory.RAMBytes}},
			Disk:  []contract.DiskVolume{{ID: "root", TotalBytes: 1000 << 30, FreeBytes: 500 << 30, RoomBytes: 460 << 30, LentBytes: 960 << 30}}}
	}
	p := planner.New().Plan(s)
	if len(p.Starts) != 1 || p.Starts[0].Job != j.ID || p.Starts[0].Machine != linux.ID {
		t.Fatalf("lock for Linux ran on another route: %+v", p)
	}
	spec.Targets = []contract.ExecutionTarget{{OS: "darwin"}}
	if _, err := Variants(spec, nil); err == nil {
		t.Fatal("explicit target outside the Node layer passed compilation")
	}
	spec.Targets = []contract.ExecutionTarget{{OS: "linux", Arch: "amd64"}}
	spec.Environment.Files["pixi.lock"] = []byte("version: 6\nenvironments: {default: {packages: {linux-ppc64le: []}}}\npackages: []")
	if _, err := Variants(spec, nil); err == nil {
		t.Fatal("lock with only an unsupported architecture passed compilation")
	}
}

func TestAdviceRespectsProjectClassMachines(t *testing.T) {
	v := fleet()
	v.Policy.ClassAllow = map[string]map[string][]string{"example": {"production": {v.Machines[0].ID}}}
	for _, class := range []string{"production", "experiment"} {
		t.Run(class, func(t *testing.T) {
			// Priority is the legacy alias for class.
			s := contract.Spec{Project: "example", Priority: class, Run: contract.RunSpec{Command: []string{"true"}}}
			body, err := json.Marshal(map[string]any{"spec": s})
			if err != nil {
				t.Fatal(err)
			}
			out, err := Resolve(t.Context(), body, v)
			if err != nil {
				t.Fatal(err)
			}
			resolve := out.(ResolveReport)
			out, err = Portability(t.Context(), body, v)
			if err != nil {
				t.Fatal(err)
			}
			portability := out.(PortabilityReport)
			wantMachines, wantReason, wantAdmission := 2, "eligible", "eligible"
			if class == "production" {
				wantMachines, wantReason = 1, "outside the project's production machine allow-list"
				wantAdmission = "refused: " + wantReason
			}
			if len(resolve.Resolved) != wantMachines || resolve.Targets[1].Reason != wantReason ||
				portability.Targets[0].Hosts[1].Admission != wantAdmission {
				t.Fatalf("resolve: %+v, portability: %+v", resolve, portability)
			}
			s.AllowedMachines = []string{"elsewhere"}
			report := JobPortability(contract.Job{Spec: s}, nil, nil, v)
			if report == nil || report.FleetMachines != wantMachines || len(report.Blocked) != wantMachines || report.EligibleMachines != 0 {
				t.Fatalf("job portability: %+v", report)
			}
		})
	}
}
