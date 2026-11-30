package myce

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHeldJobPortabilityCPU(t *testing.T) {
	for _, scenario := range []string{"fits", "require_target", "refusing_target", "fits_legacy_cuda", "too_small", "stale", "maintenance", "hard_requirement", "production"} {
		t.Run(scenario, func(t *testing.T) {
			q, clock := fixture(t)
			source := valueMachine("source", "cpu", 32)
			source.CapabilityProfile.OS, source.CapabilityProfile.Arch = "darwin", "arm64"
			peer := valueMachine("idle-peer-private", "cpu", 32)
			if scenario == "fits_legacy_cuda" {
				peer = valueMachine("idle-peer-private", "cuda", 32)
			}
			if scenario == "too_small" {
				peer.CapabilityProfile.LogicalCPUs = 1
			}
			check(t, q, source, nil)
			check(t, q, peer, nil)
			if scenario != "refusing_target" {
				if err := setMaintenance(t, q, source.HostID, "drain"); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "maintenance" {
				if err := setMaintenance(t, q, peer.HostID, "drain"); err != nil {
					t.Fatal(err)
				}
			}
			s := cpuSpec(2, 7)
			s.Targets = []ExecutionTarget{{"darwin", "arm64", "cpu"}}
			s.RequireTarget = scenario == "require_target" || scenario == "refusing_target" || scenario == "production"
			if scenario == "hard_requirement" {
				s.RequirementReasons = map[string]string{"other": "requires a Darwin API"}
			}
			if scenario == "production" {
				s.Priority = "production"
				setParityKinds(t, q, s.Project, s.workType(), "darwin/arm64/cpu")
			}
			j := submit(t, q, s)
			if scenario == "refusing_target" {
				source.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
				source.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 2}
				check(t, q, source, nil)
			}
			if scenario == "stale" {
				clock.Advance(LossAfter + time.Minute)
				check(t, q, source, nil)
			}
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			client := Client{URL: server.URL, Token: "test"}
			got, err := client.GetJob(context.Background(), j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if h := got.Hold; h == nil || scenario != "refusing_target" &&
				(h.Kind != hostMaintenanceJobHold || !strings.Contains(h.Next, "myce host resume source")) {
				t.Fatalf("missing original hold or maintenance action: %+v", h)
			}
			hint, limit := got.Hold.Portability, got.Hold.TargetLimit
			alternativeFits := scenario == "fits" || scenario == "require_target" ||
				scenario == "refusing_target" || scenario == "fits_legacy_cuda"
			action := "widen targets"
			switch scenario {
			case "production":
				action = "use an approved machine kind"
			case "hard_requirement":
				action = "keep declared requirements"
			}
			if limit == nil || limit.Owner != ownerConsumer ||
				!strings.Contains(limit.Reason, "darwin/arm64/cpu") || !strings.Contains(limit.Next, action) ||
				!strings.HasPrefix(got.Hold.Text(), limit.Reason) {
				t.Fatalf("consumer target limit missing: %+v", got.Hold)
			}
			if !alternativeFits {
				if hint != nil {
					t.Fatalf("unusable peer advertised: %+v", hint)
				}
				return
			}
			if hint == nil || hint.Target != (ExecutionTarget{"linux", "amd64", "cpu"}) ||
				hint.Change != "target" || hint.FreeCores < 2 || hint.FreeHostGB < 7 {
				t.Fatalf("missing idle target or live room: %+v", got.Hold)
			}
			if reason := JobReason(got); !strings.Contains(reason, "idle linux/amd64/cpu") ||
				!strings.Contains(reason, "Add and qualify a target") || strings.Contains(reason, peer.ID) {
				t.Fatalf("status is missing portability evidence or exposes an identifier: %q", reason)
			}
			if scenario == "fits_legacy_cuda" && hint.Accelerators != "cuda" {
				t.Fatalf("CPU route should identify accelerator inventory: %+v", hint)
			}
			if scenario == "refusing_target" {
				return // The live refusal does not erase the idle peer.
			}
			submit(t, q, s)
			if err := q.updateEfficiencyDiagnostics(context.Background()); err != nil {
				t.Fatal(err)
			}
			var report EfficiencyReport
			if err := client.Call(context.Background(), "GET", "/api/efficiency", nil, &report); err != nil {
				t.Fatal(err)
			}
			if len(report.Portability) != 1 || report.Portability[0].Project != s.Project ||
				report.Portability[0].WaitingJobs != 2 || report.Portability[0].Room != *hint {
				t.Fatalf("missing project portability: %+v", report.Portability)
			}
			if lines := strings.Join(report.ProjectLines(s.Project), "\n"); !strings.Contains(lines, "2 waiting jobs could use idle linux/amd64/cpu") {
				t.Fatalf("project efficiency omitted the opportunity: %s", lines)
			}
		})
	}
}

func TestHeldJobPortabilityXPUVariant(t *testing.T) {
	q, _ := fixture(t)
	e, _, _ := variantsFixture(t, false)
	e.Variants[0].Target = ExecutionTarget{"linux", "amd64", "xpu"}
	e = freezeComposition(t, e)
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	source := valueMachine("source", "xpu", 32)
	source.ExtensionFingerprint = "variant-fixture"
	report := newExtensionReport(e, &source, "extension:"+e.Name)
	report.Setup, report.Qualified, report.CheckID = true, true, "native-reference-check"
	source.ExtensionReports = []ExtensionReport{report}
	peer := valueMachine("alternative", "cuda", 32)
	peer.CapabilityProfile.Arch = "arm64"
	check(t, q, source, nil)
	check(t, q, peer, nil)
	holder := submit(t, q, variantSpec(e, "experiment"))
	offered := check(t, q, source, nil).Job
	if offered == nil || offered.ID != holder.ID {
		t.Fatalf("source did not take first attempt: %+v", offered)
	}
	check(t, q, source, offered)
	j := submit(t, q, variantSpec(e, "experiment"))
	got, err := q.jobSnapshot(j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if h := got.Hold; h == nil || h.Kind != "capacity" || h.Next != "wait; keep other work moving" ||
		h.Portability == nil || h.Portability.Target != (ExecutionTarget{"linux", "arm64", "cuda"}) ||
		h.Portability.Change != "variant" || h.Portability.FreeDeviceGB <= 0 {
		t.Fatalf("wanted unchanged capacity hold with CUDA advice: %+v", h)
	}
}

func TestHeldJobPortabilityDiskAndBackoff(t *testing.T) {
	for _, kind := range []string{"disk_headroom", "shared_host_backoff"} {
		t.Run(kind, func(t *testing.T) {
			q, clock := fixture(t)
			source := valueMachine("source", "cpu", 32)
			source.CapabilityProfile.OS, source.CapabilityProfile.Arch = "darwin", "arm64"
			peer := valueMachine("alternative", "cpu", 32)
			s := cpuSpec(2, 7)
			s.Targets = []ExecutionTarget{{"darwin", "arm64", "cpu"}}
			if kind == "disk_headroom" {
				s.Disk = &DiskNeeds{MinScratchBytes: 2 << 30}
				source.DiskVolumes = []DiskVolume{{Roots: []string{"data"}, TotalBytes: 100 << 30, FreeBytes: 2 << 30, SampledAt: clock.Now()}}
				peer.DiskVolumes = []DiskVolume{{Roots: []string{"data"}, TotalBytes: 100 << 30, FreeBytes: 10 << 30, SampledAt: clock.Now()}}
			}
			check(t, q, source, nil)
			check(t, q, peer, nil)
			j := submit(t, q, s)
			if kind == "shared_host_backoff" {
				if err := q.update(func() error {
					stored := q.touchJob(j.ID)
					stored.StartedAt = timePointer(clock.Now())
					stored.SharedHostBackoff = map[string]SharedHostBackoff{source.HostID: {RecoverySeconds: 30}}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			got, err := q.jobSnapshot(j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if h := got.Hold; h == nil || h.Kind != kind || h.Next != holdKinds[kind].next || h.Portability == nil ||
				h.Portability.Target != (ExecutionTarget{"linux", "amd64", "cpu"}) {
				t.Fatalf("wanted unchanged %s hold with portability: %+v", kind, h)
			}
		})
	}
}
