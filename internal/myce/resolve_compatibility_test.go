package myce

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestActionableBlockerCPUResolveOmitsAcceleratorViews(t *testing.T) {
	q, _ := fixture(t)
	m := m3Machine()
	machineCheck(t, q, m)
	r, err := q.Resolve(ResolveRequest{Spec: cpuResolveSpec()})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Targets) != 1 || !r.Targets[0].Eligible || r.Hold != nil {
		t.Fatalf("%+v", r)
	}
	var out strings.Builder
	if err := WriteResolve(&out, r, false); err != nil {
		t.Fatal(err)
	}
	for _, noise := range []string{"select-none", "one card holds", "0 GiB"} {
		if strings.Contains(out.String(), noise) {
			t.Fatal(out.String())
		}
	}
}

// #644: preserve the precise inline validation error and consumer remedy.
func TestActionableBlockerInlineValidation(t *testing.T) {
	q, _ := fixture(t)
	s := cpuResolveSpec()
	s.Environment = Environment{LockFile: "x-requirements.txt", Python: "3.12"}
	r, err := q.Resolve(ResolveRequest{Spec: s})
	if err != nil {
		t.Fatal(err)
	}
	if r.Hold == nil || r.Hold.Owner != "consumer" || !strings.Contains(r.Hold.Detail, "lock_file must be") {
		t.Fatalf("%+v", r)
	}
}

func TestActionableBlockerNativePreparationIdentity(t *testing.T) {
	q, clock := fixture(t)
	e := compositionExtension(t, false)
	m := machine("worker", "fake")
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = e.Variants[0].Target.OS, e.Variants[0].Target.Arch
	m.LastSeen = clock.Now()
	m.EnvironmentBuilder = true
	m.EnvironmentReports = []EnvironmentReport{{Key: extensionPreparationKey(e, &m), State: "uploading", FailureKind: "deterministic", Error: "dependency resolution failed", Log: "No solution found"}}
	q.s.Machines[m.ID] = &m
	j := &Job{State: "queued", Spec: Spec{ExtensionCheck: &ExtensionCheckRequest{Work: "extension:" + e.Name}}, Extensions: []Extension{e}}
	check(t, q, m, nil)
	m = *q.s.Machines[m.ID]
	r := q.plannerLaunchWait(j, &m, q.placementScan())
	if r.Code != "deterministically_failed" || !strings.Contains(r.Detail, "No solution found") {
		t.Fatalf("%+v", r)
	}
}

func assertCompatibilityAction(t *testing.T, q *Queue, id string, report ResolveReport, action, source string) {
	t.Helper()
	if h := report.Hold; h == nil || h.Next != action || !strings.Contains(h.Reason, "source: ") || !strings.Contains(h.Reason, source) || h.RunsNowOn != "" {
		t.Fatalf("resolve hold: %+v", h)
	}
	var out strings.Builder
	if err := WriteResolve(&out, report, false); err != nil || strings.Count(out.String(), "next: ") != 1 || !strings.Contains(out.String(), source) || !strings.Contains(out.String(), action) || strings.Contains(out.String(), "  - ") {
		t.Fatalf("resolve text: %s (%v)", out.String(), err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "compatibility-fixture"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "compatibility-fixture"}
	ctx := context.Background()
	got, err := client.GetJob(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Hold == nil || got.Hold.Next != action || !strings.Contains(JobReason(got), source) || strings.Count(JobReason(got), "next: ") != 1 {
		t.Fatalf("job status: %+v", got.Hold)
	}
	var snapshot Snapshot
	if err := client.Call(ctx, "GET", "/api/status?sections=jobs", nil, &snapshot); err != nil {
		t.Fatal(err)
	}
	for _, j := range snapshot.Jobs {
		if j.ID == id {
			if j.Hold == nil || j.Hold.Next != action || !strings.Contains(j.Hold.Reason, source) {
				t.Fatalf("detailed status: %+v", j.Hold)
			}
			return
		}
	}
	t.Fatal("aggregate status omitted job", id)
}
