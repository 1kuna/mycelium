package myce

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProfileTargetRefusalHostMemoryAllowance(t *testing.T) {
	q, _ := fixture(t)
	for _, id := range []string{"small", "closest", "also-close"} {
		m := machine(id, "cpu")
		m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 32
		m.HostMemoryBudgetGB, m.MemoryCeilingSlackGB = 8, .125
		if id == "small" {
			m.HostMemoryBudgetGB = 4
		}
		check(t, q, m, nil)
	}
	server := httptest.NewServer(API{Queue: q, Token: "fixture-secret"}.Handler())
	defer server.Close()
	c := Client{URL: server.URL, Token: "fixture-secret"}
	s := Spec{Name: "profile", Project: "test", Class: "experiment", RequireTarget: true,
		Run: RunSpec{Command: []string{"true"}}, Needs: ResourceNeeds{CPUCores: 2, MinHostMemoryGB: 8}}
	// Equal capacity ties use machine name, independently of map iteration.
	if _, err := c.Submit(context.Background(), s); err != nil {
		t.Fatalf("minimum equal to the allowance should fit: %v", err)
	}
	s.Needs.MinHostMemoryGB = 9
	for range 10 {
		_, err := c.Submit(context.Background(), s)
		var api *HTTPError
		want := "exceeds allowance 8 GiB on also-close"
		if !errors.As(err, &api) || api.Code != "no_qualified_target" || !strings.Contains(api.Message, want) {
			t.Fatalf("refusal = %v; want %q", err, want)
		}
		if !strings.Contains(api.Message, "Choose another machine or check the requested memory") {
			t.Fatalf("permanent capacity refusal lacks remedies: %v", err)
		}
	}
}

func TestProfileTargetSampledMemoryCapacityAgreesWithResolve(t *testing.T) {
	for _, tc := range []struct {
		name    string
		minimum float64
		learned float64
		fits    bool
	}{
		{name: "temporary room", learned: 6, fits: true},
		{name: "minimum over capacity", minimum: 48},
		{name: "learned over capacity", learned: 48},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := r5Machine(47)
			// For dedicated hosts the queue now configures live RAM. The
			// worker still reports its old measured ceiling until it acks.
			m.CapabilityProfile.SystemMemoryBytes = 47 << 30
			m.HostAvailableMemoryGB = 4
			s := cpuSpec(2, 6)
			s.Needs.MinHostMemoryGB = tc.minimum
			s.RequireTarget = true
			s.Targets = []ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}
			if tc.learned > 0 {
				if err := q.update(func() error {
					j := &Job{Spec: s}
					if err := normalizeResources(&j.Spec); err != nil {
						return err
					}
					q.stagedMemoryEvidence().observeExpected(pooledEvidenceKey(j, &m), tc.learned)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			r5Check(t, q, m, r5RAM(47, 4))
			report, err := q.Resolve(ResolveRequest{Spec: s})
			if err != nil || len(report.Targets) != 1 || report.Targets[0].Eligible != tc.fits {
				t.Errorf("resolve targets = %+v, error = %v; want eligible=%t", report.Targets, err, tc.fits)
			}
			j, err := q.Submit(s)
			if !tc.fits {
				var api *HTTPError
				if j.ID != "" || !errors.As(err, &api) || api.Code != "no_qualified_target" || !strings.Contains(api.Message, "memory_capacity") {
					t.Fatalf("submit returned job ID %q and error %v; want no_qualified_target / memory_capacity", j.ID, err)
				}
				if len(report.Targets) == 1 && !strings.Contains(report.Targets[0].Reason, "memory_capacity") {
					t.Fatalf("resolve reason = %q; want memory_capacity", report.Targets[0].Reason)
				}
				return
			}
			if err != nil || j.ID == "" || j.State != "queued" || j.Attempt != 0 {
				t.Fatalf("submit returned ID %q, state %q, attempt %d, error %v; want queued with no attempt", j.ID, j.State, j.Attempt, err)
			}
			if report.Hold == nil || report.Hold.Kind != memoryWaitReason {
				t.Fatalf("resolve hold = %+v; want memory_wait", report.Hold)
			}
			queued, err := q.jobSnapshot(j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if queued.Hold == nil || queued.Hold.Kind != memoryWaitReason {
				t.Fatalf("queued hold = %+v; want memory_wait", queued.Hold)
			}
			if offered := assignedJob(r5Check(t, q, m, r5RAM(47, 4))); offered != nil {
				t.Fatalf("job %s offered before there was room", offered.ID)
			}
			clock.Advance(time.Second)
			m.HostAvailableMemoryGB = 47
			r5Start(t, q, r5Check(t, q, m, r5RAM(47, 47)), j.ID)
		})
	}
}

func TestProfileTargetRefusalPlatform(t *testing.T) {
	q, _ := fixture(t)
	m := machine("worker", "cpu")
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 32
	check(t, q, m, nil)
	s := Spec{Name: "profile", Project: "test", Class: "experiment", RequireTarget: true,
		Targets: []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}},
		Run:     RunSpec{Command: []string{"true"}}, Needs: ResourceNeeds{CPUCores: 2, MemoryGB: 1}}
	_, err := q.Submit(s)
	var api *HTTPError
	want := "target linux/amd64/cpu does not match required darwin/arm64/cpu on worker"
	if !errors.As(err, &api) || api.Code != "no_qualified_target" || !strings.Contains(api.Message, want) {
		t.Fatalf("refusal = %v; want %q", err, want)
	}
}

func TestProfileTargetQualificationAndReplay(t *testing.T) {
	q, clock := fixture(t)
	s := Spec{Name: "profile", Project: "test", Class: "experiment", SubmissionKey: "profile-key", RequireTarget: true,
		Targets: []ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}},
		Run:     RunSpec{Command: []string{"true"}}, Needs: ResourceNeeds{CPUCores: 2, MemoryGB: 1}}
	_, err := q.Submit(s)
	var api *HTTPError
	if !errors.As(err, &api) || api.Code != "no_qualified_target" {
		t.Fatalf("missing target: %v", err)
	}
	m := machine("worker", "cpu")
	m.HostMemoryMeasured = true
	m.HostAvailableMemoryGB = 32
	check(t, q, m, nil)
	first := submit(t, q, s)
	running := check(t, q, m, nil).Job
	if running == nil || running.ID != first.ID {
		t.Fatal("not assigned", running)
	}
	// Occupancy must not turn normal queueing into no_qualified_target.
	s.SubmissionKey = "second-key"
	second := submit(t, q, s)
	if second.State != "queued" {
		t.Fatal("expected queued", second.State)
	}
	// A same-ID worker changing OS cannot execute this profile.
	m.CapabilityProfile.OS = "darwin"
	if executionTargetMatches(s, &m) {
		t.Fatal("wrong OS matched")
	}
	if (*Queue)(nil).fitsResources(second, &m, 64) {
		t.Fatal("wrong OS passed dispatch/launch predicate")
	}
	clock.Advance(time.Minute + time.Second)
	s.SubmissionKey = "profile-key"
	adopted, err := q.Submit(s)
	if err != nil || adopted.ID != first.ID {
		t.Fatal("key replay requires no current qualification", adopted, err)
	}
}

func TestProfileTargetTemporaryHoldsStillQueue(t *testing.T) {
	q, _ := fixture(t)
	m := machine("worker", "fake")
	m.TotalMemoryGB = 64
	m.HostMemoryMeasured = true
	m.HostAvailableMemoryGB = 32
	m.MemoryEnforcement = "memory ceilings enforced (cgroup v2)"
	m.HostMemoryBudgetGB, m.MemoryCeilingSlackGB = 16, 0.1
	check(t, q, m, nil)
	if err := q.update(func() error {
		q.s.Policies = map[string]ProjectPolicy{"test": {AllowedMachines: []string{m.ID}}}
		live := q.touchMachine(m.ID)
		live.Gone, live.Leaving, live.Recovering = true, true, true
		live.CPUCapacityReason = "CPU allowance awaiting worker acknowledgement"
		live.CapabilityProfile.Availability = &Availability{Available: false, Reason: "owner active"}
		policy := q.s.HostMaintenance[hostID(live)]
		policy.Mode = "disabled"
		budget := 4
		policy.CPUBudgetCores = &budget
		q.s.HostMaintenance[hostID(live)] = policy
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	s := Spec{Name: "profile", Project: "test", Class: "experiment", RequireTarget: true, Targets: []ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}, Run: RunSpec{Command: []string{"true"}}, Needs: ResourceNeeds{CPUCores: 1, MemoryGB: 1}}
	for _, mode := range []string{"", "auto"} {
		s.Needs.Memory = mode
		if mode == "auto" {
			s.Needs.MemoryGB = 0
		}
		j := submit(t, q, s)
		if j.State != "queued" {
			t.Fatal("temporary hold did not queue", j)
		}
	}
	s.Needs.CPUCores = 8 // Physical capacity fits, but the persistent allowance does not.
	if _, err := q.Submit(s); err == nil {
		t.Fatal("permanent capacity mismatch accepted")
	}
	if q.s.Machines[m.ID].CapabilityProfile.Availability.Available {
		t.Fatal("qualification modified live owner availability")
	}
}
