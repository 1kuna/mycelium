package myce

import (
	"errors"
	"strings"
	"testing"
	"time"
)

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
			if report.Hold == nil || report.Hold.Kind != "waiting_for_room" {
				t.Fatalf("resolve hold = %+v; want waiting_for_room", report.Hold)
			}
			queued, _, _, err := q.jobSnapshotReceipt(j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if queued.Hold == nil || queued.Hold.Kind != "waiting_for_room" {
				t.Fatalf("queued hold = %+v; want waiting_for_room", queued.Hold)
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
