package myce

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func incidentAllowance(t *testing.T, q *Queue, m *Machine, gb float64) {
	t.Helper()
	// Reports cannot change the queue-owned allowance after registration.
	// Replay the operator update and worker acknowledgement before resuming.
	for _, request := range []HostMaintenanceRequest{{Action: "drain"}, {Action: "budget", MemoryBudgetGB: &gb}} {
		if _, err := q.ChangeHostMaintenance(hostID(m), request); err != nil {
			t.Fatal(err)
		}
	}
	m.HostMemoryBudgetGB = gb
	check(t, q, *m, nil)
	if _, err := q.ChangeHostMaintenance(hostID(m), HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
}

func incidentPeer(t *testing.T, q *Queue, m *Machine, id string) Machine {
	t.Helper()
	peer := cloneMachine(m)
	peer.ID, peer.HostID, peer.Session = id, id, "session-"+id
	// Qualification is host-bound; copying another host's verdict does not
	// make this peer an eligible alternative, even with identical hardware.
	for i, old := range peer.ExtensionReports {
		e, err := q.extensionByDigest(old.Digest)
		if err != nil {
			t.Fatal(err)
		}
		r := newExtensionReport(e, &peer, old.Work)
		r.Setup, r.Qualified, r.CheckID = true, true, "peer-check"
		peer.ExtensionReports[i] = r
	}
	return peer
}

func TestHealthIncidentHealthyDemandLeavesNoHistory(t *testing.T) {
	q, _, m, s := observationFixture(t)
	s.Needs.Memory = "auto"
	for i := range 8 {
		s.Name = fmt.Sprintf("healthy-%d", i)
		j := submit(t, q, s)
		if err := q.Cancel(j.ID); err != nil {
			t.Fatal(err)
		}
		check(t, q, m, nil)
	}
	for key := range q.s.Health.Conditions {
		if strings.HasPrefix(key, "learned-envelope/") {
			t.Fatal("healthy demand retained a condition", key)
		}
	}
}

func TestHealthIncidentLearnedEnvelopeHealthyExclusions(t *testing.T) {
	for _, history := range []string{"cold", "fitting peer", "wrong platform"} {
		t.Run(history, func(t *testing.T) {
			q, clock, m, s := observationFixture(t)
			if history != "cold" {
				first := startObservation(t, q, m, s)
				clock.Advance(time.Second)
				r := result(&first, true)
				peak := 22.0
				r.MemoryPeak = &AttemptMemoryPeak{HostGB: &peak}
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
			}
			incidentAllowance(t, q, &m, 24)
			s.Needs.Memory, s.RequireTarget = "auto", true
			if history == "fitting peer" {
				peer := incidentPeer(t, q, &m, "peer")
				peer.HostMemoryBudgetGB, peer.HostAvailableMemoryGB = 64, 64
				peer.CapabilityProfile.SystemMemoryBytes = 64 << 30
				check(t, q, peer, nil)
			}
			if history == "wrong platform" {
				s.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
				s.RequirementReasons = map[string]string{"target": "architecture: this invocation requires Apple silicon"}
			}
			_, err := q.Submit(s)
			if (err != nil) != (history == "wrong platform") {
				t.Fatal("unexpected admission result", err)
			}
			if events := alertsOf(q, "learned_envelope_exceeds_allowances"); len(events) != 0 {
				t.Fatal("healthy or ineligible history became a learned sizing incident", events)
			}
		})
	}
}
