package myce

import (
	"context"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPlacementNoticeWaitAndSingleClaim(t *testing.T) {
	q, clock := fixture(t)
	m := measuredCPUWorker("idle-worker", 8, 24)
	m.ToolInventory = map[string][]string{"": {"sh"}}
	check(t, q, m, nil)
	s := cpuSpec(1, 1)
	s.Needs.Tools = []string{"required-tool"}
	s.SubmissionKey = "initial"
	j := submit(t, q, s)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	client := Client{Token: "fixture"}
	server := httptest.NewServer(API{Queue: q, Token: client.Token}.Handler())
	defer server.Close()
	client.URL = server.URL
	ctx := context.Background()
	status, err := client.GetJobForStatus(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	n := status.PlacementNotice
	if n == nil || !slices.Equal(n.Settings, []string{"needs.tools"}) || !slices.Equal(n.IdleHosts, []string{m.ID}) ||
		!strings.Contains(n.Fix, "required-tool") || !strings.Contains(n.Fix, "submission_key") ||
		!strings.Contains(n.Requeue, "myce cancel --wait '"+j.ID+"' && myce submit") {
		t.Fatalf("missing actionable placement notice: %+v", n)
	}
	batch, err := client.WaitBatch(ctx, []string{j.ID}, nil, 0)
	if err != nil || len(batch.Jobs) != 1 || batch.Jobs[0].PlacementNotice == nil || batch.Jobs[0].PlacementNotice.String() != n.String() {
		t.Fatal("notice missing from wait", batch, err)
	}
	first := batch.Jobs[0].Revision
	for _, want := range []struct {
		binding string
		allowed bool
	}{{"first-binding", true}, {"second-binding", false}} {
		claim, err := client.ChangeCompletion(ctx, j.ID, CompletionRequest{Operation: "claim_placement", DeliveryID: want.binding})
		if err != nil || claim.Allowed != want.allowed {
			t.Fatal("wrong claim decision", claim, err)
		}
		clock.Advance(time.Second)
		check(t, q, m, nil)
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
		batch, err := client.WaitBatch(ctx, []string{j.ID}, nil, 0)
		if err != nil || len(batch.Jobs) != 1 || batch.Jobs[0].Revision != first {
			t.Fatal("unchanged wait issued another notice", batch, err)
		}
	}
	m.ToolInventory[""] = append(m.ToolInventory[""], "required-tool")
	got := check(t, q, m, nil).Job
	if got == nil || got.ID != j.ID {
		t.Fatal("corrected worker cannot take the original job", got)
	}
}

func TestPlacementNoticeReplayWorkerLocalBacklog(t *testing.T) {
	q, clock := fixture(t)
	shared := sharedHostFixture(t, q)
	shared.CapabilityProfile.OS, shared.CapabilityProfile.Arch = "darwin", "arm64"
	shared.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	if _, err := q.ChangeHostMaintenance(shared.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	check(t, q, shared, nil)
	a, b := measuredCPUWorker("dedicated-a", 8, 24), measuredCPUWorker("dedicated-b", 8, 24)
	for _, m := range []*Machine{&a, &b} {
		m.CapabilityProfile.OS, m.CapabilityProfile.Arch = "darwin", "arm64"
		check(t, q, *m, nil)
	}
	s := cpuSpec(1, 1)
	s.Class, s.Priority = "test", ""
	s.AllowedMachines = []string{shared.ID}
	s.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
	s.Run.Command = []string{"sh", "-c", `tool --input="/fixture/input" >/fixture/output`}
	var ids []string
	for range 9 {
		ids = append(ids, submit(t, q, s).ID)
	}
	if err := q.update(func() error {
		for _, id := range ids {
			q.recordSharedHostAvoidance(q.s.Jobs[id], q.s.Machines[shared.ID], clock.Now().Add(-time.Minute), "shared host owner scheduling latency")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []Machine{shared, a, b} {
		if got := check(t, q, m, nil).Job; got != nil {
			t.Fatal("worker-local paths escaped the available route during backoff", got.ID)
		}
	}
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		j := job(t, q, id)
		n := j.PlacementNotice
		if j.State != "queued" || n == nil || !slices.Equal(n.Settings, []string{"allowed_machines"}) ||
			!slices.Equal(n.IdleHosts, []string{a.ID, b.ID}) || !strings.Contains(n.Fix, "Stage") ||
			strings.Contains(n.String(), "/fixture/") {
			t.Fatalf("job %s did not get private, actionable staging guidance: %+v", id, n)
		}
	}
}
