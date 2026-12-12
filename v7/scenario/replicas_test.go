package scenario

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func replicaSpec(key string) contract.Spec {
	s := keyed(xpuJob("serve", "interactive", ""), key)
	s.Preemptible = true
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "first"}, {Key: "second"}}}
	return s
}

func TestReplicaAdmission(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	const path = "/api/jobs/replicas"
	s := replicaSpec("pool")
	prod := f.submit(xpuJob("prod", "production", ""))
	f.until("production holds one card", m.runsAny(prod.ID))
	f.step()
	status, body := f.call("POST", path, s)
	var refusal contract.APIError
	if status != 409 || json.Unmarshal(body, &refusal) != nil || refusal.Code != "replica_capacity" ||
		refusal.Available == nil || *refusal.Available != 1 || !strings.Contains(refusal.Message, "production") {
		t.Fatalf("capacity response %d %s", status, body)
	}
	view, err := f.node.Queue.View(f.ctx)
	if err != nil || len(view.Jobs) != 1 || m.stopped(prod.ID) != nil {
		t.Fatalf("refused request changed the fleet: %d jobs, %v", len(view.Jobs), err)
	}
	if err := m.exit(prod.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.step()
	submit := func() contract.Job {
		status, body := f.call("POST", path, s)
		var j contract.Job
		if status != 200 || json.Unmarshal(body, &j) != nil || j.FanOut == nil || len(j.FanOut.Children) != 2 {
			t.Fatalf("submit %d %s", status, body)
		}
		return j
	}
	parent := submit()
	first, second := parent.FanOut.Children[0], parent.FanOut.Children[1]
	both := func() bool { return m.runs(first) && m.runs(second) }
	f.until("both replicas start", both)
	f.step()
	f.restart()
	m.checkin()
	if submit().ID != parent.ID {
		t.Fatal("lost binding on restart")
	}
	if code, _ := f.call("POST", "/api/jobs", s); code != 409 {
		t.Fatal("ordinary submit adopted a replica key")
	}
	incoming := f.submit(xpuJob("incoming", "production", ""))
	f.until("one replica drains", func() bool { return m.stopped(first) != nil || m.stopped(second) != nil })
	victim := first
	if m.stopped(second) != nil {
		victim = second
	}
	if d := m.stopped(victim); d.Cause != contract.StopPreempt || d.Grace <= 0 || m.runs(incoming.ID) {
		t.Fatalf("preemption before release: %+v", d)
	}
	if err := m.exit(victim, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts", m.runsAny(incoming.ID))
	if err := m.exit(incoming.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("resident returns", both)
	if j := f.job(victim); j.Attempt != 2 || j.Losses != 0 || j.InfrastructureRetries != 0 {
		t.Fatalf("return attempt %d, losses %d, retries %d", j.Attempt, j.Losses, j.InfrastructureRetries)
	}
}

func TestReplicaAdmissionConcurrent(t *testing.T) {
	f := newFleet(t, xpuHost)
	outcomes := make(chan error, 2)
	for _, key := range []string{"a", "b"} {
		go func() {
			_, err := f.node.Queue.Submit(f.ctx, contract.SubmitRequest{Spec: replicaSpec(key), Replicas: true})
			outcomes <- err
		}()
	}
	var granted int
	for range 2 {
		err := <-outcomes
		if err == nil {
			granted++
			continue
		}
		var refusal *contract.APIError
		if !errors.As(err, &refusal) || refusal.Code != "replica_capacity" || refusal.Available == nil || *refusal.Available != 0 {
			t.Errorf("unexpected admission refusal: %v", err)
		}
	}
	if granted != 1 {
		t.Fatalf("%d grants for two competing pools", granted)
	}
}
