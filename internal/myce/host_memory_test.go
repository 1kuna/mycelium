package myce

import (
	"strings"
	"testing"
	"time"
)

func TestHostMemoryModelProductionReclaim(t *testing.T) {
	q, _ := fixture(t)
	model := Model{Name: "speech", Engine: "fake", Path: "weights", Platforms: []string{"fake"}, MemoryGB: 2, HostMemoryGB: 10}
	if err := q.ConfigureModels(ModelConfig{Models: []Model{model}, Idle: time.Hour, Wait: time.Minute}); err != nil {
		t.Fatal(err)
	}
	a, b := machine("a", "fake"), machine("b", "fake")
	for _, m := range []*Machine{&a, &b} {
		m.HostID = "host"
		m.HostMemoryMeasured = true
		m.HostAvailableMemoryGB = 12
		m.ModelURL = "http://worker"
		m.ModelConfigHash = modelConfigHash(q.models)
	}
	check(t, q, a, nil)
	check(t, q, b, nil)
	s := spec("experiment")
	s.Needs.HostMemoryGB = 10
	s.AllowedMachines = []string{"a"}
	submit(t, q, s)
	running := check(t, q, a, nil).Job
	if err := q.addCall(&ModelCall{Model: "speech", Project: "test", Priority: "production", Exclude: "a"}); err != nil {
		t.Fatal(err)
	}
	requireState(t, q, running.ID, "stopping")
	snap, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range snap.Jobs {
		if j.Spec.Name == "model call: speech" && !strings.Contains(j.Reason, "RAM") {
			t.Fatalf("model RAM wait hidden: %s", j.Reason)
		}
	}
}
