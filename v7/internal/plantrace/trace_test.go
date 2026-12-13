package plantrace

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPrivateFrames(t *testing.T) {
	key := contract.RouteKey{Machine: "a", Variant: 1}
	job := contract.JobView{ID: "j", Allowed: []string{}, YieldTo: "head",
		Estimates: map[contract.RouteKey]contract.Estimate{key: {PeakHost: 8, HostSource: contract.MemoryLearned}},
		Variants:  []contract.Variant{{Environment: &contract.EnvironmentRecipe{Key: "recipe", Files: map[string][]byte{"lock": []byte("private")}}}}}
	event := Event{At: time.Unix(1, 0), Plan: &Decision{Input: contract.Snapshot{Jobs: []contract.JobView{job}}}}
	r := New()
	// Saturate the writer before it starts. The extra event must not block.
	for range cap(r.events) + 1 {
		r.Record(event)
	}
	r.Close()
	var buf bytes.Buffer
	if err := r.Write(&buf, MaxBytes); err != nil {
		t.Fatal(err)
	}
	if job.Variants[0].Environment.Files == nil {
		t.Fatal("recording changed live recipe")
	}
	for i := range cap(r.events) {
		e, err := Read(&buf)
		if err != nil || e.Sequence != uint64(i+1) {
			t.Fatalf("frame %d: %v", i, err)
		}
		got := e.Plan.Input.Jobs[0]
		if got.Allowed == nil || got.YieldTo != "head" || got.Estimates[key].HostSource != contract.MemoryLearned || got.Variants[0].Environment.Files != nil {
			t.Fatal("lost a scheduling input or retained file content")
		}
	}
	if _, err := Read(&buf); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	r = New()
	r.Record(event)
	r.Close()
	if err := r.Write(&buf, 1); !errors.Is(err, io.ErrShortWrite) || buf.Len() != 0 {
		t.Fatal("recording exceeded its byte limit")
	}
}
