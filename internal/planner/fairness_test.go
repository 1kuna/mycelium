package planner

import (
	"slices"
	"testing"
	"time"
)

func TestPlaceRotatesProjectsAfterEachStart(t *testing.T) {
	other := testJob("other", 1)
	other.Project = "another"
	other.QueuedAt = time.Unix(2, 0)
	first, second := testJob("first", 1), testJob("second", 1)
	second.QueuedAt = time.Unix(1, 0)
	priority := testJob("priority", 1)
	priority.Tier = Production
	priority.Fairness = 1000
	priority.QueuedAt = time.Unix(3, 0)
	s := Snapshot{Machines: []Machine{testHost("worker")}, Jobs: []Job{second, other, priority, first}}
	p := Place(s, &testClock{})
	var started []string
	for _, offer := range p.Starts {
		started = append(started, offer.Job)
	}
	if want := []string{"priority", "first", "other", "second"}; !slices.Equal(started, want) {
		t.Fatalf("starts %v, want %v", started, want)
	}

	// A release-only pass removes demand without charging its project a start.
	if got, want := DemandOrder(s.Jobs), []string{"priority", "first", "second", "other"}; !slices.Equal(got, want) {
		t.Fatalf("release order %v, want %v", got, want)
	}
}
