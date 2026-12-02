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

func TestMaintenanceResumeKeepsItsTurnWithinTier(t *testing.T) {
	resume, next := testJob("resume", 1), testJob("next", 1)
	resume.QueuedAt, resume.MaintenanceResume = time.Unix(1, 0), true
	for _, project := range []string{resume.Project, "other"} {
		next.Project = project
		got := DemandOrder([]Job{next, resume})
		if got[0] != resume.ID || !Precedes(resume, next) {
			t.Fatalf("project %q changed the maintenance resume turn: %v", project, got)
		}
	}
}

// MY-70: within a tier a higher rank (project weight) starts first whatever
// its recent use or age; equal ranks still share by fairness.
func TestRankOrdersProjectsWithinTier(t *testing.T) {
	high, low, peer := testJob("high", 1), testJob("low", 1), testJob("peer", 1)
	high.Project, low.Project, peer.Project = "high", "low", "peer"
	high.Rank, low.Rank, peer.Rank = 4, 1, 1
	high.Fairness, high.QueuedAt = 10, time.Unix(3, 0)
	low.Fairness, low.QueuedAt = 0, time.Unix(1, 0)
	peer.Fairness, peer.QueuedAt = 1, time.Unix(0, 0)
	if got, want := DemandOrder([]Job{low, peer, high}), []string{"high", "low", "peer"}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
	if !Precedes(high, low) || Precedes(low, high) || !Precedes(low, peer) {
		t.Fatal("pairwise order disagrees with rank, then fairness")
	}
}
