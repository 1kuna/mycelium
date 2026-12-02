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
	// A higher-ranked project starts first within its tier despite more use and age (MY-70).
	ranked := testJob("ranked", 1)
	ranked.Project, ranked.Rank, ranked.Fairness, ranked.QueuedAt = "ranked", 4, 500, time.Unix(4, 0)
	s := Snapshot{Machines: []Machine{testHost("worker")}, Jobs: []Job{second, other, ranked, priority, first}}
	p := Place(s, &testClock{})
	var started []string
	for _, offer := range p.Starts {
		started = append(started, offer.Job)
	}
	if want := []string{"priority", "ranked", "first", "other"}; !slices.Equal(started, want) {
		t.Fatalf("starts %v, want %v", started, want)
	}

	// A release-only pass removes demand without charging its project a start.
	if got, want := DemandOrder(s.Jobs), []string{"priority", "ranked", "first", "second", "other"}; !slices.Equal(got, want) {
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
