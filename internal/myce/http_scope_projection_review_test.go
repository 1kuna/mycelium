package myce

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestReviewScopedJobProjectionOmitsOtherProjectDiagnostics(t *testing.T) {
	q, _ := fixture(t)
	running := spec("experiment")
	running.Project, running.Resumable = "bravo", false
	other := submit(t, q, running)
	worker := machine("fixture-worker", "fake")
	if offer := check(t, q, worker, nil).Job; offer == nil || offer.ID != other.ID {
		t.Fatal("fixture did not reserve capacity for the other project")
	}
	queued := spec("experiment")
	queued.Project = "alpha"
	own := submit(t, q, queued)

	owner, _, err := q.jobSnapshotRead(own.ID, t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if owner.DeadlineGuidance == nil || !strings.Contains(strings.Join(owner.DeadlineGuidance.Blockers, "\n"), other.ID) {
		t.Fatal("fleet-owner fixture lacks the expected scheduling diagnostic")
	}
	ctx := context.WithValue(t.Context(), scopedCredentialKey{}, &scopedCredential{
		project: own.Spec.Project, grants: queueRead, revoked: make(chan struct{}),
	})
	project, _, err := q.jobSnapshotRead(own.ID, ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(project)
	if err != nil {
		t.Fatal(err)
	}
	if project.ID != own.ID || project.Spec.Project != own.Spec.Project {
		t.Fatal("project receipt lost its job identity")
	}
	if strings.Contains(string(data), other.ID) {
		t.Fatal("project receipt contains a scheduling diagnostic naming another project's job")
	}
}
