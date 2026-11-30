package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestReviewScopedSubmitRequiresAuthorizedHostResources(t *testing.T) {
	ctx := context.WithValue(t.Context(), scopedCredentialKey{}, &scopedCredential{
		project: "alpha", grants: queueSubmit, revoked: make(chan struct{}),
	})
	for _, test := range []struct {
		name string
		edit func(*Spec)
	}{
		{"default plain isolation", func(s *Spec) { s.Isolation = "" }},
		{"explicit unsandboxed isolation", func(s *Spec) { s.Isolation, s.Reason = "unsandboxed", "fixture" }},
		{"server-side lock", func(s *Spec) { s.Environment = Environment{LockFile: "fixture/requirements.txt", Python: "3.12"} }},
		{"legacy shared storage input", func(s *Spec) { s.Inputs = map[string]string{"input": "fixture/input"} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := spec("experiment")
			s.Project, s.Isolation = "alpha", "ci"
			test.edit(&s)
			requireScopeStatus(t, authorizeScopedSpec(ctx, s), http.StatusForbidden)
		})
	}
}

func TestReviewScopedControlReturnsReceipt(t *testing.T) {
	q, _, owner := retentionFixture(t)
	controller, _ := issueTestCredential(t, owner, "alpha", "control")
	s := spec("experiment")
	s.Project = "alpha"
	j := submit(t, q, s)
	var reply struct {
		State         string `json:"state"`
		PauseRevision uint64 `json:"pause_revision"`
		Spec          struct {
			Run json.RawMessage `json:"run"`
		} `json:"spec"`
	}
	if err := controller.Call(t.Context(), http.MethodPost, "/api/jobs/"+j.ID+"/pause", PauseJobRequest{Reason: "fixture"}, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.State != "paused" || reply.PauseRevision == 0 {
		t.Fatal("control reply omitted the new state or pause revision")
	}
	if len(reply.Spec.Run) != 0 && string(reply.Spec.Run) != "{}" && string(reply.Spec.Run) != "null" {
		t.Fatal("control-only response includes the execution payload")
	}
}

func TestReviewScopedDownloadDisallowsStorage(t *testing.T) {
	_, _, owner, _, _, output := scopedFileFixture(t)
	reader, _ := issueTestCredential(t, owner, "owner", "read")
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, reader.URL+"/api/files/blobs/"+output.SHA256, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+reader.Token)
	resp, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("own-project download returned HTTP %d", resp.StatusCode)
	}
	if !strings.Contains(resp.Header.Get("Cache-Control"), "no-store") {
		t.Fatalf("scoped download Cache-Control = %q, want no-store", resp.Header.Get("Cache-Control"))
	}
}

func TestReviewScopedJobReadRechecksRevocation(t *testing.T) {
	q, _, _ := retentionFixture(t)
	s := spec("experiment")
	s.Project = "alpha"
	j := submit(t, q, s)
	revoked := make(chan struct{})
	ctx := context.WithValue(t.Context(), scopedCredentialKey{}, &scopedCredential{
		project: s.Project, grants: queueRead, revoked: revoked,
	})
	if err := q.authorizeScopedJobs(ctx, []string{j.ID}); err != nil {
		t.Fatal(err)
	}
	close(revoked)
	requireScopeStatus(t, q.authorizeScopedJobs(ctx, []string{j.ID}), http.StatusUnauthorized)
}
