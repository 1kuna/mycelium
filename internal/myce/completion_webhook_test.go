package myce

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCompletionWebhookProjectAndDurableRetry(t *testing.T) {
	q, clock := fixture(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "webhooks")
	const receiver = "https://fixture.invalid/private-credential"
	if err := os.WriteFile(path, []byte(`{"alpha":{"orchestrator":"`+receiver+`","alternate":"https://fixture.invalid/other"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := q.ConfigureCompletionWebhooks(path); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "fixture"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "fixture"}
	ctx := WithCompletionTarget(t.Context(), "orchestrator")
	s := spec("experiment")
	s.Project, s.SubmissionKey = "other", "notified"
	_, err := client.Submit(ctx, s)
	submissionError(t, err, http.StatusBadRequest, "completion_target_unknown")
	s.Project = "alpha"
	j, err := client.Submit(ctx, s)
	if err != nil || j.Completion == nil || j.Completion.WebhookTarget != "orchestrator" {
		t.Fatalf("target did not bind: %v", err)
	}
	if replay, err := client.Submit(ctx, s); err != nil || replay.ID != j.ID {
		t.Fatalf("keyed replay did not preserve the job: %v", err)
	}
	_, err = client.Submit(WithCompletionTarget(ctx, "alternate"), s)
	submissionError(t, err, http.StatusConflict, "completion_target_conflict")
	public, err := client.GetJob(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(public)
	if err != nil || strings.Contains(string(data), receiver) || strings.Contains(string(data), "private-credential") {
		t.Fatal("job status exposed receiver credentials")
	}
	completionTerminal(t, q, j)
	first, dest, err := q.claimCompletionWebhook(ctx, j.ID)
	if err != nil || dest != receiver || first.ID == "" || first.JobID != j.ID || first.State != "succeeded" {
		t.Fatalf("terminal job did not claim a webhook: %+v, %v", first, err)
	}
	if err := q.recordCompletionWebhook(ctx, first, false); err != nil {
		t.Fatal(err)
	}
	q = reopenCancellationQueue(t, q, clock)
	if err := q.ConfigureCompletionWebhooks(path); err != nil {
		t.Fatal(err)
	}
	if _, dest, err := q.claimCompletionWebhook(ctx, j.ID); err != nil || dest != "" {
		t.Fatal("retry became eligible before its persisted delay")
	}
	clock.Advance(5 * time.Second)
	retry, dest, err := q.claimCompletionWebhook(ctx, j.ID)
	if err != nil || dest != receiver || retry.ID != first.ID {
		t.Fatal("retry lost its delivery identity after reopening")
	}
	if err := q.recordCompletionWebhook(ctx, retry, true); err != nil {
		t.Fatal(err)
	}
	if _, dest, err := q.claimCompletionWebhook(ctx, j.ID); err != nil || dest != "" {
		t.Fatal("acknowledged webhook became eligible again")
	}
}
