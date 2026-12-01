package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

// A cancelled wait isn't collection: detached owners retain the automatic wake.
func TestCompletionTimedOutWaitKeepsWake(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	j := waitSubmit(t, q)
	server := httptest.NewServer(myce.API{Queue: q, Token: "fixture"}.Handler())
	defer server.Close()
	c := myce.Client{URL: server.URL, Token: "fixture", Clock: clock}
	err := waitJobs(context.Background(), c, []string{j.ID}, time.Second, io.Discard, io.Discard, clock, func(ctx context.Context, d time.Duration) error { clock.advance(time.Second); return nil })
	if exitCode(err) != 3 {
		t.Fatal(err)
	}
	waitFinish(t, q, clock, true)
	claim, err := c.ChangeCompletion(context.Background(), j.ID, myce.CompletionRequest{Operation: "claim", DeliveryID: "unobserved"})
	if err != nil || !claim.Allowed {
		t.Fatal("timed-out waiter suppressed wake", claim, err)
	}
}

func TestCompletionResultCollectionAfterVerifiedDownload(t *testing.T) {
	root := t.TempDir()
	d, err := myce.StartDev(myce.DevConfig{Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), FileStore: filepath.Join(root, "files"), Checkpoints: filepath.Join(root, "checkpoints"), Token: "fixture", GPU: "cpu", Workers: 1, Interval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	c := d.Client()
	s := myce.Spec{Name: "result", Project: "fixture", SubmissionKey: "result", Run: myce.RunSpec{Command: []string{"sh", "-c", "mkdir second && printf accepted > answer && printf verified > second/detail"}}, Needs: myce.ResourceNeeds{CPUCores: 1, MemoryGB: 1, Platform: myce.Platform{Required: []string{"cpu"}}}}
	manifest, cleanup, err := cli.AttachRunOutputs(&s, []string{"answer", "second/detail"})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if err := c.UploadJobInput(myce.WithFileStoreSubmission(ctx, s), manifest, s.Files[cli.RunOutputManifest]); err != nil {
		t.Fatal(err)
	}
	j, err := c.Submit(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	j, err = c.ObserveSubmitted(ctx, j)
	if err != nil {
		t.Fatal(err)
	}
	if j.Completion == nil || j.Completion.CollectedAt != nil {
		t.Fatal("a read-only wait collected the result")
	}
	// A verified first artifact cannot suppress a wake if another artifact fails.
	blocked := filepath.Join(root, "blocked")
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(blocked, "second"), []byte("occupied"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := fetchResult(ctx, c, j.ID, blocked, 0, "", io.Discard); err == nil {
		t.Fatal("expected failed download")
	}
	if data, err := os.ReadFile(filepath.Join(blocked, "answer")); err != nil || string(data) != "accepted" {
		t.Fatal("expected the first artifact to pass verification", err)
	}
	j, err = c.GetJob(ctx, j.ID)
	if err != nil || j.Completion.CollectedAt != nil {
		t.Fatal("failed download suppressed wake", err)
	}
	out := filepath.Join(root, "accepted")
	if err := fetchResult(ctx, c, j.ID, out, 0, "", io.Discard); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(out, "answer"))
	if err != nil || string(data) != "accepted" {
		t.Fatal("result was not received", err)
	}
	claim, err := c.ChangeCompletion(ctx, j.ID, myce.CompletionRequest{Operation: "claim", DeliveryID: "after-result"})
	if err != nil || claim.Allowed {
		t.Fatal("verified result did not suppress later wake", claim, err)
	}
}

func TestCompletionSameKeyProfileWaitCollectsOriginalJob(t *testing.T) {
	root := t.TempDir()
	d, err := myce.StartDev(myce.DevConfig{Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), FileStore: filepath.Join(root, "files"), Checkpoints: filepath.Join(root, "checkpoints"), Token: "fixture", GPU: "cpu", Workers: 1, Interval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	c := d.Client()
	profiles := filepath.Join(root, ".mycelium", "profiles")
	if err := os.MkdirAll(profiles, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(profiles, "fixture.yaml")
	if err := os.WriteFile(path, []byte("name: fixture\nproject: fixture\nsource: {directory: source}\nrun: {command: [true]}\nneeds: {cpu_cores: 1, memory_gb: 1, platform: cpu}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var receipt strings.Builder
	// Prepare the accepted receipt without starting a detached process. It is
	// unobserved in the queue until the same-key foreground replay below.
	if err := runProfile(ctx, path, []string{}, nil, "same-key", "", "", d.URL, "fixture", &receipt, io.Discard, profileOverrides{Foreground: true}); err != nil {
		t.Fatal(err)
	}
	var r profileReceipt
	if err := json.Unmarshal([]byte(receipt.String()), &r); err != nil {
		t.Fatal(err)
	}
	j, err := c.ObserveSubmitted(ctx, &myce.Job{ID: r.JobID, Spec: r.Spec})
	if err != nil || j.State != "succeeded" {
		t.Fatal(j, err)
	}
	if err := runCommand(ctx, []string{"--profile", path, "--key", "same-key", "--wait", "--queue", d.URL, "--token", "fixture"}, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	j, err = c.GetJob(ctx, r.JobID)
	if err != nil || j.Completion == nil || j.Completion.CollectedAt == nil {
		t.Fatal("same-key replay did not durably collect original job", err)
	}
}
