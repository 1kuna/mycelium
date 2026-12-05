package submission

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func TestRetrySupersedingSubmission(t *testing.T) {
	root := submissionFixtureRoot(t)
	source := filepath.Join(root, "source")
	if err := os.Mkdir(source, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "run.sh"), []byte("false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a, err := authoring.DecodeAdapter([]byte(storageAdapterYAML()))
	if err != nil {
		t.Fatal(err)
	}
	p, recipe, err := authoring.SelectEntry(a, "work")
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	q, err := myce.Open(filepath.Join(state, "queue.db"), filepath.Join(state, "checkpoints"), myce.RealClock{}, myce.WithLoopbackReceivers())
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.ConfigureFileStore(filepath.Join(state, "files"), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	checkin := myce.Checkin{AttemptProtocol: "keyed-attempt-v1", Machine: myce.Machine{
		ID: "worker", Session: "session", GPU: "cpu", CPUIsolation: "select-none",
		HostMemoryMeasured: true, HostAvailableMemoryGB: 8,
		CapabilityProfile: &myce.CapabilityProfile{OS: runtime.GOOS, Arch: runtime.GOARCH, MemoryLayout: "separate", LogicalCPUs: 4, SystemMemoryBytes: 8 << 30},
	}}
	if _, err := q.CheckinKeyed(checkin); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(myce.API{Queue: q, Token: "fixture"}.Handler())
	defer server.Close()
	// Accepts the registration canary. Delivery suppression of superseded
	// jobs is covered where the delivery path runs (internal/myce).
	receiver := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer receiver.Close()
	client := myce.Client{URL: server.URL, Token: "fixture"}
	if _, err := client.RegisterNotifyReceiver(t.Context(), p.Project, "orch", receiver.URL); err != nil {
		t.Fatal(err)
	}
	notifyCtx := myce.WithCompletionTarget(t.Context(), "orch")
	options := Options{Root: root, Entry: p, Recipe: recipe, Key: "original", Address: server.URL, Token: "fixture"}
	run := func() *Receipt {
		t.Helper()
		r, err := Run(notifyCtx, options, io.Discard)
		if err != nil || r.JobID == "" {
			t.Fatalf("run failed: %v", err)
		}
		return r
	}
	original := run()
	if err := q.Cancel(original.JobID); err != nil {
		t.Fatal(err)
	}
	options.Key = "replacement"
	options.Overrides = authoring.SubmissionOverrides{Supersedes: &original.JobID}
	replacement := run()
	offer, err := q.CheckinKeyed(checkin)
	if err != nil || len(offer.Attempts) != 1 || offer.Attempts[0].Job == nil || offer.Attempts[0].Job.ID != replacement.JobID {
		t.Fatalf("replacement was not offered: %+v %v", offer.Attempts, err)
	}
	assigned := offer.Attempts[0].Job
	result := myce.Result{Machine: assigned.Machine, Session: assigned.Session, Execution: myce.Execution{ID: assigned.ID, Attempt: assigned.Attempt}}
	if err := q.Started(result); err != nil {
		t.Fatal(err)
	}
	result.Error = "fixture command failed"
	if err := q.Complete(result); err != nil {
		t.Fatal(err)
	}
	options.Overrides.Supersedes = nil
	_, err = Run(notifyCtx, options, io.Discard)
	if refusalCode(err) != 65 || !strings.Contains(err.Error(), `--supersedes "`+original.JobID+`"`) {
		t.Fatalf("conflict must identify the saved supersedes value: %v", err)
	}
	options.Overrides.Supersedes = &original.JobID
	if got := run(); got.JobID != replacement.JobID || got.Status != "failed" {
		t.Fatalf("same intent must recover the failed job: %+v", got)
	}
	options.Key = "retry"
	options.Overrides = authoring.SubmissionOverrides{Supersedes: &replacement.JobID}
	retry := run()
	if retry.JobID == replacement.JobID || retry.Spec.Supersedes != replacement.JobID || retry.Status != "queued" || run().JobID != retry.JobID {
		t.Fatalf("new key must create one linked retry: %+v", retry)
	}
	failed, err := client.GetJob(t.Context(), replacement.JobID)
	if err != nil || failed.Notify == nil || failed.Notify.State != "superseded" || failed.Completion != nil {
		t.Fatalf("retry must supersede the failed completion: %+v %v", failed.Notify, err)
	}
}

func TestEntryQueueFailurePersistsIntent(t *testing.T) {
	root := submissionFixtureRoot(t)
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	a, err := authoring.DecodeAdapter([]byte(storageAdapterYAML()))
	if err != nil {
		t.Fatal(err)
	}
	p, recipe, err := authoring.SelectEntry(a, "work")
	if err != nil {
		t.Fatal(err)
	}
	var preflights atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/files/preflight" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if preflights.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			io.WriteString(w, `{"code":"internal"}`)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"code":"file_store_unavailable"}`)
	}))
	options := Options{Root: root, Entry: p, Recipe: recipe, Key: "stable", Token: "fixture", Address: server.URL}
	defer server.Close()
	receipts := filepath.Join(root, ".mycelium", "receipts")
	abandoned := filepath.Join(receipts, ".prepare-abandoned")
	if err := os.MkdirAll(abandoned, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(abandoned, "source.tar"), []byte("disposable staging"), 0600); err != nil {
		t.Fatal(err)
	}
	// A held submission lock is waited for until the caller's deadline, then
	// refused naming the holder (#1383).
	held, err := WaitLock(t.Context(), filepath.Join(receipts, "submit.lock"), nil, "fixture holder", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	short, cancelShort := context.WithTimeout(t.Context(), 200*time.Millisecond)
	var waitLog bytes.Buffer
	_, err = Run(short, options, &waitLog)
	cancelShort()
	if refusalCode(err) != 75 || !strings.Contains(err.Error(), "submission_busy") || !strings.Contains(err.Error(), "fixture holder") || !strings.Contains(waitLog.String(), "fixture holder") {
		t.Fatal("held lock not waited for and named", err, waitLog.String())
	}
	held.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	receipt, err := Run(ctx, options, io.Discard)
	if refusalCode(err) != 69 || receipt == nil {
		t.Fatal("failed submission did not return its intent", err)
	}
	if count := preflights.Load(); count != 2 || ctx.Err() != nil {
		t.Fatalf("preflight made %d requests, want one transient retry before the storage refusal (context: %v)", count, ctx.Err())
	}
	if receipt.Key != "stable" || receipt.JobID != "" || receipt.Status != "intent" {
		t.Fatal("lost intent", receipt)
	}
	var saved Receipt
	if err = ReadJSON(filepath.Join(root, ".mycelium", "receipts", authoring.Digest([]string{p.Project, "stable"}), "receipt.json"), &saved); err != nil || len(saved.Spec.Run.Command) == 0 {
		t.Fatal("intent not persisted", err)
	}
	if _, err = os.Stat(abandoned); !os.IsNotExist(err) {
		t.Fatal("stale preparation retained", err)
	}
	options.Key = ""
	generated, err := Run(t.Context(), options, io.Discard)
	if refusalCode(err) != 69 || generated == nil {
		t.Fatal("automatic intent missing", err)
	}
	if err = os.Chmod(receipts, 0500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(receipts, 0700)
	adopted, err := Run(t.Context(), options, io.Discard)
	if refusalCode(err) != 69 || adopted == nil || adopted.Key != generated.Key {
		t.Fatal("existing automatic key was not adopted", adopted, err)
	}
}

func TestEntrySubmissionRejectionCause(t *testing.T) {
	root := submissionFixtureRoot(t)
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "source", "run.sh"), []byte("true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	data := strings.Replace(storageAdapterYAML(), "    checks: {result: [test, -s, result]}\n", "    after: {job: missing-producer, outputs: {input: result}}\n", 1)
	a, err := authoring.DecodeAdapter([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	p, frozen, err := authoring.SelectEntry(a, "work")
	if err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	db := filepath.Join(state, "queue.db")
	q, err := myce.Open(db, filepath.Join(state, "checkpoints"), myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.ConfigureFileStore(db+".files", 1<<20, true); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(myce.API{Queue: q, Token: "rejection-token"}.Handler())
	defer server.Close()
	client := myce.Client{URL: server.URL, Token: "rejection-token"}
	var report myce.ResolveReport
	err = client.Call(context.Background(), "POST", "/api/resolve", myce.ResolveRequest{Spec: p.Spec}, &report)
	var refusal *myce.HTTPError
	if !errors.As(err, &refusal) || refusal.Code != "job_files_invalid" || !strings.Contains(refusal.Message, "after.job must be a full producer job ID") {
		t.Fatal("resolve API/client hid the dependency cause", err)
	}
	var diagnostics bytes.Buffer
	receipt, err := Run(t.Context(), Options{
		Root: root, Entry: p, Recipe: frozen, Key: "rejected", Address: server.URL, Token: "rejection-token",
	}, &diagnostics)
	want := "after.job must be a full producer job ID in the same project"
	if refusalCode(err) != 65 || !strings.Contains(err.Error(), "submission_rejected: job_files_invalid: "+want) || receipt == nil {
		t.Fatal("submission lost the typed cause or receipt", err, &diagnostics)
	}
	var saved Receipt
	if err := ReadJSON(filepath.Join(root, ".mycelium", "receipts", authoring.Digest([]string{p.Project, "rejected"}), "receipt.json"), &saved); err != nil {
		t.Fatal(err)
	}
	if receipt.RefusalCode != "job_files_invalid" || !strings.Contains(receipt.RefusalReason, want) || saved.RefusalReason != receipt.RefusalReason || saved.RefusalCode != receipt.RefusalCode || receipt.JobID != "" {
		t.Fatal("returned and saved rejection differ", receipt, saved)
	}
	path := filepath.Join(root, ".mycelium", "receipts", "submit.lock")
	if b, err := os.ReadFile(path); err != nil || len(b) != 0 {
		t.Fatal("rejected submission left a stale holder", string(b), err)
	}
	lock, err := Lock(path)
	if err != nil {
		t.Fatal("rejected submission retained the flock", err)
	}
	lock.Close()
}
