package myce

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOutputDeliveryVerifiedStoreUsesManagedRetention(t *testing.T) {
	q, clock := fixture(t)
	original := deliveryAssignment(t, q) // Default assignment has no workdir.
	prepared := cloneJob(original)
	prepared.Spec.Run.Workdir = t.TempDir()
	if err := os.WriteFile(filepath.Join(prepared.Spec.Run.Workdir, "out.txt"), []byte("accepted output"), 0600); err != nil {
		t.Fatal(err)
	}
	// A relative cleanup path previously deleted an unrelated directory here.
	t.Chdir(t.TempDir())
	unrelated := filepath.Join(".myce-result-spool", "unrelated")
	if err := os.MkdirAll(filepath.Dir(unrelated), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unrelated, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	w := recoveryWorker(t)
	w.Client, w.Clock, w.Machine = deliveryClient(t, q), clock, machine(prepared.Machine, "fake", prepared.Session)
	w.control, w.LogRetention = &processControl{}, testLogRetention
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	r, err := w.finishFileResult(prepared, result(&prepared, true), store.dir)
	if err != nil {
		t.Fatal(err)
	}
	store.state.Job, store.state.Result, store.state.Session = &prepared, &r, prepared.Session
	actor := &attemptSupervisor{store: store, job: *original, worker: w, connected: true, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	actor.run(ctx)
	_, _, finished, err := actor.snapshot()
	if err != nil || !finished || store.state.Job != nil || job(t, q, prepared.ID).State != "succeeded" {
		t.Fatalf("accepted actor did not finish: finished=%t err=%v state=%+v", finished, err, store.state)
	}
	spool := filepath.Join(attemptPublicationRoot(prepared, store.dir), "outputs")
	if got := job(t, q, prepared.ID); !deliveryPending(got) || store.state.PublishedAttempt != nil {
		t.Fatalf("expected pending NAS delivery without a local cleanup marker: delivery=%+v marker=%+v", got.Delivery, store.state.PublishedAttempt)
	}
	retain := func() error { return w.retainWorkerFiles(ctx, store.dir, clock.Now()) }
	if err := retain(); err != nil {
		t.Fatal("pending delivery retention:", err)
	}
	if _, err := os.Stat(filepath.Join(spool, "outputs.json")); err != nil {
		t.Fatal("pending delivery lost its spool:", err)
	}
	awaitDeliveryState(t, q, prepared.ID, "verified")
	if err := retain(); err != nil {
		t.Fatal("managed cleanup did not recover", err)
	}
	if _, err := os.Stat(spool); !os.IsNotExist(err) {
		t.Fatal("owned accepted spool retained", err)
	}
	if data, err := os.ReadFile(unrelated); err != nil || string(data) != "keep" {
		t.Fatal("unrelated spool deleted", err)
	}
}
