package myce

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestResolveAcceptedProducerDependency(t *testing.T) {
	q, clock, m, producer := fanOutFixture(t, 2)
	if err := q.ConfigureFileStore(q.files.root, 1<<20, true); err != nil {
		t.Fatal(err)
	}
	producer.Outputs = map[string]string{"out": "results"}
	parent := submit(t, q, producer)
	consumer := wholeParentConsumer(producer, parent.ID, false)
	consumer.ExtensionDigest = q.s.Extensions[producer.Extension].Digest
	consumer.Extension = ""

	preview := func(s Spec, detail string) {
		t.Helper()
		before, err := marshalQueueState(t, q)
		if err != nil {
			t.Fatal(err)
		}
		report, resolveErr := q.Resolve(ResolveRequest{Spec: s})
		after, err := marshalQueueState(t, q)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatal("resolve changed jobs, retained refs, or custody")
		}
		if detail == "result_expired" {
			if !isResultExpired(resolveErr) {
				t.Fatalf("expected expired result error, got %+v, %v", report, resolveErr)
			}
			return
		}
		if resolveErr != nil || !report.ObservedAt.Equal(clock.Now()) || len(report.Findings) != 0 ||
			len(report.Targets) != 1 || !report.Targets[0].Eligible {
			t.Fatalf("unexpected resolve report: %+v, %v", report, resolveErr)
		}
		if detail == "" {
			if report.Hold != nil {
				t.Fatalf("accepted output retained a hold: %+v", report.Hold)
			}
		} else if report.Hold == nil || report.Hold.Kind != "upstream" || !strings.Contains(report.Hold.FullText(), detail) {
			t.Fatalf("expected upstream hold mentioning %q, got %+v", detail, report.Hold)
		}
	}

	preview(consumer, "waiting for upstream producer success")
	ref := putPieceTestFile(t, q, "accepted producer output")
	completePiece := func() {
		t.Helper()
		run := check(t, q, m, nil).Job
		if run == nil || run.Batch == nil || run.Batch.Parent != parent.ID {
			t.Fatalf("expected producer piece, got %+v", run)
		}
		clock.Advance(time.Second)
		r := result(run, true)
		r.OutputRefs = FileManifest{"out": ref}
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
	}
	completePiece()
	preview(consumer, "waiting for upstream producer success")
	preview(pieceConsumer(consumer, parent.ID, "item-0"), "")
	completePiece()
	preview(consumer, "")

	// Model a retained success missing the exact mapped result. The other
	// accepted piece still exists, so it cannot satisfy this edge by itself.
	if err := q.update(func() error {
		delete(q.touchJob(parent.ID).FanOut.Results, "item-0")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	preview(consumer, "no accepted output for the mapping")
	if err := q.ConfigureFileRetention(time.Hour); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Hour)
	if err := q.update(func() error {
		q.expireJobFiles(parent.ID, clock.Now())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	preview(consumer, "result_expired")

	check(t, q, m, nil)
	parent = submit(t, q, producer)
	consumer.After.Job = parent.ID
	if err := q.update(func() error {
		p := q.touchJob(parent.ID)
		now := clock.Now()
		p.State, p.FinishedAt = "failed", &now
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	preview(consumer, "did not succeed")

	parent = submit(t, q, producer)
	consumer.After.Job = parent.ID
	if err := q.Cancel(parent.ID); err != nil {
		t.Fatal(err)
	}
	preview(consumer, "cancelled")
}

func TestResolveStoredInputBytesAndStaging(t *testing.T) {
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, false); err != nil {
		t.Fatal(err)
	}
	client := Client{URL: testServerForEnvironments(t, q), Token: "test"}
	source := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(source, []byte("verified input"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.UploadJobInput(context.Background(), source, ref); err != nil {
		t.Fatal(err)
	}
	m := cacheCapacityMachine("reader", 1<<20)
	m.GPU = "cpu"
	check(t, q, m, nil)
	req := ResolveRequest{Spec: cpuResolveSpec()}
	req.Spec.Files = FileManifest{"input.txt": ref}
	req.Spec.SharedInputs = map[string]SharedInput{"data": {SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}}
	before := string(wireJSON(t, q.s))
	var report ResolveReport
	resolve := func(state string) {
		await(t, func() bool {
			report = ResolveReport{}
			if err := client.Call(context.Background(), "POST", "/api/resolve", req, &report); err != nil {
				t.Fatal(err)
			}
			if len(report.FileInputs) != 2 {
				return false
			}
			for _, input := range report.FileInputs {
				if input.State != state {
					return false
				}
			}
			return true
		})
	}
	resolve("ready")
	if len(report.Findings) != 0 {
		t.Fatal(report.Findings)
	}
	if after := string(wireJSON(t, q.s)); after != before {
		t.Fatal("stored-byte inspection mutated queue state")
	}
	// Same-sized corrupt bytes must not inherit readiness from a prior resolve.
	if err := os.WriteFile(q.files.blob(ref), []byte("corrupt! input"), 0600); err != nil {
		t.Fatal(err)
	}
	resolve("needs-staging")
	if resolveFinding(report, "files.input.txt") == nil || resolveFinding(report, "shared_inputs.data") == nil {
		t.Fatalf("bad bytes lack action: %+v", report)
	}
	// Submitter placeholders describe future uploads, never fake store identities.
	req.UnstagedInputs = []string{"files/input.txt", "shared/data"}
	resolve("needs-staging")
	if len(report.Findings) != 0 {
		t.Fatalf("local placeholders misreported as corrupt store bytes: %+v", report)
	}
	if err := os.Remove(q.files.blob(ref)); err != nil {
		t.Fatal(err)
	}
	req.UnstagedInputs = nil
	resolve("needs-staging")
	if resolveFinding(report, "files.input.txt") == nil {
		t.Fatal("missing stored file appeared ready")
	}
}

// #963: a submission holding the shared verification slot made every resolve
// report unknown after the old 25 ms budget. At the real HTTP entry point,
// resolve now waits for the slot and returns verified readiness.
func TestResolveStoredInputsWaitForVerificationSlot(t *testing.T) {
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, false); err != nil {
		t.Fatal(err)
	}
	client := Client{URL: testServerForEnvironments(t, q), Token: "test"}
	source := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(source, []byte("verified under contention"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = client.UploadJobInput(context.Background(), source, ref); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	if q.submitVerificationSlot == nil {
		q.submitVerificationSlot = make(chan struct{}, 1)
	}
	slot := q.submitVerificationSlot
	q.mu.Unlock()
	slot <- struct{}{} // a submission's verification owns the slot
	req := ResolveRequest{Spec: cpuResolveSpec()}
	req.Spec.Files = FileManifest{"input.txt": ref}
	var report ResolveReport
	done := make(chan error, 1)
	go func() { done <- client.Call(context.Background(), "POST", "/api/resolve", req, &report) }()
	// Four old budgets of real time: regression timing, not a product deadline.
	select {
	case err := <-done:
		t.Fatalf("resolve returned while the slot was held: %v %+v", err, report.FileInputs)
	case <-time.After(4 * localObservationBudget):
	}
	<-slot
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(report.FileInputs) != 1 || report.FileInputs[0].State != "ready" {
		t.Fatalf("contended input not verified: %+v", report.FileInputs)
	}
}

func TestResolveFileChecksKeepCompletedResultsAndSlotCustody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		slot := make(chan struct{}, 1)
		inputs := []ResolveFileInput{{State: "unknown"}, {State: "unknown"}, {State: "unknown"}}
		blocked, release := make(chan struct{}), make(chan struct{})
		calls := 0
		check := func(context.Context, FileRef) error {
			calls++
			if calls == 1 {
				return nil
			}
			close(blocked)
			<-release // a syscall that ignores cancellation
			return nil
		}
		done := make(chan struct{})
		go func() { resolveFileChecks(ctx, inputs, []int{0, 1, 2}, check, slot); close(done) }()
		<-blocked
		cancel()
		<-done
		if inputs[0].State != "ready" || inputs[1].State != "unknown" || inputs[2].State != "unknown" {
			t.Fatalf("completed check lost or abandoned check reported: %+v", inputs)
		}
		select {
		case slot <- struct{}{}:
			t.Fatal("slot released while a read was still outstanding")
		default:
		}
		close(release)
		synctest.Wait()
		select {
		case slot <- struct{}{}:
		default:
			t.Fatal("slot not released after the read returned")
		}
	})
}
