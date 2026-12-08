package myce

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

func TestLocalFilesRestoreSurvivesQueueRestart(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
		WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), 128<<20, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	first, _ := fileGenerationAssignment(t, q)
	save := writeFileGeneration(t, first, 1)
	if _, err := localWorker(t, q, first).publishAttemptCheckpoint(t.Context(), first, t.TempDir(), ""); err != nil {
		t.Fatal(err)
	}
	if err := q.update(func() error {
		q.requeue(q.touchJob(first.ID), "fixture relocation", false)
		q.touchMachine(first.Machine).Leaving = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	w := recoveryWorker(t)
	w.Machine.Capabilities = append(w.Machine.Capabilities, localFilesProtocol)
	next := check(t, q, w.Machine, nil).Job
	if next == nil || next.ID != first.ID || next.Attempt != first.Attempt+1 || next.ResumeFiles == nil {
		t.Fatalf("missing resume assignment: %+v", next)
	}
	next.Checkpoint = filepath.Join(t.TempDir(), "restore")
	started := filepath.Join(t.TempDir(), "resumed")
	next.Spec.Run.Command = []string{"sh", "-ec", `test -s "$MYCE_CHECKPOINT_DIR/generation-1/model.bin"; echo "$MYCE_ATTEMPT" > "$1"`, "fixture", started}

	handler := API{Queue: q, Token: "test"}.Handler()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	address := server.Listener.Addr().String()
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	var reads atomic.Int32
	var outage time.Time
	w.Clock = clock
	w.Client = Client{URL: server.URL, Token: "test", Clock: clock, Jitter: func() float64 { return 0 },
		HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
			if strings.HasPrefix(r.URL.Path, "/api/files/checkpoint/resume/") && reads.Add(1) == 2 {
				outage = clock.Now()
				server.Close()
			}
			if !outage.IsZero() && strings.HasPrefix(r.URL.Path, "/api/files/checkpoint/resume/") {
				switch reads.Load() {
				case 3:
					return nil, context.DeadlineExceeded
				case 4:
					return nil, syscall.ECONNRESET
				case 5:
					response := httptest.NewRecorder()
					response.WriteHeader(http.StatusBadGateway)
					return response.Result(), nil
				case 6:
					response := httptest.NewRecorder()
					response.WriteHeader(http.StatusServiceUnavailable)
					return response.Result(), nil
				}
			}
			return transport.RoundTrip(r)
		})},
		Pause: func(ctx context.Context, delay time.Duration) error {
			clock.Advance(delay)
			if !outage.IsZero() && clock.Now().Sub(outage) >= 44*time.Second {
				outage = time.Time{}
				listener, err := net.Listen("tcp", address)
				if err != nil {
					return err
				}
				replacement := &http.Server{Handler: handler}
				t.Cleanup(func() { _ = replacement.Close() })
				go func() { _ = replacement.Serve(listener) }()
			}
			return ctx.Err()
		},
	}
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = next.Session
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	p, err := startAfterFixtureInputsContext(t, ctx, w, store, *next)
	if err != nil {
		r := custodianStartFailure(store, *next, err, cancel)
		t.Fatalf("restore did not start the assigned attempt: %v; custodian result: %+v", err, r)
	}
	select {
	case done := <-p.done:
		if done.err != nil || !done.result.Success || !attemptRecordFor(next, w.Machine.ID).ownsResult(&done.result) {
			t.Fatalf("resumed payload failed: %+v, %v", done.result, done.err)
		}
		if err := q.Complete(done.result); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for name, ref := range save.Files {
		if err := verifyFile(ctx, filepath.Join(attemptCheckpoint(*next), name), ref); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(started)
	got := job(t, q, first.ID)
	if err != nil || strings.TrimSpace(string(data)) != "2" || reads.Load() < int32(len(save.Files)+1) ||
		got.State != "succeeded" || got.Attempt != next.Attempt || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("same attempt did not complete without a retry charge: payload=%q reads=%d job=%s/%d losses=%d retries=%d err=%v",
			data, reads.Load(), got.State, got.Attempt, got.Losses, got.InfrastructureRetries, err)
	}
}

func TestLocalFilesPublicationSurvivesQueueRestart(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
		WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), 128<<20, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = q.Close() })
	j, _ := fileGenerationAssignment(t, q)
	save := writeFileGeneration(t, j, 1)
	handler := API{Queue: q, Token: "test"}.Handler()
	var statusLost, uploadLost, offerLost atomic.Bool
	w := localWorker(t, q, j)
	w.Client.Clock = clock
	w.Client.Pause = func(ctx context.Context, delay time.Duration) error {
		clock.Advance(delay)
		return ctx.Err()
	}
	w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
		switch {
		case r.URL.Path == "/api/files/checkpoint/status" && !statusLost.Swap(true):
			response := httptest.NewRecorder()
			response.WriteHeader(http.StatusInternalServerError)
			_, _ = response.WriteString(`{"code":"internal","error":"fixture"}`)
			return response.Result(), nil
		case r.Method == http.MethodPatch && !uploadLost.Swap(true):
			return nil, context.DeadlineExceeded
		case r.URL.Path == "/api/files/checkpoint" && !offerLost.Swap(true):
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, r)
			if response.Code != http.StatusOK {
				t.Errorf("could not inject lost offer response: status %d", response.Code)
			}
			return nil, syscall.ECONNRESET
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	if n, err := w.publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil || n != save.Generation {
		t.Fatalf("publication did not reconcile the accepted generation: %d, %v", n, err)
	}
	got := job(t, q, j.ID)
	ack := filepath.Join(attemptCheckpoint(j), checkpointAck)
	_, err = os.Stat(ack)
	if !statusLost.Load() || !uploadLost.Load() || !offerLost.Load() || err != nil ||
		len(got.FileCheckpoints) != 1 || got.FileCheckpoints[j.Attempt].Files[generationMarker] != save.Files[generationMarker] {
		t.Fatalf("fault injection or exact acceptance missing: status=%t upload=%t offer=%t generations=%d ack=%v",
			statusLost.Load(), uploadLost.Load(), offerLost.Load(), len(got.FileCheckpoints), err)
	}
}

func TestCheckpointTransferFailsFastForPermanentErrors(t *testing.T) {
	c := Client{Pause: func(context.Context, time.Duration) error {
		t.Error("permanent or cancelled transfer entered backoff")
		return context.Canceled
	}}
	for _, failure := range []error{
		&HTTPError{Status: http.StatusNotFound},
		&HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_unavailable"},
		&HTTPError{Status: http.StatusInsufficientStorage, Code: "file_store_capacity"},
		jobfiles.ErrIntegrity,
		context.Canceled,
	} {
		if got := c.retryCheckpointTransfer(t.Context(), RetryStatusRead, func(Client) error { return failure }); got != failure {
			t.Errorf("error changed during restore recovery: got %v, want %v", got, failure)
		}
	}
}

func TestCheckpointPreparationInfrastructureRetryBudget(t *testing.T) {
	for _, priority := range []string{"experiment", "production"} {
		t.Run(priority, func(t *testing.T) {
			q, clock := fixture(t)
			w := machine("worker", "fake")
			s := spec(priority)
			s.Advanced = &Advanced{Resumable: true}
			if priority == "production" {
				s.StartWindow = "5m"
			}
			queued := submit(t, q, s)
			j := check(t, q, w, nil).Job
			if j == nil || j.ID != queued.ID {
				t.Fatal("missing assignment")
			}
			client := Client{Clock: clock, Jitter: func() float64 { return 0 }, Pause: func(ctx context.Context, delay time.Duration) error {
				clock.Advance(delay)
				return ctx.Err()
			}}
			started := clock.Now()
			err := client.retryCheckpointTransfer(t.Context(), RetryStatusRead, func(Client) error { return syscall.ECONNREFUSED })
			if !errors.Is(err, errCheckpointQueueUnavailable) || !errors.Is(err, syscall.ECONNREFUSED) || clock.Now().Sub(started) != RestartGrace {
				t.Fatalf("wrong reconnect window or failure: %s, %v", clock.Now().Sub(started), err)
			}
			beforeStart := func(j *Job, err error) Result {
				return startFailureOutcome(result(j, false), &executionEvidenceError{
					cause: runtimeErrorFor("checkpoint", err), evidence: unstartedExecution(j.Attempt),
				})
			}
			r := beforeStart(j, err)
			if !r.Interrupted || r.ExecutionCause == nil || r.ExecutionCause.Class != checkpointQueueUnavailable {
				t.Fatalf("queue outage lost its typed cause: %+v", r)
			}
			if err = q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, j.ID)
			if got.State != "queued" || got.Losses != 1 || (got.InfrastructureRetries == 1) != (priority == "production") {
				t.Fatalf("queue outage did not use the normal loss budget: %s, losses=%d retries=%d", got.State, got.Losses, got.InfrastructureRetries)
			}
			w.ID, w.Session = "other-worker", "other-session"
			next := check(t, q, w, nil).Job
			if next == nil || next.ID != j.ID || next.Attempt <= j.Attempt {
				t.Fatalf("infrastructure loss did not get a fresh attempt: %+v", next)
			}
			if err = q.update(func() error {
				value := q.touchJob(j.ID)
				value.Losses, value.InfrastructureRetries = 2, q.productionInfrastructureRetries
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			capacity := &HTTPError{Status: http.StatusInsufficientStorage, Code: "file_store_capacity"}
			r = beforeStart(next, capacity)
			if !r.Interrupted || r.ExecutionCause == nil || r.ExecutionCause.Class != capacity.Code {
				t.Fatalf("checkpoint capacity refusal lost its typed cause: %+v", r)
			}
			if err = q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got = job(t, q, j.ID)
			if got.State != "paused" || got.Pause == nil || got.FinishedAt != nil || got.Attempt != next.Attempt {
				t.Fatalf("exhausted checkpoint loss did not pause: %s, %+v", got.State, got.Pause)
			}
		})
	}
}

func TestResumeHistoricalCheckpointPreparationFailure(t *testing.T) {
	for _, kind := range []string{"local-files", "legacy-migration", "payload-failed", "cancelled", "release-pending"} {
		t.Run(kind, func(t *testing.T) {
			q, clock := fixture(t)
			j, _ := fileGenerationAssignment(t, q)
			localFiles := kind != "legacy-migration"
			var save FileCheckpoint
			if localFiles {
				if err := q.ConfigureFileStore(t.TempDir(), 128<<20, true); err != nil {
					t.Fatal(err)
				}
				save = writeFileGeneration(t, j, 1)
				if _, err := localWorker(t, q, j).publishAttemptCheckpoint(t.Context(), j, t.TempDir(), ""); err != nil {
					t.Fatal(err)
				}
			}
			if err := q.update(func() error {
				v := q.touchJob(j.ID)
				if localFiles {
					v.ResumeFiles = &save
				} else {
					v.Spec.CheckpointPolicy, v.FileTransport, v.CheckpointMigration = "", false, true
					v.Checkpoint = filepath.Join(q.root, v.ID)
					v.CheckpointTarget = &CheckpointOrigin{Generation: 3, Attempt: j.Attempt}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			r := result(&j, false)
			r.ReleasePending = kind == "release-pending"
			r.ExecutionEvidence = unstartedExecution(j.Attempt)
			r.ExecutionCause = &RuntimeCause{Operation: "checkpoint", Class: "io_error"}
			if kind == "payload-failed" {
				r.ExecutionEvidence.Main = executionMayHaveRun
				r.ExecutionCause = &RuntimeCause{Operation: "command", Class: "command_exit"}
			}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			if localFiles && kind != "payload-failed" {
				// Reproduce an r6.72 persisted failure, before the queue learned
				// to requeue checkpoint/connection_refused on result ingestion.
				if err := q.update(func() error {
					q.touchJob(j.ID).ExecutionCause = &RuntimeCause{Operation: "checkpoint", Class: "connection_refused"}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			failed := job(t, q, j.ID)
			if failed.State != "failed" || failed.ReleaseConfirmed == r.ReleasePending {
				t.Fatalf("missing historical settled failure: %s, released=%t", failed.State, failed.ReleaseConfirmed)
			}
			if kind == "cancelled" {
				if err := q.Cancel(j.ID); err != nil {
					t.Fatal(err)
				}
			}
			client := deliveryClient(t, q)
			assertStatus := func(wantResume bool) {
				t.Helper()
				status, err := client.GetJob(t.Context(), j.ID)
				if err != nil {
					t.Fatal(err)
				}
				command := "myce resume " + j.ID
				if got := status.Finding != nil && status.Finding.Action == command; got != wantResume {
					t.Errorf("JSON status resume action = %t, want %t: %+v", got, wantResume, status.Finding)
				}
				if line := JobStatusLine(status); strings.Contains(line, command) != wantResume {
					t.Errorf("text status resume action: %s", line)
				}
			}
			if kind == "payload-failed" || kind == "cancelled" {
				assertStatus(false)
				if err := resumeJob(t, client, j.ID); err == nil {
					t.Fatal("resume reopened a payload failure or a cancelled job")
				}
				return
			}
			if r.ReleasePending {
				assertStatus(false)
				if err := resumeJob(t, client, j.ID); err == nil {
					t.Fatal("resume reopened an attempt that still held custody")
				}
				release := result(&j, false)
				release.ReleaseOnly = true
				if err := q.Complete(release); err != nil {
					t.Fatal(err)
				}
			}
			assertStatus(true)
			clock.Advance(jobRecordRetention + jobExpiryRecheck)
			if err := q.update(func() error { q.maintainFileExpiry(); return nil }); err != nil {
				t.Fatal(err)
			}
			if err := q.pruneJobHistory(t.Context()); err != nil {
				t.Fatal(err)
			}
			if localFiles {
				if err := q.sweepFileStore(t.Context()); err != nil {
					t.Fatal(err)
				}
				for _, ref := range save.Files {
					if err := q.files.verify(t.Context(), ref); err != nil {
						t.Fatalf("selected checkpoint blob was reclaimed: %v", err)
					}
				}
			}
			failed = job(t, q, j.ID)
			if failed.FilesExpired || failed.CheckpointExpired != nil {
				t.Fatal("recoverable checkpoint expired")
			}
			if _, ok := checkpointExpirable(q.root, failed); ok {
				t.Fatal("recoverable NAS checkpoint could be moved to purge")
			}
			if err := resumeJob(t, client, j.ID); err != nil {
				t.Fatal(err)
			}
			reopened := job(t, q, j.ID)
			if reopened.State != "queued" || reopened.FinishedAt != nil || reopened.Attempt != failed.Attempt ||
				reopened.PauseRevision != failed.PauseRevision+1 {
				t.Fatalf("resume did not reopen the settled job: %s, revision=%d", reopened.State, reopened.PauseRevision)
			}
			if localFiles {
				if got := bestFileCheckpoint(reopened); got == nil || got.Generation != save.Generation || got.Files[generationMarker] != save.Files[generationMarker] {
					t.Fatal("resume changed the selected file generation", got)
				}
			} else if checkpointResumeFloor(reopened) != 3 {
				t.Fatal("resume lost the NAS checkpoint floor")
			}
			if err := q.Complete(r); err != nil && !errors.Is(err, ErrStale) {
				t.Fatal(err)
			}
			if got := job(t, q, j.ID); got.State != "queued" || got.PauseRevision != reopened.PauseRevision {
				t.Fatalf("old result re-settled reopened job: %s, revision=%d", got.State, got.PauseRevision)
			}
		})
	}
}

// resumeJob resumes the pause it observes, as myce resume does.
func resumeJob(t *testing.T, c Client, id string) error {
	j, err := c.GetJob(t.Context(), id)
	if err != nil {
		return err
	}
	return c.Call(t.Context(), "POST", "/api/jobs/"+id+"/resume", ResumeJobRequest{IfRevision: j.PauseRevision}, nil)
}
