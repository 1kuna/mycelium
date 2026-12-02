package myce

// The #2653 review probes, kept as regression tests.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestSaveExitReviewLeaveKeepsQueueDeadline(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	dir := t.TempDir()
	ready, signalled := filepath.Join(dir, "ready"), filepath.Join(dir, "term")
	cmd := exec.Command("python3", "-c", `
import pathlib, signal, sys
signal.signal(signal.SIGTERM, lambda *_: pathlib.Path(sys.argv[2]).touch())
pathlib.Path(sys.argv[1]).touch()
while True: signal.pause()
`, ready, signalled)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	await(t, func() bool { _, err := os.Stat(ready); return err == nil })
	s := spec("experiment")
	s.CheckpointPolicy = "local_files"
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	p := &process{cmd: cmd, job: Job{ID: "saver", Spec: s, Copies: []Copy{{CheckpointSaveSeconds: 3}}}}
	now := clock.Now()
	queueDeadline := now.Add(131 * time.Second)
	control := processControl{clock: clock, leaving: true, processes: map[attemptKey]*process{jobKey(p.job): p},
		pendingEvents: map[attemptKey]WorkerEvent{jobKey(p.job): {deadline: now.Add(131 * time.Second), SaveAndExit: true, SaveDeadline: &queueDeadline, MoveReason: moveLeave}}}
	control.apply()
	await(t, func() bool { _, err := os.Stat(signalled); return err == nil })
	clock.Advance(9 * time.Second)
	control.apply()
	if p.killed {
		t.Fatalf("local leave killed a TERM-aware payload after 9s, with 122s left on the queue deadline; worker stop_at=%v", p.stopAt.Sub(now))
	}
}

func TestSaveExitReviewDroppedSaveResponse(t *testing.T) {
	q, clock, m, run, _ := saveStopFixture(t, nil)
	window := StopGrace + workerEventPollWindow
	requireSaving(t, attemptDirective(machineCheck(t, q, m, run), run), window) // Response lost.
	clock.Advance(window)
	client := deliveryClient(t, q)
	var event WorkerEvent
	if err := client.Call(t.Context(), http.MethodGet, "/api/workers/"+m.ID+"/events?session="+m.Session, nil, &event); err != nil {
		t.Fatal(err)
	}
	if event.Kill || !event.SaveAndExit {
		t.Fatalf("first received control after lost response is KILL=%v, save=%v", event.Kill, event.SaveAndExit)
	}
}

func TestSaveExitReviewDeadlineChangesAfterMeasurement(t *testing.T) {
	q, clock, m, run, _ := saveStopFixture(t, nil)
	window := StopGrace + workerEventPollWindow
	sw := &saveWorker{q: q, m: m, run: run}
	requireSaving(t, sw.check(t), window)
	requireSaving(t, sw.check(t), window) // The worker's echo fixes the deadline.
	if err := q.update(func() error {
		currentAttemptCopy(q.touchJob(run.ID)).CheckpointSaveSeconds = 300
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(window)
	d := attemptDirective(machineCheck(t, q, m, run), run)
	if d == nil || !d.Kill {
		t.Fatalf("worker's first deadline elapsed while queue still says save with %+v", d)
	}
}

func TestSaveExitReviewPublicationAtAbandon(t *testing.T) {
	// Abandonment is a fence (#2653): a commit started after it, or still in
	// flight when it is decided, never lands, and release requeues at once
	// from the last accepted generation, a scarce-host yield included.
	for _, mode := range []string{"after-abandon", "in-flight-at-abandon", "scarce-yield-in-flight-at-abandon"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			if err := q.ConfigureFileStore(t.TempDir(), 32<<20, true); err != nil {
				t.Fatal(err)
			}
			m := machine("one", "fake")
			m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
			s := spec("experiment")
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			submit(t, q, s)
			run := check(t, q, m, nil).Job
			if run == nil {
				t.Fatal("no assignment")
			}
			run.Checkpoint = t.TempDir()
			if err := os.MkdirAll(attemptCheckpoint(*run), 0700); err != nil {
				t.Fatal(err)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			w := localWorker(t, q, *run)
			first := writeFileGeneration(t, *run, 1)
			if err := w.sendFileGeneration(t.Context(), *run, first, false); err != nil {
				t.Fatal(err)
			}
			next := writeFileGeneration(t, *run, 2)
			for name, ref := range next.Files {
				if err := w.Client.uploadFile(withFileStoreAttempt(t.Context(), *run), filepath.Join(attemptCheckpoint(*run), name), ref, attemptOutputUploadPurpose); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "scarce-yield-in-flight-at-abandon" {
				demand := &Job{ID: "scarce-demand-fixture", Spec: spec("production")}
				if err := q.update(func() error {
					live := q.touchJob(run.ID)
					y := &ScarceHostYield{Demand: demand.ID, Victim: run.ID, Attempt: run.Attempt, Machine: run.Machine, Session: run.Session, Generation: 1, Authorized: true, FinalReceived: true, Destination: "alternative"}
					q.stopForScarceYield(live, demand, y)
					if attemptMove(live) != moveScarceHost {
						return fmt.Errorf("scarce yield stop missing, state=%s", live.State)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			submit(t, q, spec("production"))
			sw := &saveWorker{q: q, m: m, run: run}
			firstDirective := sw.check(t)
			if firstDirective == nil || !firstDirective.SaveAndExit {
				t.Fatalf("first directive %+v", firstDirective)
			}
			sw.check(t) // The worker's echo fixes the deadline.
			q.mu.RLock()
			transfer := q.saveTransfer(q.s.Jobs[run.ID])
			q.mu.RUnlock()
			abandonAt := time.Duration(firstDirective.GraceSeconds*float64(time.Second)) + transfer + StopGrace + time.Second

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			publish := func() error { return q.publishCheckpoint(ctx, w.fileCheckpointPublication(*run, next, false)) }
			var done chan error
			allowCommit := func() {}
			if mode != "after-abandon" {
				// The commit is past its first check and waits at the commit point.
				atCommit, releaseCommit := make(chan struct{}), make(chan struct{})
				allowCommit = sync.OnceFunc(func() { close(releaseCommit) })
				defer allowCommit()
				q.files.syncDir = func(string) error {
					close(atCommit)
					select {
					case <-releaseCommit:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				done = make(chan error, 1)
				go func() { done <- publish() }()
				select {
				case <-atCommit:
				case err := <-done:
					t.Fatalf("publication did not reach commit: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			clock.Advance(abandonAt)
			requireKill(t, attemptDirective(machineCheck(t, q, m, run), run), true)
			var err error
			if mode == "after-abandon" {
				err = publish()
			} else {
				allowCommit()
				err = <-done
			}
			if !errors.Is(err, ErrStale) {
				t.Fatalf("a commit from the abandoned attempt returned %v", err)
			}
			r := result(run, false)
			r.ReleaseOnly, r.Interrupted = true, true
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, run.ID)
			if got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 {
				t.Fatalf("abandoned release did not requeue free of charges: state=%s retries=%d losses=%d", got.State, got.InfrastructureRetries, got.Losses)
			}
			if best := bestFileCheckpoint(got); best == nil || best.Generation != 1 {
				t.Fatalf("accepted resume floor=%v, want generation 1", best)
			}
		})
	}
}

func TestSaveExitReviewXPUStaysCooperative(t *testing.T) {
	q, clock, m, run, _ := saveStopFixture(t, nil)
	if err := q.update(func() error {
		q.touchMachine(m.ID).GPU = "xpu"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Minute)
	q.mu.Lock()
	d := q.stoppingAttemptDirective(q.s.Jobs[run.ID])
	q.mu.Unlock()
	if !d.SaveAndExit || d.Kill || d.SaveDeadline != nil || d.AbandonFinalSave {
		t.Fatalf("XPU directive %+v", d)
	}
	finishInterrupted(t, q, run)
	j := job(t, q, run.ID)
	if j.InfrastructureRetries != 0 || j.Losses != 0 {
		t.Fatalf("XPU planned stop charged retries/losses: %+v", j)
	}
}

func TestSaveExitReviewEventAloneStartsDeadline(t *testing.T) {
	q, clock, m, run, _ := saveStopFixture(t, nil)
	client := deliveryClient(t, q)
	event := func() WorkerEvent {
		t.Helper()
		var e WorkerEvent
		if err := client.Call(t.Context(), http.MethodGet, "/api/workers/"+m.ID+"/events?session="+m.Session, nil, &e); err != nil {
			t.Fatal(err)
		}
		return e
	}
	first := event()
	if !first.SaveAndExit || first.Kill || first.SaveDeadline == nil || first.GraceSeconds != 125 {
		t.Fatalf("initial event %+v", first)
	}
	clock.Advance(125 * time.Second)
	after := event()
	if !after.Kill {
		t.Fatalf("event-only delivery did not start deadline for %s; expiry event save=%t kill=%t grace=%v", run.ID, after.SaveAndExit, after.Kill, after.GraceSeconds)
	}
}

func TestSaveExitReviewActorAbandon(t *testing.T) {
	for _, test := range []string{"stalled-checkpoint", "publication-backoff"} {
		t.Run(test, func(t *testing.T) {
			q, clock := fixture(t)
			if err := q.ConfigureFileStore(t.TempDir(), 32<<20, true); err != nil {
				t.Fatal(err)
			}
			m := machine("one", "fake")
			m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
			s := spec("experiment")
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			submit(t, q, s)
			run := check(t, q, m, nil).Job
			if run == nil || !run.FileTransport {
				t.Fatalf("no file transport assignment: %+v", run)
			}
			run.Checkpoint = t.TempDir()
			if err := os.MkdirAll(attemptCheckpoint(*run), 0700); err != nil {
				t.Fatal(err)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			writeFileGeneration(t, *run, 1) // Nothing accepted or timed by the queue.
			demand := submit(t, q, spec("production"))
			sw := &saveWorker{q: q, m: m, run: run}
			requireSaving(t, sw.check(t), 125*time.Second)
			requireSaving(t, sw.check(t), 125*time.Second) // The worker's echo fixes the deadline.
			clock.Advance(125 * time.Second)
			kill := sw.check(t)
			requireKill(t, kill, false)

			w := recoveryWorker(t)
			w.Machine, w.Clock, w.control = m, clock, &processControl{clock: clock}
			root, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer root.close()
			store, err := newAttemptStore(root, *run)
			if err != nil {
				t.Fatal(err)
			}
			r := result(run, false)
			r.Interrupted, r.Forced = true, true
			store.state.Result = &r
			if test == "publication-backoff" {
				store.state.Log = "fixture.log"
				if err := os.WriteFile(filepath.Join(store.dir, store.state.Log), []byte("fixture"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.save(); err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{}, 1)
			sendEntered := func() {
				select {
				case entered <- struct{}{}:
				default:
				}
			}
			api := API{Queue: q, Token: "test"}.Handler()
			w.Client = Client{URL: "http://worker-test.invalid", Token: "test", HTTP: &http.Client{Transport: fetchTransport(func(r *http.Request) (*http.Response, error) {
				recorder := httptest.NewRecorder()
				if test == "stalled-checkpoint" && r.URL.Path == "/api/files/checkpoint/status" {
					sendEntered()
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				if test == "publication-backoff" && r.URL.Path == "/api/workers/log" {
					sendEntered()
					recorder.Header().Set("Retry-After", "3600")
					http.Error(recorder, "fixture retry delay", http.StatusServiceUnavailable)
					return recorder.Result(), nil
				}
				api.ServeHTTP(recorder, r)
				return recorder.Result(), nil
			})}}.WithoutRetries()
			ctx, cancel := context.WithCancel(t.Context())
			a := &attemptSupervisor{store: store, job: *run, worker: w, connected: true, directive: *kill,
				wake: make(chan struct{}, 1), done: make(chan struct{}), publication: &publicationProgress{}}
			go a.run(ctx)
			defer func() { cancel(); <-a.done; store.fileFinish.waitPending() }()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("actor never began final publication")
			}
			if test == "publication-backoff" {
				await(t, func() bool {
					a.publication.mu.Lock()
					defer a.publication.mu.Unlock()
					return a.publication.failure != ""
				})
			}
			clock.Advance(120 * time.Second)
			abandon := attemptDirective(machineCheck(t, q, m, run), run)
			requireKill(t, abandon, true)
			a.update(w, *abandon, true, false)
			select {
			case <-a.done:
				_, _, _, err := a.snapshot()
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				current := job(t, q, run.ID)
				t.Fatalf("worker received abandon at deadline but did not release, queue state=%s release=%v", current.State, current.ReleaseConfirmed)
			}
			current := job(t, q, run.ID)
			if current.State != "queued" || current.InfrastructureRetries != 0 || current.Losses != 0 || bestFileCheckpoint(current) != nil {
				t.Fatalf("abandon did not requeue the never-saved attempt free of retries: %+v", current)
			}
			if next := check(t, q, m, nil).Job; next == nil || next.ID != demand.ID {
				t.Fatalf("production never got the freed host: %+v", next)
			}
		})
	}
}
