package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// stuckRunner adopts an environment build whose installer took the kill while
// its last thread sat in the kernel, until done has its exit.
type stuckRunner struct {
	*fakeRunner
	done chan contract.Exit
}

func (r stuckRunner) Adopt(ctx context.Context, c contract.Custody, logs io.Writer, from int64) (contract.Process, error) {
	if !strings.HasPrefix(c.Ref.Job, "env-") {
		return r.fakeRunner.Adopt(ctx, c, logs, from)
	}
	return stuckBuild{done: r.done}, nil
}

type stuckBuild struct {
	contract.Process
	done chan contract.Exit
}

func (p stuckBuild) Done() <-chan contract.Exit { return p.done }
func (stuckBuild) Kill() error {
	return &contract.CauseError{Err: errors.New("threads in uninterruptible kernel sleep"),
		Cause: contract.Cause{Operation: "cleanup", Class: "host", Code: "custody_unresolved", Reason: "threads remain in the kernel"}}
}

// On Dec 23 a worker restarted in the middle of a build whose installer could
// not exit yet. It quit at every start until the service gave up on it.
func TestWorkerStartsAndWorksBesideABuildItCannotEndYet(t *testing.T) {
	h := makeHarness(t)
	cache := t.TempDir()
	stage := filepath.Join(cache, "public", "builds", strings.Repeat("a", 64))
	custody, err := json.Marshal(contract.Custody{Ref: contract.AttemptRef{Job: "env-installer"}, Dirs: contract.AttemptDirs{Root: stage}})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(os.MkdirAll(stage, 0o700), os.WriteFile(filepath.Join(stage, ".myce-build-step.json"), custody, 0o600)); err != nil {
		t.Fatal(err)
	}
	runner := stuckRunner{h.runner, make(chan contract.Exit, 2)}
	cfg := h.config()
	cfg.Runner, cfg.Envs = runner, env.New(cache, nil, runner)
	h.bootWith(cfg)

	leftover := func(c contract.Checkin) *contract.Cause {
		for _, report := range c.Environments {
			if report.Cause != nil && report.Cause.Code == contract.CauseBuildCleanup {
				return report.Cause
			}
		}
		return nil
	}
	h.until(func() bool { return leftover(h.w.checkin()) != nil }, false)
	if c := h.w.checkin(); c.BuildCleanup || c.BuildRAM != 0 || !strings.Contains(leftover(c).Reason, "kernel") {
		t.Fatalf("a stuck installer holds more than its folder, or gives no reason: %+v", c)
	}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(func() bool { return h.runner.count() == 1 }, false)
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("a folder its installer may still write was removed: %v", err)
	}

	runner.done <- contract.Exit{Signaled: true} // the kernel let go
	h.until(func() bool {
		_, err := os.Stat(stage)
		if err == nil {
			select { // the exact exit answers every later look
			case runner.done <- contract.Exit{Signaled: true}:
			default:
			}
		}
		return errors.Is(err, os.ErrNotExist) && leftover(h.w.checkin()) == nil
	}, false)
}

// Power can fail between the rename of a log's sent offset and its bytes.
func TestTornLogOffsetResendsTheLog(t *testing.T) {
	root := t.TempDir()
	if err := errors.Join(os.WriteFile(filepath.Join(root, "log"), []byte("output"), 0o600),
		os.WriteFile(filepath.Join(root, "log.sent"), nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	s, err := openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if s.sent != 0 || s.size != 6 {
		t.Fatalf("sent %d of %d", s.sent, s.size)
	}
}

// A second worker waits for the first to let go of the folder they share.
func TestWorkerWaitsForTheFolderAnotherWorkerHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := makeHarness(t)
		held, err := lockCustody(h.root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { held.File.Close() })
		w, err := newWorker(h.config())
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		ended := make(chan error, 1)
		go func() { ended <- w.run(ctx) }()
		synctest.Wait()
		select {
		case err := <-ended:
			t.Fatalf("the worker gave up on a held folder: %v", err)
		case <-w.bound:
			t.Fatal("the worker checked in while the folder was held")
		default:
		}
		if err := held.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-w.bound:
		case err := <-ended:
			t.Fatalf("the worker ended after the folder was free: %v", err)
		case <-time.After(10 * time.Second):
			t.Fatal("the worker did not start once the folder was free")
		}
		stop()
		if err := <-ended; err != nil {
			t.Fatal(err)
		}
	})
}

// A build blocked on a stalled disk ignores its cancel. An update waits for the
// build before it replaces the worker, with nothing else to end that wait.
func TestStopLeavesBuildsThatCannotStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cancel := context.WithCancelCause(t.Context())
		w := &worker{clock: contract.SystemClock{}, preparations: map[string]*preparation{
			"one": {cancel: cancel, done: make(chan struct{})}, "two": {cancel: cancel, done: make(chan struct{})}}}
		started := time.Now()
		w.stopPreparations()
		if waited := time.Since(started); waited != stopWait {
			t.Fatalf("waited %s for builds that can't stop", waited)
		}
	})
}
