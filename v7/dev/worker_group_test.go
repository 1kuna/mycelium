//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDevWorkerFailureStopsSiblingWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	workerErr := errors.New("fixture worker failed")
	siblingStarted := make(chan struct{})
	siblingStopped := make(chan struct{})
	running, err := startWithWorker(Options{Root: t.TempDir(), Clock: &Clock{}, Workers: 2, Cards: 1, MemoryGB: 8},
		func(ctx context.Context, cfg WorkerConfig) error {
			if cfg.Node.Host == workerName(0) {
				<-siblingStarted
				return workerErr
			}
			close(siblingStarted)
			<-ctx.Done()
			close(siblingStopped)
			return ctx.Err()
		})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var groupErr error
	go func() {
		defer close(done)
		groupErr = running.Workers(ctx, "http://127.0.0.1:1")
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		if err := running.Close(); err != nil {
			t.Error(err)
		}
	})
	select {
	case <-done:
		if !errors.Is(groupErr, workerErr) {
			t.Fatalf("worker group returned %v, want %v", groupErr, workerErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("worker group did not return after one worker failed")
	}
	select {
	case <-siblingStopped:
	default:
		t.Fatal("worker group returned before stopping its sibling")
	}
}

func TestDevWorkerFailureAfterReadinessStopsCommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	workerErr := errors.New("fixture worker failed after readiness")
	output := &devChildOutput{started: make(chan struct{})}
	code, err := sessionWithStart(ctx, []string{"--workers", "1", "--", "sh", "-c", "echo child-running; exec sleep 60"},
		nil, output, io.Discard, func(Options) (Running, error) {
			return Running{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_ = json.NewEncoder(w).Encode(contract.CompactStatus{Machines: []contract.CompactMachine{{}}})
				}),
				Workers: func(ctx context.Context, _ string) error {
					select {
					case <-output.started:
						return workerErr
					case <-ctx.Done():
						return nil
					}
				},
				Close: func() error { return nil },
			}, nil
		})
	if code != 1 || !errors.Is(err, workerErr) {
		t.Fatalf("session returned (%d, %v), want (1, %v)", code, err, workerErr)
	}
}

type devChildOutput struct {
	buffer  bytes.Buffer
	started chan struct{}
	once    sync.Once
}

func (w *devChildOutput) Write(p []byte) (int, error) {
	n, err := w.buffer.Write(p)
	if bytes.Contains(w.buffer.Bytes(), []byte("child-running\n")) {
		w.once.Do(func() { close(w.started) })
	}
	return n, err
}
