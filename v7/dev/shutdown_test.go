//go:build darwin || linux

package dev

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// hungMirror is a NAS mount that never answers: its pass ignores
// cancellation, as a write blocked in the kernel does.
type hungMirror struct{ never chan struct{} }

func (m hungMirror) Run(context.Context, contract.Queue) error { <-m.never; return nil }
func (hungMirror) Alerts(time.Time) []contract.Alert           { return nil }

// busyClock fires the tick loop's period at once, so the loop is busy when
// shutdown comes and the other loops' completions race its select.
type busyClock struct{ contract.SystemClock }

func (c busyClock) After(d time.Duration) <-chan time.Time {
	if d > tickEvery {
		return c.SystemClock.After(d)
	}
	ch := make(chan time.Time, 1)
	ch <- c.Now()
	return ch
}

// Shutdown never waits on the mirror: a hung NAS write must not hold the
// queue open, however the other loops' completions race the cancellation.
func TestShutdownNeverWaitsOnAHungMirror(t *testing.T) {
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: busyClock{}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	never := make(chan struct{})
	defer close(never)
	n.mirror = hungMirror{never}
	for i := range 200 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- n.Run(ctx) }()
		time.Sleep(time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("run %d: shutdown waited on the hung mirror", i)
		}
	}
}
