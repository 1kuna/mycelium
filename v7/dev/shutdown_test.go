//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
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

// A row damaged on disk ends the queue process at the read that meets it,
// and the restarted queue refuses the database.
func TestDamagedRowStopsTheQueueProcess(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: contract.SystemClock{}}
	open := func() *QueueNode {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	n := open()
	// Large enough for pages of its own, so no other write rewrites them.
	value := `"` + strings.Repeat("INTACT-A", 8<<10) + `"`
	if err := n.Queue.SetSetting(t.Context(), "subject", []byte(value)); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil { // moves the row from the WAL into the database
		t.Fatal(err)
	}
	n = open()
	done := make(chan error, 1)
	go func() { done <- n.Run(t.Context()) }()

	raw, err := os.ReadFile(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(cfg.DB, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	damaged := 0 // the row, and the change log's copy of it
	for at := range raw {
		if bytes.HasPrefix(raw[at:], []byte("INTACT-A")) {
			if _, err := file.WriteAt([]byte("B"), int64(at+len("INTACT-"))); err != nil {
				t.Fatal(err)
			}
			damaged++
		}
	}
	if damaged == 0 {
		t.Fatal("the row is not in the database file")
	}
	// A commit makes readers drop their cached pages.
	if err := n.Queue.SetSetting(t.Context(), "other", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Queue.Setting(t.Context(), "subject"); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("read of the damaged row: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, store.ErrCorrupt) {
			t.Fatalf("the queue stopped for another reason: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the damaged queue kept running")
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if n, err := NewQueue(cfg); !errors.Is(err, store.ErrCorrupt) {
		if err == nil {
			n.Close()
		}
		t.Fatalf("restart on the damaged database: %v", err)
	}
}
