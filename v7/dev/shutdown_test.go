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

// Shutdown never waits on the second copies: a write blocked in the kernel by
// a hung NAS ignores cancellation, and must not hold the queue open, however the other loops' completions race the cancellation.
func TestShutdownNeverWaitsOnAHungNAS(t *testing.T) {
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: busyClock{}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	never := make(chan struct{})
	defer close(never)
	n.secondCopies = func(context.Context) { <-never }
	for i := range 200 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- n.Run(ctx) }()
		time.Sleep(time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("run %d: shutdown waited on the hung NAS", i)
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
	raw, err := os.ReadFile(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(cfg.DB, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	damaged := 0 // the row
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
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cfg.DB + ".checked"); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	// Nothing reads the row: the check beside the queue finds it, at the
	// earliest while the queue is still opening.
	done := make(chan error, 1)
	n, err = NewQueue(cfg)
	if err != nil {
		done <- err
	} else {
		go func() { done <- n.Run(t.Context()) }()
	}
	select {
	case err := <-done:
		if !errors.Is(err, store.ErrCorrupt) {
			t.Fatalf("the queue stopped for another reason: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the damaged queue kept running")
	}
	if n != nil {
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := NewQueue(cfg); !errors.Is(err, store.ErrCorrupt) {
		if err == nil {
			n.Close()
		}
		t.Fatalf("restart on the damaged database: %v", err)
	}
}
