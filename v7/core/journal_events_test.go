package core

import (
	"context"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"modernc.org/sqlite"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"
)

func TestJournalEventReadsOutsideQueueLock(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j, err := e.q.db.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := j.BackupSeed(t.Context(), memberfs.Paths{Queue: filepath.Join(dir, "queue.db"), Log: filepath.Join(dir, "log.db")}); err != nil {
		t.Fatal(err)
	}

	// Reopen with a durable migration pin. Install the probe only after
	// backup, which also reads the initial custody migration change.
	// Pause inside the first event read, before delivery to the client.
	path, err := filepath.EvalSymlinks(e.cfg.DB) // the store opens the real file
	if err != nil {
		t.Fatal(err)
	}
	path = filepath.ToSlash(path)
	name := "observe_change_" + newID()
	started, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool // opening checks every row; that is not the read to pause
	var reads atomic.Int64
	sqlite.MustRegisterScalarFunction(name, 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if armed.Load() && reads.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-time.After(30 * time.Second):
				return nil, context.DeadlineExceeded
			}
		}
		return args[0], nil
	})
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
		if !strings.Contains(dsn, path+"?mode=ro") {
			return nil
		}
		_, err := conn.ExecContext(context.Background(), `PRAGMA query_only=OFF;
			CREATE TEMP VIEW changes AS SELECT rowid AS rowid,seq,n,at,tbl,id,op,`+name+`(data) AS data,sum FROM main.changes;
			PRAGMA query_only=ON`, nil)
		return err
	})
	// This record makes the queue check every row before it opens, not beside
	// the reads counted here.
	if err := os.WriteFile(e.cfg.DB+".damaged", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	armed.Store(true)
	q := e.q
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	const siblings = 128
	payload := strings.Repeat("x", 32<<10)
	write := func() error {
		return q.write(func(tx *store.Tx) error {
			for i := range siblings {
				id := fmt.Sprintf("child-%03d", i)
				if err := tx.Put(store.Jobs, id, store.Job{ID: id, Fingerprint: payload}, "p", 0, 1); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := write(); err != nil || reads.Load() != 0 {
		t.Fatalf("write with no readers: %d reads, %v", reads.Load(), err)
	}
	after := q.EventSequence()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	events, err := q.Events(ctx, after)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- write() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("journal write blocked on event read")
	}
	select {
	case <-started:
	case <-events.Events:
		t.Fatal("journal writer delivered materialized changes")
	case <-ctx.Done():
		t.Fatal("no post-commit read")
	}
	if !q.mu.TryLock() {
		t.Fatal("bulk event read held q.mu")
	}
	q.mu.Unlock()
	unblock()
	for i := range siblings {
		select {
		case ev, ok := <-events.Events:
			if !ok || ev.Seq != after+1 || ev.Job != fmt.Sprintf("child-%03d", i) {
				t.Fatalf("event %d: %+v", i, ev)
			}
		case <-ctx.Done():
			t.Fatal("event delivery stalled")
		}
	}
}
