package myce

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	queuecore "mycelium/internal/queue"
)

func TestQueueCoreCommitsOneExistingSharedChange(t *testing.T) {
	pg := startProofPostgres(t)
	authority := pg.authority(t)
	ctx := t.Context()
	turn, err := authority.acquire(ctx, "coordinator", "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	db, err := openQueueSQLite(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := (&sharedQueueMember{replica: db, authority: authority}).bindReplica(ctx); err != nil {
		t.Fatal(err)
	}
	writer := &sharedQueueWriter{authority: authority, turn: turn, timeout: 5 * time.Second}
	store := queuecore.NewStore(db, db, func(ctx context.Context, statements []queuecore.Statement) error {
		var batch queueWriteBatch
		for _, statement := range statements {
			batch.add(statement.SQL, statement.Args...)
		}
		return writer.apply(ctx, db, &batch, nil)
	})
	q := queuecore.New(queuecore.Config[string]{
		Store: store, Clock: &fakeClock{now: time.Unix(1, 0)},
		Codec: queuecore.Codec[string]{
			Clone: func(value *string) *string { copy := *value; return &copy },
			Encode: func(key queuecore.Key, _, after *string) ([]queuecore.Statement, error) {
				return []queuecore.Statement{{SQL: upsertQueueState, Args: []any{key.ID, []byte(*after)}}}, nil
			},
		},
	})
	t.Cleanup(q.Close)
	one, two := queuecore.Key{Kind: queuecore.Catalog, ID: "one"}, queuecore.Key{Kind: queuecore.Catalog, ID: "two"}
	value := "test"
	if err := q.Write(ctx, func(tx *queuecore.Tx[string]) error {
		tx.Set(one, &value)
		tx.Set(two, &value)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	initial := q.View()
	if writer.sequence != 1 {
		t.Fatalf("two rows produced sequence %d, want 1", writer.sequence)
	}
	for _, key := range []queuecore.Key{one, two} {
		row, _ := initial.Get(key)
		saved, err := store.ReadRecord(ctx, key.ID)
		if row == nil || *row != value || err != nil || string(saved) != value {
			t.Fatalf("%s was acknowledged before publication and durable commit: %v", key.ID, err)
		}
	}
	authority.commit = func(tx *sql.Tx) error {
		return errors.Join(tx.Rollback(), context.DeadlineExceeded)
	}
	absent := queuecore.Key{Kind: queuecore.Catalog, ID: "failed"}
	if err := q.Write(ctx, func(tx *queuecore.Tx[string]) error {
		tx.Set(absent, &value)
		return nil
	}); !errors.Is(err, errSharedTurn) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unconfirmed append returned %v", err)
	}
	if q.View() != initial || writer.sequence != 1 {
		t.Fatal("unconfirmed append changed the published generation")
	}
	if _, err := store.ReadRecord(ctx, absent.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unconfirmed append reached SQLite: %v", err)
	}
}
