package queue

import (
	"context"
	"database/sql"
)

// Statement carries existing queue SQL and arguments. The shared committer
// captures the same statements as one ordered change under its existing turn.
type Statement struct {
	SQL  string
	Args []any
}

type Committer func(context.Context, []Statement) error

// Store uses the caller's existing SQLite connections and schema. A shared
// committer owns both the durable authority append and the local commit.
type Store struct {
	db     *sql.DB
	reader *sql.DB
	shared Committer
}

func NewStore(db, reader *sql.DB, shared Committer) *Store {
	return &Store{db: db, reader: reader, shared: shared}
}

func (s *Store) Commit(ctx context.Context, rows []Statement) error {
	if s.shared != nil {
		return s.shared(ctx, rows)
	}
	if len(rows) == 0 {
		return nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, row := range rows {
		if _, err = tx.ExecContext(ctx, row.SQL, row.Args...); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		// SQLite can leave the pinned connection in a transaction on BUSY.
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
	}
	return err
}
