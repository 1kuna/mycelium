package standby

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"

	"github.com/hashicorp/raft"

	"mycelium/v7/store"
)

// Look calls use with the queue whose database is at db, for reading only. It
// works while the queue runs here and, with running false, while it is down. A
// queue that sends its commits through a log then shows what the log has here.
// That can include last decisions nobody was told of.
func Look(ctx context.Context, db string, use func(d *sql.DB, running bool) error) error {
	if _, err := os.Lstat(db); err != nil {
		return err
	}
	q, err := store.Take(db)
	if errors.Is(err, store.ErrInUse) {
		file, err := store.Running(db)
		if err != nil {
			return err
		}
		return look(file, true, use)
	}
	if err != nil {
		return err
	}
	defer q.Close()
	if shipped, err := q.Shipped(); err != nil {
		return err
	} else if !shipped {
		return look(q.File(), false, use)
	}
	file, err := q.NewRun() // which the next start removes if this is killed
	if err != nil {
		return err
	}
	defer os.RemoveAll(filepath.Dir(file))
	if err := replay(ctx, q, file); err != nil {
		return damaged(err)
	}
	return look(file, false, use)
}

func look(file string, running bool, use func(*sql.DB, bool) error) error {
	d, err := store.OpenReader(file)
	if err != nil {
		return err
	}
	return errors.Join(use(d, running), d.Close())
}

// replay writes the queue as the log here has it to a new file, and leaves all
// else as it is.
func replay(ctx context.Context, q *store.Claim, to string) error {
	at, err := (&baseStore{queue: q}).load()
	if err != nil {
		return err
	}
	if at == nil {
		return errors.New("this computer has no copy of the queue yet")
	}
	logs, err := openLog(q)
	if err != nil {
		return err
	}
	defer logs.Close()
	if _, err := logs.proven(q.Proof()); errors.Is(err, store.ErrCorrupt) {
		// It can't take part with that, but it may be all that is left.
		log.Printf("queue: this computer can't prove that it has the last decisions, so some may be missing: %v", err)
	} else if err != nil {
		return err
	}
	last, _, err := logs.prove(*at)
	if err != nil {
		return err
	}
	from, err := os.Open(q.Copy(at.Copy))
	if err != nil {
		return err
	}
	defer from.Close()
	f, err := os.OpenFile(to, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.ReadFrom(from); err != nil {
		return err
	}
	p := &pageFile{f: f, pageSize: at.PageSize, sums: slices.Clone(at.sums), until: last}
	for i := at.Index + 1; i <= last; i++ {
		var e raft.Log
		if err := errors.Join(ctx.Err(), logs.GetLog(i, &e)); err != nil {
			return fmt.Errorf("entry %d: %w", i, err)
		}
		if e.Type == raft.LogCommand {
			p.Apply(&e)
		}
	}
	return p.copyTo(io.Discard, nil)
}
