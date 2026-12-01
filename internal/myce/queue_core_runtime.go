//go:build queuecore

package myce

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	core "mycelium/internal/queue"
)

type coreRuntime struct {
	writer       *core.Queue[coreRecord]
	store        *core.Store
	db, reader   *sql.DB
	ownedLock    *os.File
	checkpoint   queueWALCheckpoint
	stop         context.CancelFunc
	closeOnce    sync.Once
	closeErr     error
	restartUntil time.Time
}

// openCoreRuntime owns the store, decoded writer and independent WAL lanes.
// A shared coordinator already holds authority. Single-queue cutover callers
// can pass the database lock they must keep after closing the runtime.
func openCoreRuntime(ctx context.Context, path, root string, clock Clock, planning corePlanningConfig,
	shared *sharedQueueWriter, borrowedLock *os.File, checkReads bool) (*coreRuntime, error) {
	if clock == nil {
		return nil, errors.New("clock is required")
	}
	if err := PrepareStateRoots(filepath.Dir(path), path+".uploads"); err != nil {
		return nil, err
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	r := new(coreRuntime)
	opened := false
	defer func() {
		if !opened {
			_ = r.Close()
		}
	}()
	writerPath := path
	if shared == nil {
		if borrowedLock == nil {
			r.ownedLock, err = lockQueueDatabase(path)
			if err != nil {
				return nil, err
			}
		}
		writerPath, err = queueCheckpointWriterDSN(path)
		if err != nil {
			return nil, err
		}
	}
	r.db, err = openQueueSQLite(writerPath)
	if err != nil {
		return nil, err
	}
	var oldState, replica bool
	if err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM queue WHERE id=1),
		EXISTS(SELECT 1 FROM sqlite_schema WHERE name='myce_shared_cursor')`).Scan(&oldState, &replica); err != nil {
		return nil, err
	}
	if shared == nil && replica {
		return nil, errSharedCopy
	}
	if oldState {
		r.restartUntil = clock.Now().Add(RestartGrace)
	}
	var pageBytes int
	if err := r.db.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageBytes); err != nil {
		return nil, err
	}
	r.reader, err = openUsageReader(path)
	if err != nil {
		return nil, err
	}
	local := core.NewStore(r.db, r.reader, nil)
	commit := func(ctx context.Context, rows []core.Statement) error {
		if shared != nil {
			var batch queueWriteBatch
			for _, row := range rows {
				batch.add(row.SQL, row.Args...)
			}
			return shared.apply(ctx, r.db, &batch, nil)
		}
		if err := local.Commit(ctx, rows); err != nil {
			return err
		}
		pages := uint64(len(rows))
		for _, row := range rows {
			for _, arg := range row.Args {
				if data, ok := arg.([]byte); ok {
					pages += uint64(len(data) / pageBytes)
				}
			}
		}
		r.checkpoint.pages.Add(pages)
		return nil
	}
	r.store = core.NewStore(r.db, r.reader, commit)
	initial, err := loadCoreRecords(ctx, r.db, r.store, root, pageBytes)
	if err != nil {
		return nil, err
	}
	if shared == nil {
		path, err := queueCheckpointDatabasePath(r.db)
		if err != nil {
			return nil, err
		}
		var checkpointCtx context.Context
		checkpointCtx, r.stop = context.WithCancel(context.Background())
		r.checkpoint.start(checkpointCtx, path, pageBytes)
	}
	r.writer = core.New(core.Config[coreRecord]{Store: r.store, Clock: clock, Initial: initial,
		Codec: coreCodec(pageBytes, checkReads), Project: projectCorePlacement(planning)})
	opened = true
	return r, nil
}

func (r *coreRuntime) Close() error {
	r.closeOnce.Do(func() {
		if r.stop != nil {
			r.stop()
			r.checkpoint.wait()
		}
		if r.writer != nil {
			r.writer.Close()
		}
		if r.reader != nil {
			r.closeErr = r.reader.Close()
		}
		if r.db != nil {
			r.closeErr = errors.Join(r.closeErr, r.db.Close())
		}
		if r.ownedLock != nil {
			r.closeErr = errors.Join(r.closeErr, r.ownedLock.Close())
		}
	})
	return r.closeErr
}
