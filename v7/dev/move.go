package dev

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/install"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/localfs"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

const (
	moveNext  = "queue-next.db" // the new queue until it takes queue.db's place
	moveEnded = "member-ended"  // the old queue's folder afterwards
)

// stopped is a clock for reading two queues at one moment.
type stopped struct {
	contract.SystemClock
	at time.Time
}

func (c stopped) Now() time.Time { return c.at }

// MoveQueue moves the stopped paged queue beside db into a plain database at
// db. Without apply it stops after proving the new database, and removes it.
//
// Until the old projection is ended nothing has changed, and a crash leaves
// only a file the next run deletes. Ending it is one commit, which names the
// new database. From there a rerun finishes the same move, and the member
// folder, which no queue can open any more, keeps the service from starting
// until everything is in place.
func MoveQueue(ctx context.Context, db, version string, apply bool, out io.Writer) error {
	return moveQueue(ctx, db, version, apply, out, func(string) error { return nil })
}

func moveQueue(ctx context.Context, db, version string, apply bool, out io.Writer, reached func(step string) error) error {
	root := filepath.Dir(db)
	member, next := filepath.Join(root, "member"), filepath.Join(root, moveNext)
	if _, err := os.Lstat(member); errors.Is(err, os.ErrNotExist) {
		if _, err := os.Lstat(filepath.Join(root, moveEnded, "moved.json")); err == nil {
			fmt.Fprintln(out, "This queue has already moved.")
			return nil
		}
	}
	file, record, err := readBackupOwner(member)
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(member, "move.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return err
	}
	seed, err := os.ReadFile(filepath.Join(member, "return.key"))
	if err != nil {
		return err
	}
	if len(seed) != ed25519.SeedSize {
		return errors.New("queue move: return.key is not a signing key")
	}
	key := ed25519.NewKeyFromSeed(seed)
	if !file.SealKey.Equal(key.Public()) {
		return errors.New("queue move: return.key is not the key this cluster's machines trust")
	}
	projection := filepath.Join(member, "projection")
	queue, err := paged.WriterEnded(projection)
	if err != nil {
		return err
	}
	if queue == "" {
		if apply {
			fmt.Fprintln(out, "If every check passes, this ends the old queue for good. It can't be undone.")
		}
		queue, err = prepareMove(ctx, file, record, member, next, version, apply, out)
		if !apply {
			return errors.Join(err, store.RemoveDatabase(next))
		}
		if err != nil {
			// Keep the new database: the old queue may have ended even so.
			return err
		}
		if err := reached("ended"); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "The old queue has ended. Finishing the move to queue %s.\n", queue)

	move := contract.QueueMoveRecord{QueueMove: contract.QueueMove{Cluster: file.Identity.Cluster, Term: record.Root.Term, Queue: queue}, SealKey: file.SealKey}
	move.Signature = ed25519.Sign(key, move.SigningBytes())
	if err := saveDecision(filepath.Join(member, "moved.json"), move); err != nil {
		return err
	}
	if err := reached("signed"); err != nil {
		return err
	}
	if _, err := os.Lstat(next); err == nil {
		if err := recordMove(next, move); err != nil {
			return err
		}
		if err := folded(next); err != nil {
			return err
		}
		if err := reached("recorded"); err != nil {
			return err
		}
		// An earlier database left here must take its log with it, or
		// SQLite would replay that log into the new one.
		for _, suffix := range []string{"-wal", "-shm", "-journal", ""} {
			if err := localfs.RenameDurable(db+suffix, filepath.Join(member, "queue-before.db"+suffix)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if err := reached("cleared"); err != nil {
			return err
		}
		if err := localfs.RenameDurable(next, db); err != nil {
			return err
		}
		if err := reached("placed"); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	id, recorded, err := store.ReadMoved(db)
	if err != nil {
		return err
	}
	if contract.QueueID(id) != queue {
		return fmt.Errorf("queue move: %s is queue %s, not %s", db, contract.QueueID(id), queue)
	}
	if want, err := json.Marshal(move); err != nil || string(recorded) != string(want) {
		return errors.Join(fmt.Errorf("queue move: %s does not record the move", db), err)
	}
	if err := localfs.RenameDurable(member, filepath.Join(root, moveEnded)); err != nil {
		return err
	}
	if err := store.RemoveDatabase(next); err != nil { // its lock file
		return err
	}
	fmt.Fprintf(out, "Moved to queue %s. The old queue's records are in %s.\n", queue, moveEnded)
	return nil
}

// prepareMove builds the new database from the old queue's final state and
// proves it, then ends the old queue. It returns the new queue's ID.
func prepareMove(ctx context.Context, file memberConfig, record returnRecord, member, next, version string, apply bool, out io.Writer) (string, error) {
	// A later step would find another move's signature in its place, after
	// the old queue has ended.
	moved := filepath.Join(member, "moved.json")
	if _, err := os.Lstat(moved); !errors.Is(err, os.ErrNotExist) {
		return "", errors.Join(fmt.Errorf("queue move: %s is left from an earlier move, but this queue has not ended: remove it", moved), err)
	}
	if err := store.RemoveDatabase(next); err != nil { // an interrupted run's
		return "", err
	}
	start := time.Now()
	stage := func(format string, args ...any) {
		fmt.Fprintf(out, "%6.1fs  %s\n", time.Since(start).Seconds(), fmt.Sprintf(format, args...))
	}
	config := core.Config{DB: next, Clock: stopped{at: start}, FileRetention: core.DefaultFileRetention, Planner: plan.New(), Learn: learn.Build,
		Variants: env.Variants, Register: env.Register, Portability: env.JobPortability, LegacyFingerprint: author.LegacyFingerprint}
	profile := contract.QueueCluster{Cluster: file.Identity.Cluster, SealKey: file.SealKey}
	was, data, err := core.OpenReturnedMember(ctx, file.Identity, record.Root, record.Seal, profile, filepath.Join(member, "projection"), member, file.Limits, config, api.Alerts, install.OrderedSetting)
	if err != nil {
		return "", err
	}
	defer data.Close()
	defer was.Close()
	from := data.Current()
	stage("opened the old queue at sequence %d", from.Sequence)
	var is *core.Queue
	if err := data.Freeze(ctx, func(v *paged.View, _ func() error) error {
		if v.Root() != from {
			return paged.ErrBase
		}
		if err := core.CheckMovable(v, version); err != nil {
			return err
		}
		if err := core.ImportPaged(ctx, next, config.Clock, v); err != nil {
			return err
		}
		info, err := os.Stat(next)
		if err != nil {
			return err
		}
		stage("wrote the new queue: %d bytes", info.Size())
		if is, err = core.Open(config); err != nil {
			return err
		}
		stage("opened it as queue %s", contract.QueueID(is.ID()))
		rows, allowed, err := core.SameRows(ctx, v, is)
		if err != nil {
			return errors.Join(err, is.Close())
		}
		stage("compared all %d rows of both queues", rows)
		for _, why := range slices.Sorted(maps.Keys(allowed)) {
			stage("allowed %d %s", allowed[why], why)
		}
		return nil
	}); err != nil {
		return "", err
	}
	queue := contract.QueueID(is.ID())
	jobs, err := core.SameAnswers(ctx, was, is)
	if err := errors.Join(err, is.Close()); err != nil {
		return "", err
	}
	stage("both queues give the same answers about %d jobs", jobs)
	if err := folded(next); err != nil || !apply {
		return queue, err
	}
	return queue, data.EndWriter(ctx, from, queue)
}

// folded makes sure the closed database at path is one whole file. SQLite
// keeps its log while another process reads it, and a rename leaves that log
// behind with whatever only it holds.
func folded(path string) error {
	info, err := os.Lstat(path + "-wal")
	if errors.Is(err, os.ErrNotExist) || err == nil && info.Size() == 0 {
		return nil
	}
	return errors.Join(fmt.Errorf("queue move: another process has %s open: stop it and run this again", path), err)
}

func recordMove(path string, move contract.QueueMoveRecord) error {
	db, err := store.Open(path, contract.SystemClock{})
	if err != nil {
		return err
	}
	if id := contract.QueueID(db.ID()); id != move.Queue {
		return errors.Join(fmt.Errorf("queue move: %s is queue %s, not %s", path, id, move.Queue), db.Close())
	}
	_, err = db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, contract.SettingQueueMove, move) })
	return errors.Join(err, db.Close())
}
