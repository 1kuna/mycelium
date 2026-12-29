package dev

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

const backupConfigName = "queue-backup.json"
const backupName = "queue-backup.db"

const backupBuffer = 64 << 10

type backupConfig struct {
	Directory       string `json:"directory"`
	Mount           string `json:"mount"`
	IntervalSeconds int64  `json:"interval_seconds"`
}

func readBackupConfig(dir string) (backupConfig, error) {
	var cfg backupConfig
	raw, err := os.ReadFile(filepath.Join(dir, backupConfigName))
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return cfg, err
	}
	rel, err := filepath.Rel(cfg.Mount, cfg.Directory)
	if !filepath.IsAbs(cfg.Mount) || !filepath.IsAbs(cfg.Directory) || err != nil || !filepath.IsLocal(rel) || rel == "." {
		return cfg, errors.New("backup directory must be below the configured absolute mount")
	}
	if cfg.IntervalSeconds <= 0 || cfg.IntervalSeconds > int64((1<<63-1)/time.Second) {
		return cfg, errors.New("backup interval_seconds must be a positive duration")
	}
	return cfg, nil
}

type queueBackup struct {
	queue      *core.Queue
	stage      string // this run's private local stage, reused between passes
	clock      contract.Clock
	budget     *files.NASCopyBudget
	dir        string
	stageProof *backupHeader // known contents of this run's verified local stage
	status     atomic.Pointer[contract.QueueBackupHealth]
	written    atomic.Int64
	verifyBy   atomic.Pointer[time.Time]
}

func (b *queueBackup) health() contract.QueueBackupHealth {
	state := b.status.Load()
	out := contract.QueueBackupHealth{State: "starting"}
	if state != nil {
		out = *state
	}
	if out.State == "copying" || out.State == "verifying" {
		out.BytesWritten = b.written.Load()
	}
	if due := b.verifyBy.Load(); due != nil && !b.clock.Now().Before(*due) {
		if out.State == "ready" || out.State == "starting" {
			out.State = "overdue"
		}
		reason := "backup verification is overdue"
		if out.Reason != "" {
			reason += ", " + out.Reason
		}
		out.Reason = reason
	}
	return out
}

func (b *queueBackup) run(ctx context.Context) {
	if err := store.RemoveCopy(b.stage); err != nil { // left by a killed pass
		log.Printf("queue backup: %v", err)
	}
	defer func() {
		if err := store.RemoveCopy(b.stage); err != nil {
			log.Printf("queue backup: %v", err)
		}
	}()
	cfg, err := readBackupConfig(b.dir)
	if errors.Is(err, os.ErrNotExist) {
		b.status.Store(&contract.QueueBackupHealth{State: "disabled"})
		return
	}
	if err != nil {
		b.status.Store(&contract.QueueBackupHealth{State: "refused", Reason: "invalid queue backup configuration"})
		log.Printf("queue backup: %v", err)
		return
	}
	b.runPasses(ctx, cfg)
}

func (b *queueBackup) runPasses(ctx context.Context, cfg backupConfig) {
	interval := time.Duration(cfg.IntervalSeconds) * time.Second
	expectVerification := func() {
		// Allow one interval to start the next pass and another to finish it.
		due := b.clock.Now().Add(interval).Add(interval)
		b.verifyBy.Store(&due)
	}
	expectVerification()
	var wait time.Duration
	if dir, _, err := files.OpenMountedRoot(cfg.Directory, cfg.Mount); err == nil {
		wait = b.recent(ctx, dir, interval)
		dir.Close()
	}
	if wait > 0 { // a restart does not repeat it
		expectVerification()
		select {
		case <-ctx.Done():
		case <-b.clock.After(wait):
		}
	}
	retry := min(interval, time.Minute)
	for ctx.Err() == nil {
		delay := interval
		err := b.pass(ctx, cfg)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			state := b.health()
			state.State = "refused"
			state.Reason = "backup did not publish, see queue log"
			state.BytesWritten = 0
			b.status.Store(&state)
			log.Printf("queue backup: %v", err)
			delay = retry
			retry += min(retry, interval-retry)
		} else {
			expectVerification()
			retry = min(interval, time.Minute)
		}
		select {
		case <-ctx.Done():
		case <-b.clock.After(delay):
		}
	}
}

// recent reports how long the published backup is still younger than the
// interval. Any doubt about it leaves the decision to a full pass.
func (b *queueBackup) recent(ctx context.Context, dir *os.Root, interval time.Duration) time.Duration {
	f, err := dir.Open(backupName)
	if err != nil {
		return 0
	}
	defer f.Close()
	h, _, err := b.prior(f)
	age := b.clock.Now().Sub(h.snapshotAt())
	if err != nil || age < 0 || age >= interval || h.verify(backupReader{ctx, f, true}) != nil {
		return 0
	}
	b.status.Store(&contract.QueueBackupHealth{State: "ready", SnapshotAt: h.snapshotAt(), Sequence: h.Sequence})
	return max(0, interval-b.clock.Now().Sub(h.snapshotAt()))
}

func (b *queueBackup) pass(ctx context.Context, cfg backupConfig) error {
	dir, checkMount, err := files.OpenMountedRoot(cfg.Directory, cfg.Mount)
	if err != nil {
		return err
	}
	defer dir.Close()
	info, err := dir.Stat(".")
	if err != nil {
		return err
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
		return errors.New("queue backup directory must be private")
	}
	// The lock also fences cleanup of staging from a dead backup process.
	lock, err := dir.OpenFile("backup.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return err
	}
	return b.publish(ctx, dir, checkMount)
}

func (b *queueBackup) publish(ctx context.Context, dir *os.Root, checkMount func() error) error {
	state := contract.QueueBackupHealth{State: "copying"}
	f, err := dir.Open(backupName)
	if err == nil {
		info, statErr := f.Stat()
		if statErr != nil || !info.Mode().IsRegular() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
			f.Close()
			return errors.Join(statErr, errors.New("previous queue backup must be a private file"))
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	h, current, err := b.prior(f)
	if f != nil {
		if err == nil && current {
			err = h.verify(backupReader{ctx, f, true})
		}
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		return err
	}
	state.SnapshotAt, state.Sequence = h.snapshotAt(), h.Sequence
	if current {
		state.State = "ready"
		b.status.Store(&state)
		return nil
	}
	b.written.Store(0)
	b.status.Store(&state)
	const pending = "backup.pending"
	if err := dir.Remove(pending); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err = dir.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer dir.Remove(pending)
	defer f.Close()
	h, err = b.write(ctx, f)
	if err != nil {
		return err
	}
	verifying := state
	verifying.State = "verifying"
	b.status.Store(&verifying)
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := verifyBackup(ctx, dir, pending, h); err != nil {
		return err
	}
	if err := checkMount(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		err = localfs.RenameDurable(f.Name(), filepath.Join(dir.Name(), backupName))
	} else if err = dir.Rename(pending, backupName); err == nil {
		parent, openErr := dir.Open(".")
		if openErr != nil {
			return openErr
		}
		err = errors.Join(parent.Sync(), parent.Close())
	}
	if err != nil {
		return err
	}
	b.status.Store(&contract.QueueBackupHealth{State: "ready", SnapshotAt: h.snapshotAt(), Sequence: h.Sequence})
	return nil
}

type backupWriter struct {
	ctx context.Context
	b   *queueBackup
	out io.Writer
}

func (w backupWriter) Write(p []byte) (int, error) {
	n, err := w.b.budget.PaceWrite(w.ctx, w.out, p)
	w.b.written.Add(int64(n))
	return n, err
}

func verifyBackup(ctx context.Context, dir *os.Root, name string, want backupHeader) error {
	in, err := dir.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	reader := bufio.NewReaderSize(backupReader{ctx, in, false}, backupBuffer)
	got, err := readBackupHeader(reader)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("queue backup readback: %w", store.ErrCorrupt)
	}
	// Compare against the digest made before transfer. Hashing only what
	// was sent would accept bytes that changed in the stage during transfer.
	return want.verify(reader)
}

var backupMagic = [8]byte{'M', 'Y', 'C', 'E', 'Q', 'D', 'B', 1}

// backupHeader precedes the SQLite file in a published backup.
type backupHeader struct {
	Magic      [8]byte
	Queue      uint64
	Generation uint64
	Sequence   uint64
	At         int64
	Digest     [sha256.Size]byte // of the other fields and the file
}

// digest covers what the row checksums and SQLite's own check do not, such
// as SQLite's file header and its counters.
func (h backupHeader) digest(file io.Reader) ([sha256.Size]byte, error) {
	h.Digest = [sha256.Size]byte{}
	hash := sha256.New()
	err := binary.Write(hash, binary.BigEndian, h)
	if err == nil {
		_, err = io.Copy(hash, file)
	}
	return [sha256.Size]byte(hash.Sum(nil)), err
}

func readBackupHeader(in io.Reader) (h backupHeader, err error) {
	if err := binary.Read(in, binary.BigEndian, &h); err != nil {
		return h, err
	}
	if h.Magic != backupMagic || h.At <= 0 {
		return h, errors.New("not a queue backup")
	}
	return h, nil
}

var errDamagedBackup = errors.New("the backup does not match its digest; use another one")

// prior reads the published backup, if any, and refuses to replace one from
// another queue or a later state. current means nothing changed.
func (b *queueBackup) prior(f *os.File) (backupHeader, bool, error) {
	if f == nil {
		return backupHeader{}, false, nil
	}
	h, err := readBackupHeader(f)
	if err != nil {
		return h, false, err
	}
	if h.Queue != b.queue.ID() {
		return h, false, errors.New("the published backup belongs to another queue; move it aside to back up this one")
	}
	if h.Generation != b.queue.Generation() {
		return h, false, errors.New("the published backup is from before a restore, or from another restored copy of this queue; move it aside to back up this one")
	}
	now := b.queue.EventSequence()
	if h.Sequence > now {
		return h, false, fmt.Errorf("the published backup is newer (sequence %d) than this queue (%d)", h.Sequence, now)
	}
	return h, h.Sequence == now, nil
}

func (h backupHeader) snapshotAt() time.Time {
	if h.At == 0 {
		return time.Time{}
	}
	return time.Unix(0, h.At).UTC()
}

func (h backupHeader) verify(in io.Reader) error {
	digest, err := h.digest(in)
	if err == nil && digest != h.Digest {
		return errDamagedBackup
	}
	return err
}

// write streams one state to dst and returns its header. It copies
// the database on the local disk first, so a slow mount never holds the
// queue's WAL open.
func (b *queueBackup) write(ctx context.Context, dst io.Writer) (backupHeader, error) {
	reuse := b.stageProof != nil && b.checkStage(ctx) == nil
	b.stageProof = nil
	if err := ctx.Err(); err != nil {
		return backupHeader{}, err
	}
	if !reuse {
		if err := store.RemoveCopy(b.stage); err != nil {
			return backupHeader{}, err
		}
	}
	at := b.clock.Now().UTC()
	var seq uint64
	var err error
	if reuse {
		seq, err = b.queue.RefreshBackup(ctx, b.stage)
		if err != nil && ctx.Err() == nil {
			if removeErr := store.RemoveCopy(b.stage); removeErr != nil {
				return backupHeader{}, errors.Join(err, removeErr)
			}
			reuse = false
		}
	}
	if !reuse {
		seq, err = b.queue.Backup(ctx, b.stage)
	}
	if err != nil {
		return backupHeader{}, err
	}
	if err := b.queue.Confirm(); err != nil { // a backup never holds what didn't happen
		return backupHeader{}, err
	}
	key, err := store.KeyID(b.stage)
	if err != nil {
		return backupHeader{}, err
	}
	if key != "" {
		// Sealed stages use full copies and have no value between passes.
		defer store.RemoveCopy(b.stage)
	}
	h := backupHeader{Magic: backupMagic, Queue: b.queue.ID(), Generation: b.queue.Generation(), Sequence: seq, At: at.UnixNano()}
	in, err := store.OpenPlain(b.stage) // the backup's own place may hold it readable
	if err != nil {
		return backupHeader{}, err
	}
	h.Digest, err = h.digest(bufio.NewReaderSize(backupReader{ctx, in, true}, 1<<20))
	if err = errors.Join(err, in.Close()); err != nil {
		return backupHeader{}, err
	}
	if key == "" {
		b.stageProof = &h
	}
	if in, err = store.OpenPlain(b.stage); err != nil {
		return backupHeader{}, err
	}
	defer in.Close()
	out := bufio.NewWriterSize(backupWriter{ctx, b, dst}, backupBuffer)
	if err := binary.Write(out, binary.BigEndian, h); err != nil {
		return backupHeader{}, err
	}
	_, err = io.Copy(out, in)
	return h, errors.Join(err, out.Flush())
}

func (b *queueBackup) checkStage(ctx context.Context) error {
	in, err := store.OpenPlain(b.stage)
	if err != nil {
		return err
	}
	return errors.Join(b.stageProof.verify(bufio.NewReaderSize(backupReader{ctx, in, true}, 1<<20)), in.Close())
}

type backupReader struct {
	ctx  context.Context
	in   io.Reader
	pace bool // local reads leave the disk to others between reads
}

func (r backupReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if !r.pace {
		return r.in.Read(p)
	}
	start := time.Now()
	n, err := r.in.Read(p)
	if err == nil {
		err = store.Yield(r.ctx, start, int64(n))
	}
	return n, err
}

// RestoreQueueBackup puts a backup of the queue into an empty state directory.
func RestoreQueueBackup(ctx context.Context, backup, dir string, out io.Writer) error {
	in, err := os.Open(backup)
	if err != nil {
		return err
	}
	defer in.Close()
	h, err := readBackupHeader(in)
	if err != nil {
		return err
	}
	if err := noMember(dir); err != nil {
		return err
	}
	// A start would replay the log over the restored queue.
	if _, err := os.Lstat(filepath.Join(dir, store.StandbyDir)); err == nil {
		return fmt.Errorf("%s holds a queue's log; restore into an empty directory", dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	fmt.Fprintf(out, "Restoring queue backup from %s at sequence %d.\n", time.Unix(0, h.At).UTC().Format(time.RFC3339), h.Sequence)
	if err := store.Restore(ctx, filepath.Join(dir, "queue.db"), h.Sequence, func(f *os.File) error {
		return h.verify(io.TeeReader(in, f))
	}); err != nil {
		return err
	}
	fmt.Fprintf(out, "Restored and checked the queue at sequence %d.\n", h.Sequence)
	return nil
}
