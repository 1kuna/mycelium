package dev

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/store"
)

var plainBackupMagic = [8]byte{'M', 'Y', 'C', 'E', 'Q', 'D', 'B', 1}

// plainBackupHeader precedes the SQLite file in a published backup.
type plainBackupHeader struct {
	Magic      [8]byte
	Queue      uint64
	Generation uint64
	Sequence   uint64
	At         int64
	Digest     [sha256.Size]byte // of the other fields and the file
}

// digest covers what the row checksums and SQLite's own check do not, such
// as SQLite's file header and its counters.
func (h plainBackupHeader) digest(file io.Reader) ([sha256.Size]byte, error) {
	h.Digest = [sha256.Size]byte{}
	hash := sha256.New()
	err := binary.Write(hash, binary.BigEndian, h)
	if err == nil {
		_, err = io.Copy(hash, file)
	}
	return [sha256.Size]byte(hash.Sum(nil)), err
}

func readPlainHeader(in io.Reader) (h plainBackupHeader, err error) {
	if err := binary.Read(in, binary.BigEndian, &h); err != nil {
		return h, err
	}
	if h.Magic != plainBackupMagic || h.At <= 0 {
		return h, errors.New("not a queue backup")
	}
	return h, nil
}

var errDamagedBackup = errors.New("the backup does not match its digest; use another one")

// plainBackup backs up the plain SQLite queue. It copies the database on
// the local disk first, so a slow mount never holds the queue's WAL open.
type plainBackup struct {
	queue *core.Queue
	stage string
	clock contract.Clock
}

func (plainBackup) name() string { return "queue-backup.db" }
func (plainBackup) check() error { return nil }

func (b plainBackup) prior(f *os.File) (at time.Time, seq uint64, current bool, err error) {
	if f == nil {
		return at, 0, false, nil
	}
	h, err := readPlainHeader(f)
	if err != nil {
		return at, 0, false, err
	}
	at, seq = time.Unix(0, h.At).UTC(), h.Sequence
	if h.Queue != b.queue.ID() {
		return at, seq, false, errors.New("the published backup belongs to another queue; move it aside to back up this one")
	}
	if h.Generation != b.queue.Generation() {
		return at, seq, false, errors.New("the published backup is from before a restore, or from another restored copy of this queue; move it aside to back up this one")
	}
	now := b.queue.EventSequence()
	if seq > now {
		return at, seq, false, fmt.Errorf("the published backup is newer (sequence %d) than this queue (%d)", seq, now)
	}
	return at, seq, seq == now, nil
}

func (b plainBackup) write(ctx context.Context, open func(context.Context) *bufio.Writer) (at time.Time, seq uint64, err error) {
	if err := store.RemoveCopy(b.stage); err != nil { // left by a killed pass
		return at, 0, err
	}
	defer store.RemoveCopy(b.stage)
	at = b.clock.Now().UTC()
	if seq, err = b.queue.Backup(ctx, b.stage); err != nil {
		return at, 0, err
	}
	in, err := os.Open(b.stage)
	if err != nil {
		return at, 0, err
	}
	defer in.Close()
	h := plainBackupHeader{Magic: plainBackupMagic, Queue: b.queue.ID(), Generation: b.queue.Generation(), Sequence: seq, At: at.UnixNano()}
	if h.Digest, err = h.digest(bufio.NewReaderSize(pacedReader{ctx, in}, 1<<20)); err != nil {
		return at, 0, err
	}
	if _, err := in.Seek(0, io.SeekStart); err != nil {
		return at, 0, err
	}
	out := open(ctx)
	if err := binary.Write(out, binary.BigEndian, h); err != nil {
		return at, 0, err
	}
	_, err = io.Copy(out, in)
	return at, seq, errors.Join(err, out.Flush())
}

// pacedReader leaves the disk to others between reads.
type pacedReader struct {
	ctx context.Context
	in  io.Reader
}

func (r pacedReader) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := r.in.Read(p)
	if err == nil {
		err = store.Yield(r.ctx, start, int64(n))
	}
	return n, err
}

// restorePlain puts a plain queue's backup into an empty state directory.
func restorePlain(ctx context.Context, in io.Reader, h plainBackupHeader, dir string, out io.Writer) error {
	// A start opens the member and would ignore the restored queue.
	if _, err := os.Lstat(filepath.Join(dir, "member")); err == nil {
		return fmt.Errorf("%s holds a queue member; restore a plain queue into an empty directory", dir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	fmt.Fprintf(out, "Restoring queue backup from %s at sequence %d.\n", time.Unix(0, h.At).UTC().Format(time.RFC3339), h.Sequence)
	if err := store.Restore(ctx, filepath.Join(dir, "queue.db"), h.Sequence, func(f *os.File) error {
		digest, err := h.digest(io.TeeReader(in, f))
		if err == nil && digest != h.Digest {
			err = errDamagedBackup
		}
		return err
	}); err != nil {
		return err
	}
	fmt.Fprintf(out, "Restored and checked the queue at sequence %d.\n", h.Sequence)
	return nil
}
