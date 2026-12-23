package dev

import (
	"bufio"
	"context"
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
	Magic    [8]byte
	Queue    uint64
	Sequence uint64
	At       int64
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
		return at, seq, false, errors.New("the published backup belongs to another queue")
	}
	now := b.queue.EventSequence()
	if seq > now {
		return at, seq, false, fmt.Errorf("the published backup is newer (sequence %d) than this queue (%d)", seq, now)
	}
	return at, seq, seq == now, nil
}

func (b plainBackup) write(ctx context.Context, open func(context.Context) *bufio.Writer) (at time.Time, seq uint64, err error) {
	remove := func() error {
		var failed error
		for _, suffix := range []string{"", "-journal", "-wal", "-shm"} {
			if err := os.Remove(b.stage + suffix); !errors.Is(err, os.ErrNotExist) {
				failed = errors.Join(failed, err)
			}
		}
		return failed
	}
	if err := remove(); err != nil { // left by a killed pass
		return at, 0, err
	}
	defer remove()
	at = b.clock.Now().UTC()
	if seq, err = b.queue.Backup(ctx, b.stage); err != nil {
		return at, 0, err
	}
	in, err := os.Open(b.stage)
	if err != nil {
		return at, 0, err
	}
	defer in.Close()
	out := open(ctx)
	if err := binary.Write(out, binary.BigEndian, plainBackupHeader{plainBackupMagic, b.queue.ID(), seq, at.UnixNano()}); err != nil {
		return at, 0, err
	}
	_, err = io.Copy(out, in)
	return at, seq, errors.Join(err, out.Flush())
}

// restorePlain puts a plain queue's backup into an empty state directory.
func restorePlain(ctx context.Context, in io.Reader, h plainBackupHeader, dir string, out io.Writer) error {
	fmt.Fprintf(out, "Restoring queue backup from %s at sequence %d.\n", time.Unix(0, h.At).UTC().Format(time.RFC3339), h.Sequence)
	seq, err := store.Restore(ctx, filepath.Join(dir, "queue.db"), func(f *os.File) error {
		_, err := io.Copy(f, in)
		return err
	})
	if err != nil {
		return err
	}
	if seq != h.Sequence {
		return fmt.Errorf("restored sequence %d, but the backup says %d", seq, h.Sequence)
	}
	fmt.Fprintf(out, "Restored and checked the queue at sequence %d.\n", seq)
	return nil
}
