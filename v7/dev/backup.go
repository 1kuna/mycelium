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
	"mycelium/v7/files"
	"mycelium/v7/internal/paged"
	"mycelium/v7/localfs"
)

const backupConfigName = "queue-backup.json"
const backupName = "queue-backup.bin"

var backupMagic = [8]byte{'M', 'Y', 'C', 'E', 'Q', 'B', 'K', 1}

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

type backupHeader struct {
	Magic  [8]byte
	Origin paged.Root
	At     int64
}

func readBackupHeader(in io.Reader, seal paged.Root) (backupHeader, paged.Root, error) {
	var header backupHeader
	if err := binary.Read(in, binary.BigEndian, &header); err != nil {
		return header, paged.Root{}, err
	}
	if header.Magic != backupMagic || header.Origin != seal || header.At <= 0 {
		return header, paged.Root{}, paged.ErrBase
	}
	head, err := paged.SnapshotRoot(in)
	if err == nil && !head.FollowsWriterSeal(seal) {
		err = paged.ErrBase
	}
	return header, head, err
}

type queueBackup struct {
	data    *paged.Store
	seal    paged.Root
	clock   contract.Clock
	budget  *files.NASCopyBudget
	dir     string
	status  atomic.Pointer[contract.QueueBackupHealth]
	written atomic.Int64
}

func (b *queueBackup) health() contract.QueueBackupHealth {
	state := b.status.Load()
	if state == nil {
		return contract.QueueBackupHealth{State: "starting"}
	}
	out := *state
	if out.State == "copying" || out.State == "verifying" {
		out.BytesWritten = b.written.Load()
	}
	return out
}

func (b *queueBackup) run(ctx context.Context) {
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
	for ctx.Err() == nil {
		if err := b.pass(ctx, cfg); err != nil && ctx.Err() == nil {
			state := b.health()
			state.State = "refused"
			state.Reason = "backup did not publish, see queue log"
			state.BytesWritten = 0
			b.status.Store(&state)
			log.Printf("queue backup: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-b.clock.After(time.Duration(cfg.IntervalSeconds) * time.Second):
		}
	}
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
	var prior paged.Root
	if f, err := dir.Open(backupName); err == nil {
		info, statErr := f.Stat()
		if statErr != nil || !info.Mode().IsRegular() || runtime.GOOS != "windows" && info.Mode().Perm()&0077 != 0 {
			f.Close()
			return errors.Join(statErr, errors.New("previous queue backup must be a private file"))
		}
		header, head, readErr := readBackupHeader(f, b.seal)
		if err := errors.Join(readErr, f.Close()); err != nil {
			return err
		}
		prior = head
		state.SnapshotAt, state.Sequence = time.Unix(0, header.At).UTC(), head.Sequence
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if head := b.data.Current(); !head.FollowsWriterSeal(b.seal) || head.Index < prior.Index || head.Index == prior.Index && head != prior {
		return paged.ErrBase
	} else if head == prior {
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
	f, err := dir.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer dir.Remove(pending)
	defer f.Close()
	hash := sha256.New()
	var captured time.Time
	var head paged.Root
	err = b.data.WriteBackup(ctx, func(pin context.Context, root paged.Root, snapshot func(io.Writer) error) error {
		if !root.FollowsWriterSeal(b.seal) {
			return paged.ErrBase
		}
		head, captured = root, b.clock.Now().UTC()
		out := bufio.NewWriterSize(backupWriter{pin, b, io.MultiWriter(f, hash)}, paged.PageSize)
		if err := binary.Write(out, binary.BigEndian, backupHeader{backupMagic, b.seal, captured.UnixNano()}); err != nil {
			return err
		}
		if err := snapshot(out); err != nil {
			return err
		}
		return out.Flush()
	})
	if err != nil {
		return err
	}
	verifying := state
	verifying.State = "verifying"
	b.status.Store(&verifying)
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := verifyBackup(ctx, dir, pending, [sha256.Size]byte(hash.Sum(nil))); err != nil {
		return err
	}
	if err := checkMount(); err != nil {
		return err
	}
	if err := b.data.CheckCustody(); err != nil {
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
	b.status.Store(&contract.QueueBackupHealth{State: "ready", SnapshotAt: captured, Sequence: head.Sequence})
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

func verifyBackup(ctx context.Context, dir *os.Root, name string, want [sha256.Size]byte) error {
	in, err := dir.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	hash := sha256.New()
	buf := make([]byte, paged.PageSize)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := in.Read(buf)
		hash.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if got := hash.Sum(nil); [sha256.Size]byte(got) != want {
		return fmt.Errorf("queue backup readback: %w", paged.ErrCorrupt)
	}
	return nil
}
