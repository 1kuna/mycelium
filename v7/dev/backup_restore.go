package dev

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"mycelium/v7/internal/paged"
	"mycelium/v7/localfs"
	"mycelium/v7/shared"
)

// RestoreQueueBackup reconstructs a terminal owner's projection in a private
// member directory. A plain queue's backup instead restores
// queue.db into an empty state directory. The operator supplies the independently preserved member
// identity and retirement receipt. An existing projection fences restore.
func RestoreQueueBackup(ctx context.Context, backup, member string, out io.Writer) error {
	if in, err := os.Open(backup); err != nil {
		return err
	} else if h, err := readPlainHeader(in); err == nil {
		return errors.Join(restorePlain(ctx, in, h, member, out), in.Close())
	} else {
		in.Close()
	}
	file, record, err := readBackupOwner(member)
	if err != nil {
		return err
	}
	if err := checkNotMoved(member); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(member, "restore.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return err
	}
	final := filepath.Join(member, "projection")
	if err := requireMissingProjection(final); err != nil {
		return err
	}
	in, err := os.Open(backup)
	if err != nil {
		return err
	}
	defer in.Close()
	_, head, err := readBackupHeader(in, record.Root)
	if err != nil {
		return err
	}
	if _, err := in.Seek(int64(binary.Size(backupHeader{})), io.SeekStart); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(member, ".restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	s, err := paged.OpenCompact(stage, record.Root.Cluster, file.Limits)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Restoring queue snapshot at sequence %d (%d logical bytes).\n", head.Sequence, head.Bytes)
	err = s.RestoreWriter(ctx, bufio.NewReaderSize(in, paged.PageSize), head, record.Root)
	if err := errors.Join(err, s.Close()); err != nil {
		return err
	}
	projection := filepath.Join(stage, "projection.db")
	if err := os.Chmod(projection, 0600); err != nil {
		return err
	}
	if err := localfs.SyncParent(projection); err != nil {
		return err
	}
	if err := requireMissingProjection(final); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := localfs.RenameDurable(stage, final); err != nil {
		return err
	}
	fmt.Fprintf(out, "Restored queue projection at sequence %d.\n", head.Sequence)
	return nil
}

// checkNotMoved refuses to bring back a queue that moved to a plain database,
// from its own folder or from beside the folder the move left.
func checkNotMoved(member string) error {
	for _, dir := range []string{member, filepath.Join(filepath.Dir(filepath.Clean(member)), moveEnded)} {
		if _, err := os.Lstat(filepath.Join(dir, "moved.json")); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(fmt.Errorf("this queue moved to a plain database, as %s says: use that database, or restore its own backup", filepath.Join(dir, "moved.json")), err)
		}
	}
	return nil
}

func readBackupOwner(member string) (memberConfig, returnRecord, error) {
	var file memberConfig
	var record returnRecord
	for _, entry := range []struct {
		name string
		dest any
	}{{"member.json", &file}, {"retired.json", &record}} {
		raw, err := os.ReadFile(filepath.Join(member, entry.name))
		if err != nil {
			return file, record, err
		}
		if err := json.Unmarshal(raw, entry.dest); err != nil {
			return file, record, err
		}
	}
	if !record.valid(file) || hex.EncodeToString(record.Root.Cluster[:]) != file.Identity.Cluster {
		return file, record, shared.ErrInvalidBootstrap
	}
	return file, record, nil
}

// CompactQueue exchanges a prebuilt backup projection with the stopped
// terminal owner. The owner's process lock fences a running service.
func CompactQueue(ctx context.Context, member, prepared string, pause time.Duration, out io.Writer) error {
	if runtime.GOOS == "windows" {
		return errors.New("atomic projection exchange unavailable on Windows")
	}
	if pause <= 0 {
		return errors.New("queue compaction needs a positive catch-up budget")
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, pause)
	defer cancel()
	file, record, err := readBackupOwner(member)
	if err != nil {
		return err
	}
	copyFile, copyRecord, err := readBackupOwner(prepared)
	if err != nil {
		return err
	}
	if copyFile.Identity != file.Identity || copyFile.Limits != file.Limits || copyRecord.Root != record.Root {
		return paged.ErrBase
	}
	activeDir := filepath.Join(member, "projection")
	preparedDir := filepath.Join(prepared, "projection")
	activeVolume, err := localfs.Device(activeDir)
	if err != nil {
		return err
	}
	preparedVolume, err := localfs.Device(preparedDir)
	if err != nil {
		return err
	}
	if activeVolume != preparedVolume {
		return errors.New("queue compaction requires a prepared member on the projection volume")
	}
	fmt.Fprintln(out, "Catching up the prepared projection to the stopped queue.")
	root, err := paged.SwapCompact(ctx, activeDir, preparedDir, file.Limits, record.Root)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Installed compact queue projection at sequence %d in %s.\n", root.Sequence, time.Since(start).Round(time.Millisecond))
	return nil
}

func requireMissingProjection(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return err
		}
		return errors.New("restore requires a member directory without a projection")
	}
	return nil
}
