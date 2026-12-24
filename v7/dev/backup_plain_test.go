package dev

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/internal/testhost"
)

func plainNode(t *testing.T, dir string) *QueueNode {
	t.Helper()
	n, err := NewQueue(QueueConfig{DB: filepath.Join(dir, "queue.db"), Clock: contract.SystemClock{}, API: api.Options{Token: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func publishPlain(ctx context.Context, n *QueueNode, dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return n.backup.publish(ctx, root, func() error { return nil })
}

// A restart does not repeat a backup that is still recent.
func TestRestartKeepsARecentBackup(t *testing.T) {
	n, mount := plainNode(t, t.TempDir()), t.TempDir()
	defer n.Close()
	if err := publishPlain(t.Context(), n, mount); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(mount, "queue-backup.db"))
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(mount)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	n.backup.status.Store(nil) // as after a restart
	if wait := n.backup.recent(root, time.Hour); wait <= 59*time.Minute || wait > time.Hour {
		t.Fatalf("next backup in %s", wait)
	}
	if got := n.backup.health(); got.State != "ready" || got.SnapshotAt.After(info.ModTime()) || got.SnapshotAt.IsZero() {
		t.Fatalf("health %+v", got)
	}
	if wait := n.backup.recent(root, time.Nanosecond); wait != 0 {
		t.Fatalf("an old backup postponed the next one by %s", wait)
	}
}

func TestPlainBackupRestores(t *testing.T) {
	ctx := t.Context()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	base, mount := t.TempDir(), t.TempDir()
	image := filepath.Join(mount, "queue-backup.db")
	n := plainNode(t, base)
	require(n.Queue.SetSetting(ctx, "marker", []byte(`"kept"`)))
	require(publishPlain(ctx, n, mount))
	if got := n.backup.health(); got.State != "ready" || got.Sequence != n.Queue.(*core.Queue).EventSequence() {
		t.Fatalf("health %+v", got)
	}
	saved, err := os.ReadFile(image)
	require(err)

	require(n.Queue.SetSetting(ctx, "later", []byte(`1`)))
	require(n.Close())
	older, err := os.ReadFile(filepath.Join(base, "queue.db")) // whole: closing empties the WAL
	require(err)
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(base, "queue.db"))
		require(err)
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("others can read the queue: %v", info.Mode())
		}
	}

	// Restoring needs an empty place, and refuses a damaged image. Neither
	// SQLite's check nor the row checksums cover its file header.
	if err := RestoreQueueBackup(ctx, image, base, io.Discard); err == nil {
		t.Fatal("restore replaced an existing queue")
	}
	recovery := t.TempDir()
	start := binary.Size(plainBackupHeader{})
	for _, at := range []int{start - sha256.Size - 9, start + 18, bytes.Index(saved, []byte(`"kept"`)) + 1} {
		bad := filepath.Join(t.TempDir(), "bad")
		damaged := bytes.Clone(saved)
		damaged[at] ^= 1
		require(os.WriteFile(bad, damaged, 0o600))
		if err := RestoreQueueBackup(ctx, bad, recovery, io.Discard); !errors.Is(err, errDamagedBackup) {
			t.Fatalf("byte %d damaged: %v", at, err)
		}
	}
	// A failed restore leaves nothing that would start.
	h, err := readPlainHeader(bytes.NewReader(saved))
	require(err)
	h.Sequence++
	h.Digest, err = h.digest(bytes.NewReader(saved[start:]))
	require(err)
	if err := restorePlain(ctx, bytes.NewReader(saved[start:]), h, recovery, io.Discard); err == nil {
		t.Fatal("restored a queue at another sequence than its backup says")
	}
	if _, err := os.Stat(filepath.Join(recovery, "queue.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a failed restore left a queue: %v", err)
	}
	// A start would open the member instead of the restored queue.
	member := filepath.Join(recovery, "member")
	require(os.Mkdir(member, 0o700))
	if err := RestoreQueueBackup(ctx, image, recovery, io.Discard); err == nil {
		t.Fatal("restored a queue beside a member")
	}
	require(os.Remove(member))
	require(RestoreQueueBackup(ctx, image, recovery, io.Discard))
	r := plainNode(t, recovery)
	value, err := r.Queue.Setting(ctx, "marker")
	require(err)
	if string(value) != `"kept"` {
		t.Fatalf("restored %s", value)
	}

	// A later backup, and one from another queue or another copy of this
	// one, stay where they are.
	n = plainNode(t, base)
	require(n.Queue.SetSetting(ctx, "later", []byte(`2`)))
	require(publishPlain(ctx, n, mount))
	newer, err := os.ReadFile(image)
	require(err)
	behind := t.TempDir()
	require(os.WriteFile(filepath.Join(behind, "queue.db"), older, 0o600))
	stale := plainNode(t, behind)
	if err := publishPlain(ctx, stale, mount); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("an older queue replaced a newer backup: %v", err)
	}
	for range 5 {
		require(r.Queue.SetSetting(ctx, "later", []byte(`3`))) // ahead of the original
	}
	if err := publishPlain(ctx, r, mount); err == nil || !strings.Contains(err.Error(), "another restored copy") {
		t.Fatalf("a restored queue replaced the original's backup: %v", err)
	}
	if a, b := n.Queue.(*core.Queue), r.Queue.(*core.Queue); a.ID() != b.ID() {
		t.Fatal("machines that moved to the queue would refuse the restored one")
	}
	other := plainNode(t, t.TempDir())
	if err := publishPlain(ctx, other, mount); err == nil || !strings.Contains(err.Error(), "another queue") {
		t.Fatalf("another queue replaced the backup: %v", err)
	}
	kept, err := os.ReadFile(image)
	require(err)
	if !bytes.Equal(kept, newer) {
		t.Fatal("a refused pass changed the backup")
	}
	require(errors.Join(n.Close(), r.Close(), stale.Close(), other.Close()))
}

// Killed while copying, checking or renaming, the last published backup
// still restores and holds everything it was said to hold.
func TestKilledBackupKeepsPublishedImage(t *testing.T) {
	if base := os.Getenv("DEV_TEST_BACKUP"); base != "" {
		n := plainNode(t, base)
		body := fmt.Sprintf("%q", strings.Repeat("x", 100<<10))
		for i := range 40 {
			if err := n.Queue.SetSetting(t.Context(), fmt.Sprintf("fill%d", i), []byte(body)); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; ; i++ {
			if err := n.Queue.SetSetting(t.Context(), "last", fmt.Appendf(nil, "%d", i)); err != nil {
				t.Fatal(err)
			}
			if err := publishPlain(t.Context(), n, os.Getenv("DEV_TEST_MOUNT")); err != nil {
				t.Fatal(err)
			}
			fmt.Printf("published %d\n", n.backup.health().Sequence)
		}
	}
	base, mount := t.TempDir(), t.TempDir()
	var published uint64
	for round := range 6 {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKilledBackupKeepsPublishedImage$")
		cmd.Env = append(os.Environ(), "DEV_TEST_BACKUP="+base, "DEV_TEST_MOUNT="+mount)
		testhost.InheritSlot(cmd)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		// Read bytes, not lines: the kill lands at a different point of the
		// next pass each round.
		in, lines := bufio.NewReader(out), 0
		for {
			line, err := in.ReadString('\n')
			if err != nil {
				break
			}
			if _, err := fmt.Sscanf(line, "published %d", &published); err != nil {
				t.Fatalf("backup process: %s", line)
			}
			if lines++; lines == 2+round {
				cmd.Process.Kill()
			}
		}
		cmd.Wait()
		dir := t.TempDir()
		if err := RestoreQueueBackup(t.Context(), filepath.Join(mount, "queue-backup.db"), dir, io.Discard); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		r := plainNode(t, dir)
		if got := r.Queue.(*core.Queue).EventSequence(); got < published {
			t.Fatalf("round %d: published %d, restored %d", round, published, got)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
