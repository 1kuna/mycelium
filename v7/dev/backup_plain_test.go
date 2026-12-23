package dev

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/store"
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
	damaged := bytes.ReplaceAll(saved, []byte(`"kept"`), []byte(`"kepT"`))
	if bytes.Equal(damaged, saved) {
		t.Fatal("the marker is not in the backup")
	}

	// Restoring needs an empty place, and refuses a damaged image.
	if err := RestoreQueueBackup(ctx, image, base, io.Discard); err == nil {
		t.Fatal("restore replaced an existing queue")
	}
	bad := filepath.Join(t.TempDir(), "bad")
	require(os.WriteFile(bad, damaged, 0o600))
	recovery := t.TempDir()
	if err := RestoreQueueBackup(ctx, bad, recovery, io.Discard); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("damaged image: %v", err)
	}
	require(RestoreQueueBackup(ctx, image, recovery, io.Discard))
	r := plainNode(t, recovery)
	value, err := r.Queue.Setting(ctx, "marker")
	require(err)
	if string(value) != `"kept"` {
		t.Fatalf("restored %s", value)
	}

	// Another queue's backup, and a later one, stay where they are.
	n = plainNode(t, base)
	require(publishPlain(ctx, n, mount)) // now ahead of the restored queue
	newer, err := os.ReadFile(image)
	require(err)
	if err := publishPlain(ctx, r, mount); err == nil || !strings.Contains(err.Error(), "newer") {
		t.Fatalf("a restored queue replaced a newer backup: %v", err)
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
	require(errors.Join(n.Close(), r.Close(), other.Close()))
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
