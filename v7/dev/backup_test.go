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
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/files"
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
	if wait := n.backup.recent(t.Context(), root, time.Hour); wait <= 59*time.Minute || wait > time.Hour {
		t.Fatalf("next backup in %s", wait)
	}
	if got := n.backup.health(); got.State != "ready" || got.SnapshotAt.After(info.ModTime()) || got.SnapshotAt.IsZero() {
		t.Fatalf("health %+v", got)
	}
	if wait := n.backup.recent(t.Context(), root, time.Nanosecond); wait != 0 {
		t.Fatalf("an old backup postponed the next one by %s", wait)
	}
}

func TestTruncatedQueueBackupIsNotReady(t *testing.T) {
	n, mount := plainNode(t, t.TempDir()), t.TempDir()
	defer n.Close()
	if err := publishPlain(t.Context(), n, mount); err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(mount, backupName)
	if err := os.Truncate(image, int64(binary.Size(backupHeader{}))); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(mount)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	n.backup.status.Store(nil)
	if wait := n.backup.recent(t.Context(), root, time.Hour); wait != 0 || n.backup.health().State == "ready" {
		t.Errorf("recent truncated backup reported ready and postponed repair by %s", wait)
	}
	if err := publishPlain(t.Context(), n, mount); !errors.Is(err, errDamagedBackup) {
		t.Errorf("unchanged queue accepted a truncated backup: %v", err)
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
	if got := n.backup.health(); got.State != "ready" || got.Sequence != n.Queue.EventSequence() {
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
	start := binary.Size(backupHeader{})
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
	h, err := readBackupHeader(bytes.NewReader(saved))
	require(err)
	h.Sequence++
	h.Digest, err = h.digest(bytes.NewReader(saved[start:]))
	require(err)
	ahead := bytes.NewBuffer(nil)
	require(binary.Write(ahead, binary.BigEndian, h))
	ahead.Write(saved[start:])
	misnumbered := filepath.Join(t.TempDir(), "ahead")
	require(os.WriteFile(misnumbered, ahead.Bytes(), 0o600))
	if err := RestoreQueueBackup(ctx, misnumbered, recovery, io.Discard); err == nil || errors.Is(err, errDamagedBackup) {
		t.Fatal("restored a queue at another sequence than its backup says")
	}
	if _, err := os.Stat(filepath.Join(recovery, "queue.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a failed restore left a queue: %v", err)
	}
	// A start would open these instead of the restored queue.
	for _, name := range []string{"member", store.StandbyDir} {
		beside := filepath.Join(recovery, name)
		require(os.Mkdir(beside, 0o700))
		if err := RestoreQueueBackup(ctx, image, recovery, io.Discard); err == nil {
			t.Fatalf("restored a queue beside %s", name)
		}
		require(os.Remove(beside))
	}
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
	if a, b := n.Queue, r.Queue; a.ID() != b.ID() {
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

func TestRefreshedBackupRestores(t *testing.T) {
	ctx := t.Context()
	n, mount := plainNode(t, t.TempDir()), t.TempDir()
	defer n.Close()
	if err := publishPlain(ctx, n, mount); err != nil {
		t.Fatal(err)
	}
	firstStage, err := os.Stat(n.backup.stage)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 16 {
		if err := n.Queue.SetSetting(ctx, fmt.Sprintf("marker-%d", i), []byte(strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
		if err := publishPlain(ctx, n, mount); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(n.backup.stage)
		if err != nil || !os.SameFile(firstStage, info) {
			t.Fatalf("pass %d did not reuse the verified stage: %v", i, err)
		}
	}
	dir := t.TempDir()
	if err := RestoreQueueBackup(ctx, filepath.Join(mount, backupName), dir, io.Discard); err != nil {
		t.Fatal(err)
	}
	restored := plainNode(t, dir)
	defer restored.Close()
	for i := range 16 {
		key := fmt.Sprintf("marker-%d", i)
		live, err := n.Queue.Setting(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		value, err := restored.Queue.Setting(ctx, key)
		if err != nil || !bytes.Equal(value, live) {
			t.Fatalf("restored %s = %s, want %s: %v", key, value, live, err)
		}
	}
	if got, want := restored.Queue.EventSequence(), n.Queue.EventSequence(); got != want {
		t.Fatalf("restored sequence %d, want %d", got, want)
	}
}

func TestInvalidBackupStageIsRebuilt(t *testing.T) {
	for _, fault := range []string{"damaged", "interrupted", "older database", "previous process"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			n, mount := plainNode(t, t.TempDir()), t.TempDir()
			defer n.Close()
			require := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			require(publishPlain(ctx, n, mount))
			path := n.backup.stage
			switch fault {
			case "damaged":
				info, err := os.Stat(path)
				require(err)
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				require(err)
				at := info.Size() / 2
				var damaged [1]byte
				_, err = f.ReadAt(damaged[:], at)
				require(err)
				damaged[0] ^= 1
				_, err = f.WriteAt(damaged[:], at)
				require(errors.Join(err, f.Close()))
				require(os.Chtimes(path, info.ModTime(), info.ModTime()))
			case "interrupted":
				require(os.Truncate(path, 8192))
			case "older database":
				older := plainNode(t, t.TempDir())
				defer older.Close()
				require(store.RemoveCopy(path))
				_, err := older.Queue.Backup(ctx, path)
				require(err)
			case "previous process":
				n.backup.stageProof = nil
			}
			var before os.FileInfo
			if runtime.GOOS != "windows" {
				// Keep its inode allocated to detect a full rebuild.
				stale, err := os.Open(path)
				require(err)
				defer stale.Close()
				before, err = stale.Stat()
				require(err)
			}
			require(n.Queue.SetSetting(ctx, "marker", []byte(`true`)))
			require(publishPlain(ctx, n, mount))
			after, err := os.Stat(path)
			require(err)
			if before != nil && os.SameFile(before, after) {
				t.Fatal("untrusted stage was reused")
			}
			dir := t.TempDir()
			require(RestoreQueueBackup(ctx, filepath.Join(mount, backupName), dir, io.Discard))
			restored := plainNode(t, dir)
			defer restored.Close()
			value, err := restored.Queue.Setting(ctx, "marker")
			require(err)
			if string(value) != "true" {
				t.Fatalf("rebuilt backup restored marker %s", value)
			}
		})
	}
}

// pausedClock holds a paced copy after its first write.
type pausedClock struct {
	contract.SystemClock
	waiting chan struct{}
	resume  chan time.Time
}

func (c pausedClock) Now() time.Time { return time.Unix(1, 0) }

func (c pausedClock) After(time.Duration) <-chan time.Time {
	select {
	case <-c.waiting:
	default:
		close(c.waiting)
	}
	return c.resume
}

// A slow mount holds up the backup, not the queue. A mount that goes away
// before the backup is published leaves the one before.
func TestSlowMountLeavesTheQueueFree(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), time.Minute) // ends a deadlock
	defer stop()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	n, mount := plainNode(t, t.TempDir()), t.TempDir()
	defer n.Close()
	require(n.Queue.SetSetting(ctx, "fill", []byte(fmt.Sprintf("%q", strings.Repeat("x", 1<<20)))))
	from := n.Queue.EventSequence()
	pace := pausedClock{waiting: make(chan struct{}), resume: make(chan time.Time)}
	n.backup.budget = files.NewNASCopyBudget(8<<20, pace)
	done := make(chan error, 1)
	go func() { done <- publishPlain(ctx, n, mount) }()
	select {
	case <-pace.waiting:
	case err := <-done:
		t.Fatalf("the backup did not wait for the mount: %v", err)
	}
	for i := range 3 {
		_, err := n.Queue.Checkin(ctx, contract.Checkin{Machine: "worker", Session: "s", Ledger: "l", LedgerComplete: true,
			Inventory: &contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: i + 1, RAMBytes: 8 << 30, Fingerprint: strconv.Itoa(i)}})
		require(err)
	}
	if got := n.backup.health(); got.State != "copying" || n.Queue.EventSequence() < from+3 {
		t.Fatalf("at sequence %d the backup says %+v", n.Queue.EventSequence(), got)
	}
	close(pace.resume)
	require(<-done)
	if got := n.backup.health(); got.State != "ready" || got.Sequence != from {
		t.Fatalf("published %+v, want sequence %d", got, from)
	}
	image := filepath.Join(mount, backupName)
	before, err := os.Stat(image)
	require(err)
	root, err := os.OpenRoot(mount)
	require(err)
	defer root.Close()
	gone := errors.New("mount detached")
	if err := n.backup.publish(ctx, root, func() error { return gone }); !errors.Is(err, gone) {
		t.Fatalf("published to a detached mount: %v", err)
	}
	if after, err := os.Stat(image); err != nil || !os.SameFile(before, after) {
		t.Fatalf("a failed pass replaced the backup: %v", err)
	}
}

func TestBackupRefusesBytesChangedDuringTransfer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	n, mount := plainNode(t, t.TempDir()), t.TempDir()
	defer n.Close()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	require(publishPlain(ctx, n, mount))
	published := n.backup.health().Sequence
	require(n.Queue.SetSetting(ctx, "fill", []byte(strconv.Quote(strings.Repeat("x", 1<<20)))))
	pace := pausedClock{waiting: make(chan struct{}), resume: make(chan time.Time)}
	budget := n.backup.budget
	n.backup.budget = files.NewNASCopyBudget(8<<20, pace)
	done := make(chan error, 1)
	go func() { done <- publishPlain(ctx, n, mount) }()
	select {
	case <-pace.waiting:
	case err := <-done:
		t.Fatalf("backup ended before the transfer paused: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	f, err := os.OpenFile(n.backup.stage, os.O_RDWR, 0)
	require(err)
	info, err := f.Stat()
	require(err)
	at := info.Size() - 1024
	var corrupt [1]byte
	_, err = f.ReadAt(corrupt[:], at)
	require(err)
	corrupt[0] ^= 1
	_, err = f.WriteAt(corrupt[:], at)
	require(errors.Join(err, f.Close()))
	close(pace.resume)
	if err := <-done; !errors.Is(err, errDamagedBackup) {
		t.Fatalf("backup accepted a changed stage: %v", err)
	}

	image := filepath.Join(mount, backupName)
	older := t.TempDir()
	require(RestoreQueueBackup(ctx, image, older, io.Discard))
	old := plainNode(t, older)
	defer old.Close()
	if got := old.Queue.EventSequence(); got != published {
		t.Fatalf("failed pass replaced sequence %d with %d", published, got)
	}
	n.backup.budget = budget
	require(publishPlain(ctx, n, mount))
	require(RestoreQueueBackup(ctx, image, t.TempDir(), io.Discard))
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
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		// Kill after a different number of published backups each round.
		in, lines := bufio.NewReader(out), 0
		killAfter := 2 + round
		for {
			line, err := in.ReadString('\n')
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("round %d: reading backup progress: %v", round, err)
			}
			if _, err := fmt.Sscanf(line, "published %d", &published); err != nil {
				t.Fatalf("backup process: %s", line)
			}
			if lines++; lines == killAfter {
				if err := cmd.Process.Kill(); err != nil {
					t.Fatalf("round %d: killing backup process: %v", round, err)
				}
			}
		}
		waitErr := cmd.Wait()
		if lines < killAfter {
			t.Fatalf("round %d: backup process ended after %d publications, want at least %d before the kill: %v", round, lines, killAfter, waitErr)
		}
		var exitErr *exec.ExitError
		if !errors.As(waitErr, &exitErr) {
			t.Fatalf("round %d: expected abrupt backup process exit, got %v", round, waitErr)
		}
		dir := t.TempDir()
		if err := RestoreQueueBackup(t.Context(), filepath.Join(mount, "queue-backup.db"), dir, io.Discard); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		r := plainNode(t, dir)
		if got := r.Queue.EventSequence(); got < published {
			t.Fatalf("round %d: published %d, restored %d", round, published, got)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDisabledBackupReclaimsAbandonedStaging(t *testing.T) {
	dir := t.TempDir()
	b := &queueBackup{dir: dir, stage: filepath.Join(dir, "queue-backup.staging")}
	for _, suffix := range []string{"", "-wal"} {
		if err := os.WriteFile(b.stage+suffix, []byte("interrupted copy"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	b.run(t.Context())
	if got := b.health(); got.State != "disabled" {
		t.Fatalf("backup health = %+v, want disabled", got)
	}
	for _, suffix := range []string{"", "-wal"} {
		if _, err := os.Stat(b.stage + suffix); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("abandoned staging %q remains: %v", suffix, err)
		}
	}
}

func TestDisabledBackupReportsDisabledWhenStageCleanupFails(t *testing.T) {
	dir := t.TempDir()
	b := &queueBackup{dir: dir, stage: filepath.Join(dir, "queue-backup.staging")}
	if err := os.MkdirAll(filepath.Join(b.stage, "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	b.run(t.Context())
	if got := b.health(); got.State != "disabled" {
		t.Fatalf("backup health = %+v, want disabled", got)
	}
}

type backupClock struct {
	*contract.FakeClock
	onWait func(time.Duration)
}

func (c backupClock) After(d time.Duration) <-chan time.Time {
	timer := c.FakeClock.After(d)
	c.onWait(d)
	c.Advance(d)
	return timer
}

func TestBackupRetriesBeforeNextInterval(t *testing.T) {
	n := plainNode(t, t.TempDir())
	defer n.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := filepath.Join(t.TempDir(), "offline")
	if err := os.MkdirAll(filepath.Join(n.backup.stage, "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	var waits []time.Duration
	n.backup.clock = backupClock{contract.NewFakeClock(time.Now()), func(d time.Duration) {
		waits = append(waits, d)
		switch len(waits) {
		case 1:
			if n.backup.health().State != "refused" {
				t.Fatal("expected a failed pass")
			}
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
		case 2:
			if n.backup.health().State != "refused" {
				t.Fatal("a pass should fail while it cannot remove the old stage")
			}
			if err := os.RemoveAll(n.backup.stage); err != nil {
				t.Fatal(err)
			}
		default:
			cancel()
		}
	}}
	n.backup.runPasses(ctx, backupConfig{Directory: dir, IntervalSeconds: 3600})
	if len(waits) != 3 || waits[0] != time.Minute || waits[1] != 2*time.Minute || waits[2] != time.Hour || n.backup.health().State != "ready" {
		t.Fatalf("waits %v, health %+v", waits, n.backup.health())
	}
}

func TestBackupHealthShowsOverdueVerification(t *testing.T) {
	n := plainNode(t, t.TempDir())
	defer n.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const interval = time.Hour
	clock := contract.NewFakeClock(time.Now())
	var verified contract.QueueBackupHealth
	passes := 0
	n.backup.clock = backupClock{clock, func(wait time.Duration) {
		passes++
		switch passes {
		case 1:
			verified = n.backup.health()
			if verified.State != "ready" {
				t.Fatalf("first backup: %+v", verified)
			}
			clock.Advance(2*interval - time.Nanosecond)
			if got := n.backup.health(); got.State != "ready" {
				t.Fatalf("backup reported overdue before its deadline: %+v", got)
			}
			clock.Advance(time.Nanosecond)
			if got := n.backup.health(); got.State != "overdue" ||
				got.SnapshotAt != verified.SnapshotAt || got.Sequence != verified.Sequence {
				t.Errorf("stalled backup health = %+v, want overdue with the last snapshot", got)
			}
		case 2:
			defer cancel()
			if got := n.backup.health(); got.State != "ready" ||
				got.SnapshotAt != verified.SnapshotAt || got.Sequence != verified.Sequence {
				t.Errorf("after rechecking the unchanged backup: %+v", got)
			}
		}
	}}
	dir := filepath.Join(t.TempDir(), "backup")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	n.backup.runPasses(ctx, backupConfig{Directory: dir, IntervalSeconds: int64(interval / time.Second)})
}
