package dev

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func submitStandby(t *testing.T, n *QueueNode, key string) string {
	t.Helper()
	job, err := n.Queue.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{Name: "standby", Project: "test", SubmissionKey: key, Run: contract.RunSpec{Command: []string{"true"}}}})
	if err != nil {
		t.Fatal(err)
	}
	return job.ID
}

// A queue keeps its jobs when its owner turns its log on, and off again.
func TestStandbyOnAndOff(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}}
	var ids []string
	for _, on := range []bool{false, true, true, false} {
		if cfg.Standby = nil; on {
			cfg.Standby = &StandbyConfig{}
		}
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range ids {
			if _, err := n.Queue.Job(t.Context(), id); err != nil {
				t.Errorf("job %s with the log %v: %v", id, on, err)
			}
		}
		ids = append(ids, submitStandby(t, n, fmt.Sprint(len(ids))))
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(filepath.Dir(cfg.DB), store.StandbyDir)); (err == nil) != on {
			t.Errorf("log folder with the log %v: %v", on, err)
		}
	}
}

// A crash can leave the database's file half brought up to date: its log has the
// rest. The queue starts with the log neither on nor ever used.
func TestAHalfFinishedCheckpointStarts(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}}
	n, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	id := submitStandby(t, n, "one")
	crashed := filepath.Join(t.TempDir(), "queue", "queue.db")
	if err := os.CopyFS(filepath.Dir(crashed), os.DirFS(filepath.Dir(cfg.DB))); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	wal, err := os.ReadFile(crashed + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	size := int(binary.BigEndian.Uint32(wal[8:]))
	pages := map[uint32][]byte{}
	for at := 32; at+24+size <= len(wal); at += 24 + size {
		pages[binary.BigEndian.Uint32(wal[at:])] = wal[at+24 : at+24+size]
	}
	order := slices.Sorted(maps.Keys(pages)) // as SQLite brings them over
	f, err := os.OpenFile(crashed, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, no := range order[:len(order)/2] {
		if _, err := f.WriteAt(pages[no], int64(no-1)*int64(size)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.DB = crashed
	if n, err = NewQueue(cfg); err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if _, err := n.Queue.Job(t.Context(), id); err != nil {
		t.Error(err)
	}
}

// A second process on the same folder is refused before it touches a file.
func TestASecondQueueLeavesTheFirstAlone(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}, Standby: &StandbyConfig{}}
	first, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	upload := filepath.Join(filepath.Dir(cfg.DB), "tmp", "upload")
	if err := os.WriteFile(upload, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ids := []string{submitStandby(t, first, "before")}
	running, err := store.Running(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	wal, err := os.Stat(running + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	for _, on := range []*StandbyConfig{{}, nil} {
		second := cfg
		second.Standby = on
		if n, err := NewQueue(second); !errors.Is(err, store.ErrInUse) {
			t.Errorf("a second queue, with the log %v: %v", on != nil, err)
			if err == nil {
				n.Close()
			}
		}
	}
	if _, err := os.Stat(upload); err != nil {
		t.Errorf("the running queue's upload: %v", err)
	}
	if now, err := os.Stat(running + "-wal"); err != nil || !os.SameFile(wal, now) {
		t.Errorf("the running queue's WAL was replaced: %v", err)
	}
	ids = append(ids, submitStandby(t, first, "after"))
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	for _, id := range ids {
		if _, err := again.Queue.Job(t.Context(), id); err != nil {
			t.Errorf("job %s: %v", id, err)
		}
	}
}

// A release from before the log would decide on the file alone, and the log
// would later overwrite that. It resolves queue.db and refuses a link that
// leads nowhere.
func TestAnOlderReleaseCannotOpenTheQueue(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}, Standby: &StandbyConfig{}}
	n, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	id := submitStandby(t, n, "one")
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(cfg.DB); err != nil {
		t.Error("an older release would begin an empty queue")
	}
	if real, err := filepath.EvalSymlinks(cfg.DB); err == nil {
		t.Errorf("an older release would open %s", real)
	}
	if f, err := os.OpenFile(cfg.DB, os.O_CREATE|os.O_RDWR, 0o600); err == nil {
		f.Close()
		t.Error("SQLite would open queue.db")
	}

	// Someone puts another database there, or takes the link away: which one
	// holds the queue is theirs to say.
	link, err := os.Readlink(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []bool{true, false} {
		os.Remove(cfg.DB)
		if other {
			if err := os.WriteFile(cfg.DB, []byte("another"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for _, on := range []*StandbyConfig{{}, nil} {
			c := cfg
			c.Standby = on
			if n, err := NewQueue(c); err == nil {
				n.Close()
				t.Fatalf("started with two databases to choose from (%v, %v)", other, on != nil)
			}
		}
	}
	os.Remove(cfg.DB)
	if err := os.Symlink(link, cfg.DB); err != nil {
		t.Fatal(err)
	}
	if n, err = NewQueue(cfg); err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if _, err := n.Queue.Job(t.Context(), id); err != nil {
		t.Error(err)
	}
}

// The database says which key its private work needs. Home's own is replaced
// from the NAS if it's bad, and never the other way round.
func TestABadKeyIsReplaced(t *testing.T) {
	nas := t.TempDir()
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}, Standby: &StandbyConfig{},
		FileStore: FileStoreConfig{Root: filepath.Join(nas, "files"), Mount: nas}}
	open := func(cfg QueueConfig, job string) *QueueNode {
		t.Helper()
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if job == "" {
			return n
		}
		if j, err := n.Queue.Job(t.Context(), job); err != nil || len(j.Spec.Run.Command) != 1 {
			t.Fatalf("private work can't be read: %v", err)
		}
		return n
	}
	n := open(cfg, "")
	if _, err := n.Queue.SetPolicy(t.Context(), []byte("version: 1\nprojects:\n  test:\n    weight: 1\n    stored_on: []\n"), 0); err != nil {
		t.Fatal(err)
	}
	job := submitStandby(t, n, "one")
	seal := n.members.seal
	if err := errors.Join(n.Close(), os.MkdirAll(cfg.FileStore.Root, 0o700), os.WriteFile(filepath.Join(cfg.FileStore.Root, nasKey(seal.ID())), []byte(seal.Key()), 0o600)); err != nil {
		t.Fatal(err)
	}
	home := filepath.Join(filepath.Dir(cfg.DB), contract.PrivateWorkKey)
	for _, bad := range []string{"", seal.Key()[:20], store.NewSealKey(), "gone"} {
		if err := os.WriteFile(home, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if bad == "gone" {
			os.Remove(home)
		}
		n := open(cfg, job)
		if !n.standing.home {
			t.Error("without its key, home counts as another member, whose files go to the leader")
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		if key, err := os.ReadFile(home); string(key) != seal.Key() {
			t.Errorf("home doesn't have its key back: %v", err)
		}
	}

	// A backup opens in a new place, with the log on and off.
	copies, err := filepath.Glob(filepath.Join(filepath.Dir(cfg.DB), store.StandbyDir, "copy-*.db"))
	if err != nil || len(copies) != 1 {
		t.Fatal(copies, err)
	}
	backup, err := os.ReadFile(copies[0])
	if err != nil {
		t.Fatal(err)
	}
	for _, on := range []*StandbyConfig{{}, nil} {
		c := cfg
		c.DB, c.Standby = filepath.Join(t.TempDir(), "queue.db"), on
		if err := os.WriteFile(c.DB, backup, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := open(c, job).Close(); err != nil {
			t.Fatal(err)
		}
	}

	cfg.Standby = nil
	if err := open(cfg, job).Close(); err != nil {
		t.Fatal(err)
	}
	plain, err := os.ReadFile(cfg.DB)
	if err != nil || bytes.Contains(plain, []byte(`"sealed":"`)) {
		t.Errorf("an older release can't read private work: %v", err)
	}
}
