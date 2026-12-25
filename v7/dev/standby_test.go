package dev

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/standby"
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
			cfg.Standby = &standby.Config{}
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

// A second process on the same folder is refused before it touches a file.
func TestASecondQueueLeavesTheFirstAlone(t *testing.T) {
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}, Standby: &standby.Config{}}
	first, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	upload := filepath.Join(filepath.Dir(cfg.DB), "tmp", "upload")
	if err := os.WriteFile(upload, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ids := []string{submitStandby(t, first, "before")}
	running, err := filepath.EvalSymlinks(filepath.Join(filepath.Dir(cfg.DB), store.StandbyDir, "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	wal, err := os.Stat(running + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	for _, on := range []*standby.Config{{}, nil} {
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
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue", "queue.db"), Clock: contract.SystemClock{}, Standby: &standby.Config{}}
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
		for _, on := range []*standby.Config{{}, nil} {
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
