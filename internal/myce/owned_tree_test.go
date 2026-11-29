package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func setupMountedAttempt(t *testing.T) (worker, attempt string, at time.Time) {
	t.Helper()
	worker, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	attempt = filepath.Join(worker, "job-files", "released", "1")
	if err := os.MkdirAll(filepath.Join(attempt, "mount here"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(attempt, "ordinary"), []byte("attempt data"), 0600); err != nil {
		t.Fatal(err)
	}
	st := workerState{PublishedAttempt: &Execution{ID: "released", Attempt: 1}}
	if err := saveWorkerJSON(worker, "state-attempt-released.json", st); err != nil {
		t.Fatal(err)
	}
	return worker, attempt, time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
}

func attemptMountCollector(readMounts func() ([]string, error)) *attemptFilesCollector {
	return &attemptFilesCollector{
		ctx: context.Background(), mountPoints: readMounts,
		report: AttemptFilesCollection{Reasons: map[string]int64{}},
	}
}

func assertAttemptMountRefused(t *testing.T, worker, mount string, at time.Time, readMounts func() ([]string, error)) {
	t.Helper()
	c := attemptMountCollector(readMounts)
	err := pruneAttemptFiles(worker, at, c)
	if !errors.Is(err, errMountBoundary) || !strings.Contains(err.Error(), mount) {
		t.Fatalf("expected mount refusal identifying %q, got %v", mount, err)
	}
	m := &Machine{HygieneCollection: &WorkerHygieneCollection{Scratch: &c.report}}
	publicWorkerCollection(m)
	if _, ok := m.HygieneCollection.Scratch.Reasons["mount_boundary"]; !ok || c.report.ReclaimedBytes != 0 {
		t.Fatalf("expected visible mount refusal without reclaim: %+v", m.HygieneCollection.Scratch)
	}
}

func assertAttemptCollectedOnRetry(t *testing.T, worker, attempt string, at time.Time, readMounts func() ([]string, error)) {
	t.Helper()
	c := attemptMountCollector(readMounts)
	if err := pruneAttemptFiles(worker, at.Add(time.Minute), c); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(attempt); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("attempt retained after mount was removed: %v", err)
	}
	if _, ok := c.report.Reasons["mount_boundary"]; ok {
		t.Fatalf("stale mount refusal after retry: %+v", c.report)
	}
}

func assertMode(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != mode {
		t.Fatalf("%q: mode %o, want %o", path, st.Mode().Perm(), mode)
	}
}

func TestOwnedTreeAttemptMountTableRefusalAndRetry(t *testing.T) {
	for _, mountRoot := range []string{"descendant", "attempt", "job", "collection root"} {
		t.Run(mountRoot, func(t *testing.T) {
			worker, attempt, at := setupMountedAttempt(t)
			if err := os.Chmod(attempt, 0500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(attempt, 0700) })
			mount := filepath.Join(attempt, "mount here")
			switch mountRoot {
			case "attempt":
				mount = attempt
			case "job":
				mount = filepath.Dir(attempt)
			case "collection root":
				mount = filepath.Dir(filepath.Dir(attempt))
			}
			assertAttemptMountRefused(t, worker, mount, at, func() ([]string, error) {
				return []string{mount}, nil
			})
			assertMode(t, attempt, 0500)
			if data, err := os.ReadFile(filepath.Join(attempt, "ordinary")); err != nil || string(data) != "attempt data" {
				t.Fatalf("preflight changed attempt contents: %q, %v", data, err)
			}
			assertAttemptCollectedOnRetry(t, worker, attempt, at, func() ([]string, error) {
				return []string{worker, attempt + "-sibling"}, nil
			})
		})
	}
}

func TestOwnedTreeRetainsWhenMountTableUnavailable(t *testing.T) {
	worker, attempt, at := setupMountedAttempt(t)
	failure := errors.New("mount table unavailable")
	c := attemptMountCollector(func() ([]string, error) { return nil, failure })
	if err := pruneAttemptFiles(worker, at, c); !errors.Is(err, failure) {
		t.Fatalf("expected unreadable mount table error, got %v", err)
	}
	if _, err := os.Lstat(filepath.Join(attempt, "ordinary")); err != nil {
		t.Fatal("attempt changed without a mount table", err)
	}
}
