package myce

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

// One worker's disk sweep, through the real dev queue and worker: a succeeded
// attempt goes at once, failed attempts stay for their retention window until
// the disk is tight, the oldest failure goes first and only as much as the
// floor needs, a running attempt is never touched, and the window still ends
// on time. Interrupted input staging follows its attempt (#2602); a legacy
// staging folder without an attempt identity stays.
func TestDevDiskSweepReclaimsOnlyWhatNothingNeeds(t *testing.T) {
	root := t.TempDir()
	state := filepath.Join(root, "workers", "fake-1")
	// A synthetic volume whose free space moves only with what the worker
	// writes under its state folder. Other users' bytes stay constant, so the
	// sweep's own measurement of them stays at zero headroom.
	const total, block, mib = uint64(4 << 30), uint64(64 << 20), uint64(1 << 20)
	floor := jobfiles.DiskFloor(total)
	target := floor + block // The sweep's idle target on this volume.
	var foreign atomic.Uint64
	foreign.Store(total - target - 96*mib)
	owned := func() uint64 {
		seen := map[uint64]bool{}
		var bytes uint64
		_ = filepath.WalkDir(state, func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if info, err := d.Info(); err == nil {
				if st, ok := info.Sys().(*syscall.Stat_t); ok && !seen[st.Ino] {
					seen[st.Ino] = true
					bytes += uint64(st.Blocks) * 512
				}
			}
			return nil
		})
		return bytes
	}
	probe := func(string) (DiskReading, error) {
		used := min(total, foreign.Load()+owned())
		return DiskReading{Volume: "sweep-fixture", TotalBytes: total, FreeBytes: total - used, BlockBytes: block}, nil
	}
	var clock Clock
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"),
		FileStore: filepath.Join(root, "file-store"), FileRetention: DefaultFileRetention,
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 1, Interval: 50 * time.Millisecond,
		EnvironmentCacheLimit: 1 << 30,
		configureWorker: func(w *Worker) {
			w.Clock, w.DiskProbe = clock, probe
		},
	}, func(q *Queue) { clock = q.clock })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := d.Client()
	run := func(name string, script string) *Job {
		t.Helper()
		s := spec("experiment")
		s.Name, s.Resumable, s.Needs.MemoryGB = name, false, 0.25
		s.Run.Command = []string{"sh", "-c", script}
		var j Job
		if err := client.Call(ctx, "POST", "/api/jobs", s, &j); err != nil {
			t.Fatal(err)
		}
		return &j
	}
	finish := func(j *Job, want string) *Job {
		t.Helper()
		done, err := client.Wait(ctx, j.ID)
		if err != nil {
			t.Fatal(err)
		}
		if done.State != want {
			t.Fatalf("%s finished %s, want %s: %s", j.Spec.Name, done.State, want, done.Reason)
		}
		return done
	}
	folder := func(j *Job, name string) string {
		return filepath.Join(state, "job-files", j.ID, name)
	}
	exists := func(path string) bool {
		_, err := os.Lstat(path)
		return err == nil
	}
	released := func(j *Job) bool {
		current, err := client.GetJob(ctx, j.ID)
		return err == nil && current.ReleaseConfirmed
	}
	write := func(n uint64) string {
		return "head -c " + strconv.FormatUint(n*mib, 10) + " /dev/urandom > \"$TMPDIR/blob\""
	}

	// A succeeded attempt's folder is reclaimed as soon as it is released.
	succeeded := finish(run("succeeded", write(1)), "succeeded")
	await(t, func() bool { return released(succeeded) && !exists(folder(succeeded, "1")) })

	// Two failures, oldest first, are kept by their retention window while
	// the disk has room.
	older := finish(run("older-failure", write(32)+"; exit 3"), "failed")
	await(t, func() bool { return released(older) })
	newer := finish(run("newer-failure", write(32)+"; exit 3"), "failed")
	await(t, func() bool { return released(newer) })
	staged, legacy := folder(older, jobfiles.InputStagePattern(1)+"777"), folder(older, ".inputs-legacy")
	for _, dir := range []string{staged, legacy} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "part"), make([]byte, 64<<10), 0600); err != nil {
			t.Fatal(err)
		}
	}
	quick := finish(run("quick", "true"), "succeeded")
	await(t, func() bool { return released(quick) && !exists(folder(quick, "1")) })
	if !exists(folder(older, "1")) || !exists(folder(newer, "1")) {
		t.Fatal("failed attempts' files were reclaimed inside their retention window with room on disk")
	}

	advance := func(seconds float64) {
		t.Helper()
		if err := client.Call(ctx, "POST", "/api/dev/clock/advance", map[string]float64{"seconds": seconds}, nil); err != nil {
			t.Fatal(err)
		}
	}
	// A running attempt fills the disk below the sweep's target. The next
	// minute's sweep reclaims the oldest failure, and only that.
	gate := filepath.Join(root, "finish-live")
	ready := filepath.Join(root, "live-ready")
	live := run("live", write(48)+"; touch "+ready+"; while [ ! -e "+gate+" ]; do sleep 0.05; done")
	await(t, func() bool { return exists(ready) })
	if free, _ := probe(state); free.FreeBytes >= target || free.FreeBytes <= floor {
		t.Fatalf("fixture free=%d not between floor=%d and target=%d", free.FreeBytes, floor, target)
	}
	advance(diskSweepInterval.Seconds() + 1)
	await(t, func() bool { return !exists(folder(older, "1")) })
	if !exists(folder(newer, "1")) {
		t.Fatal("sweep reclaimed the newer failure although the oldest freed enough")
	}
	current, err := client.GetJob(ctx, live.ID)
	if err != nil || current.State != "running" || !exists(folder(live, "1")) {
		t.Fatalf("running attempt disturbed: %+v %v", current, err)
	}
	if !exists(legacy) {
		t.Fatal("legacy staging without an attempt identity was reclaimed")
	}

	// The retention window still ends on time for what pressure left.
	advance(DefaultFileRetention.Seconds() + 60)
	await(t, func() bool { return !exists(folder(newer, "1")) && !exists(staged) })
	if !exists(folder(live, "1")) || !exists(legacy) {
		t.Fatal("retention expiry reclaimed a running attempt or unidentified staging")
	}
	if err := os.WriteFile(gate, nil, 0600); err != nil {
		t.Fatal(err)
	}
	done := finish(live, "succeeded")
	await(t, func() bool { return released(done) && !exists(folder(done, "1")) })
}
