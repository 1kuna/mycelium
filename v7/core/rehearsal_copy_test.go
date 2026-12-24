package core

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/shared"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Measure the pre-copy phase on a writable standalone source. Once the
// copies are bound, only the Raft log can supply new entries.
func TestRehearsalCopy(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.submit(spec("run"))
	ref := e.start("worker", "s")
	appendLog := func(text string) error {
		return e.q.AppendLogs(t.Context(), contract.LogBatch{
			Machine: "worker", Session: "s", Chunks: []contract.LogChunk{{Ref: ref, Text: text}},
		})
	}
	block := strings.Repeat("x", 1<<20)
	for range 8 {
		if err := appendLog(block); err != nil {
			t.Fatal(err)
		}
	}
	db := e.q.db
	journal, err := db.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	// Keep the oldest pin until all three copies have been published.
	// Record the actual retained encoded bytes, including batch overhead.
	type copyResult struct {
		paths    memberfs.Paths
		pin      string
		duration time.Duration
	}
	var copies []copyResult
	for range 3 {
		dir := t.TempDir()
		copies = append(copies, copyResult{paths: memberfs.Paths{Queue: filepath.Join(dir, "queue.db"), Log: filepath.Join(dir, "log.db")}})
	}
	stop, done := make(chan struct{}), make(chan error, 1)
	walPath := e.cfg.DB + "-wal"
	wal, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	peakWAL := wal.Size()
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-ticker.C:
				if err := appendLog(block[:32<<10]); err != nil {
					done <- err
					return
				}
				current, err := os.Stat(walPath)
				if err != nil {
					done <- err
					return
				}
				peakWAL = max(peakWAL, current.Size())
			}
		}
	}()
	begin := time.Now()
	for i := range copies {
		at := time.Now()
		copies[i].pin, err = journal.BackupSeed(t.Context(), copies[i].paths)
		copies[i].duration = time.Since(at)
		if err != nil {
			break
		}
	}
	close(stop)
	if writeErr := <-done; writeErr != nil {
		t.Fatal(writeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	duration := time.Since(begin)
	seal := db.Seq()
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := shared.Seal(journal, "copy", conf, strings.NewReader("copy")); err != nil {
		t.Fatal(err)
	}
	var totalBytes, retained int64
	for i, copy := range copies {
		info, err := os.Stat(copy.paths.Queue)
		if err != nil {
			t.Fatal(err)
		}
		totalBytes += info.Size()
		seed, err := store.OpenSeed(copy.paths.Queue)
		if err != nil {
			t.Fatal(err)
		}
		base := seed.Seq()
		if base >= seal {
			t.Fatal("no writes during copy")
		}
		for seq := base + 1; seq <= seal; seq++ {
			data, err := db.JournalBatch(copy.pin, seq)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				retained += int64(len(data))
			}
			if _, err := seed.ApplyBatch(data); err != nil {
				t.Fatal(err)
			}
		}
		if err := seed.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := shared.Provision(journal, copy.paths, "copy", uint64(i+1), conf, strings.NewReader("copy")); err != nil {
			t.Fatal(err)
		}
		t.Logf("copy=%d bytes=%d seconds=%.3f MiB/s=%.2f replayed=%d", i+1, info.Size(), copy.duration.Seconds(), float64(info.Size())/(1<<20)/copy.duration.Seconds(), seal-base)
	}
	if err := journal.StopJournal(); err != nil {
		t.Fatal(err)
	}
	t.Logf("copy bytes=%d seconds=%.3f MiB/s=%.2f retained journal bytes=%d KiB/s=%.2f", totalBytes, duration.Seconds(), float64(totalBytes)/(1<<20)/duration.Seconds(), retained, float64(retained)/1024/duration.Seconds())
	t.Logf("source WAL bytes before=%d peak=%d", wal.Size(), peakWAL)
}
