package myce

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// BenchmarkQueueStartupHistory starts the real SQLite queue on an owned
// synthetic database. Setup and shutdown are excluded from the timings.
// Run with -benchtime=1x. On Linux the benchmark evicts only its own fixture
// file before opening. The slow-storage reproduction ran in a disposable
// Linux VM with the benchmark process limited to 100 block read IOPS.
// On other systems it measures the warm start.
func BenchmarkQueueStartupHistory(b *testing.B) {
	b.StopTimer()
	dir := b.TempDir()
	path := filepath.Join(dir, "queue.db")
	now := time.Now()
	if err := PrepareStateRoots(dir); err != nil {
		b.Fatal(err)
	}
	seedStartupHistory(b, path, now)
	for range b.N {
		if runtime.GOOS == "linux" {
			f, err := os.Open(path)
			if err != nil {
				b.Fatal(err)
			}
			info, err := f.Stat()
			if err == nil {
				err = f.Sync() // DONTNEED only evicts clean pages.
			}
			if err == nil {
				err = storageCacheBypass(f, 0, info.Size())
			}
			f.Close()
			if err != nil {
				b.Fatal(err)
			}
		}
		var schema, rows time.Time
		started := time.Now()
		b.StartTimer()
		q, err := Open(path, filepath.Join(dir, "checkpoints"), RealClock{}, WithStartupTrace(func(phase string) {
			switch phase {
			case "load_schema":
				schema = time.Now()
			case "load_record_rows":
				rows = time.Now()
			}
		}))
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		elapsed := time.Since(started)
		rowTime := rows.Sub(schema)
		b.ReportMetric(float64(rowTime)/float64(time.Second), "rows-s")
		b.Logf("record rows %s, queue open %s", rowTime, elapsed)
		// Allow the incumbent's minute of startup for the full open, including
		// read-ahead. The failed candidate spent over two minutes on rows alone.
		if schema.IsZero() || rows.IsZero() || rowTime > 30*time.Second || elapsed > time.Minute {
			b.Errorf("startup exceeded the 30s record-row or 60s queue-open budget")
		}
		if len(q.s.Jobs) != startupHistoryJobs {
			b.Fatalf("reopened %d jobs, want %d", len(q.s.Jobs), startupHistoryJobs)
		}
		if err := q.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

const (
	startupHistoryJobs  = 14_214
	startupHistoryLogs  = 934_238
	startupHistoryUsage = 557_652
)

func seedStartupHistory(b *testing.B, path string, now time.Time) {
	b.Helper()
	db, err := openQueueSQLite(path)
	if err != nil {
		b.Fatal(err)
	}
	// These fixture writes are disposable. Chunk them to avoid a second copy
	// of the entire history in the WAL.
	if _, err := db.Exec("PRAGMA synchronous=OFF"); err != nil {
		b.Fatal(err)
	}
	stateBytes := 0
	field := base64.RawURLEncoding.EncodeToString
	for first := 0; first < startupHistoryJobs; first += 128 {
		end := min(first+128, startupHistoryJobs)
		tx, err := db.Begin()
		if err != nil {
			b.Fatal(err)
		}
		put := func(rowID int, key string, data []byte) {
			b.Helper()
			if _, err := tx.Exec("INSERT INTO queue_state(rowid,key,data) VALUES(?,?,?)", rowID, key, data); err != nil {
				b.Fatal(err)
			}
			stateBytes += len(data)
		}
		marshal := func(value any) []byte {
			b.Helper()
			data, err := json.Marshal(value)
			if err != nil {
				b.Fatal(err)
			}
			return data
		}
		if first == 0 {
			if _, err := tx.Exec("INSERT INTO queue(id,data) VALUES(1,?)", normalizedQueueMarker); err != nil {
				b.Fatal(err)
			}
			put(startupHistoryJobs*12+1, "state", marshal(state{Schema: persistedSchema, FairUsageVersion: 1}))
		}
		for i := first; i < end; i++ {
			id := fmt.Sprintf("%032x", i+1)
			rowID := 1 + (i*4597%startupHistoryJobs)*12
			key := "jobs/" + id
			j := Job{ID: id, State: "succeeded", Attempt: 1, FinishedAt: &now, Reason: strings.Repeat("x", 10800)}
			if i == 0 {
				j.State, j.FinishedAt, j.Reason = "queued", nil, ""
			}
			if i < 11111 {
				prefix := fieldPrefix(key)
				put(rowID, prefix, marshal(j))
				if i < 10750 {
					put(rowID+1, prefix+field([]byte("$refs")), marshal([]string{strings.Repeat("x", 14750)}))
				}
				if i < 3402 {
					transition := &AdmissionWaitSnapshot{At: now, Attempt: 1, Predicate: "waiting"}
					for n := range 8 {
						transition.Targets = append(transition.Targets, AdmissionWaitTarget{
							Host: fmt.Sprintf("fixture-%d", n), Machine: "fixture", Session: "fixture",
							Predicates:    []string{"host_memory", "device_memory", "cpu"},
							RequiredCores: 4, AvailableCores: 2, RequiredHostGB: 16, AvailableHostGB: 8,
							RequiredDeviceGB: 24, AvailableDeviceGB: 8, HostMemoryKnown: true, DeviceMemoryKnown: true,
						})
					}
					wait := AdmissionWaitEvidence{First: transition, Latest: transition}
					for range 42 {
						wait.Transitions = append(wait.Transitions, transition)
					}
					put(rowID+2, prefix+field([]byte("admission_wait")), marshal(wait))
				}
			} else {
				put(rowID, key, marshal(j))
			}
			put(rowID+3, fmt.Sprintf("submissions/%064x", i), marshal(submissionRecord{Kind: submissionBinding, JobID: id, Created: &now}))
			if i < 5_554 {
				put(rowID+4, fmt.Sprintf("submissions/%064x", startupHistoryJobs+i), marshal(submissionRecord{Kind: submissionBinding, JobID: id, Created: &now}))
			}
			if i < 12_129 {
				put(rowID+5, "file_input_claims/"+id, marshal(FileInputClaim{ID: id, At: now, SettledAt: now}))
			}
		}
		// Interleave log pages with scattered job rows to exercise the disk
		// geometry of an aged SQLite database. The bytes are generated strings.
		if _, err := tx.Exec(`WITH RECURSIVE n(i) AS (SELECT ? UNION ALL SELECT i+1 FROM n WHERE i+1<?)
			INSERT INTO logs(job,attempt,text) SELECT printf('%032x',i%?+1),1,hex(zeroblob(1700)) FROM n`,
			first*startupHistoryLogs/startupHistoryJobs, end*startupHistoryLogs/startupHistoryJobs, startupHistoryJobs); err != nil {
			b.Fatal(err)
		}
		if _, err := tx.Exec(`WITH RECURSIVE n(i) AS (SELECT ? UNION ALL SELECT i+1 FROM n WHERE i+1<?)
			INSERT INTO usage_samples SELECT i,1,'synthetic','cpu','','','',0,1,0,0,1 FROM n`,
			first*startupHistoryUsage/startupHistoryJobs, end*startupHistoryUsage/startupHistoryJobs); err != nil {
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	b.Logf("fixture: %d jobs, %d queue-state payload bytes, %d log rows, %d usage samples", startupHistoryJobs, stateBytes, startupHistoryLogs, startupHistoryUsage)
}
