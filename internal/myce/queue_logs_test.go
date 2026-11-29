package myce

import (
	"context"
	"strings"
	"testing"
	"time"
)

func seedQueueLogPage(t testing.TB, q *Queue, id string) {
	t.Helper()
	tx, err := q.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	text := strings.Repeat("x", logReplayRecordSize)
	for range 256 {
		if _, err := tx.Exec("INSERT INTO logs(job,attempt,text) VALUES(?,1,?)", id, text); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueLogsReadDoesNotOccupyWriter(t *testing.T) {
	q, _ := fixture(t)
	job := submit(t, q, spec("experiment"))
	if err := q.update(func() error {
		q.touchJob(job.ID).EnvironmentFailureLog = "saved diagnostic\n"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	seedQueueLogPage(t, q, job.ID)
	admissionWaitBenchmarkSettle(q)

	// Occupy both handles. Logs must wait on the read-only handle with the
	// queue mutex and writer turn available to control work.
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	writer, err := q.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	reader, err := q.usageReader.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	readWaits, writeWaits := q.usageReader.Stats().WaitCount, q.db.Stats().WaitCount
	type response struct {
		logs []Log
		err  error
	}
	done := make(chan response, 1)
	go func() {
		logs, err := q.Logs(job.ID[:8], 0, ctx)
		done <- response{logs, err}
	}()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for q.usageReader.Stats().WaitCount == readWaits {
		if q.db.Stats().WaitCount != writeWaits {
			t.Fatal("log read waited on the SQLite writer connection")
		}
		select {
		case result := <-done:
			t.Fatalf("log read returned before reader was available: %v", result.err)
		case <-ctx.Done():
			t.Fatal("log read did not reach the SQLite reader:", ctx.Err())
		case <-ticker.C:
		}
	}
	if !q.mu.TryLock() {
		t.Fatal("log read waiting for SQLite occupied the queue writer turn")
	}
	q.mu.Unlock()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.err != nil || len(result.logs) != 256 || result.logs[0].Attempt != 1 || result.logs[255].Seq != 256 {
			t.Fatalf("log page had %d records: %v", len(result.logs), result.err)
		}
	case <-ctx.Done():
		t.Fatal("log read never completed:", ctx.Err())
	}
	logs, err := q.Logs(job.ID, 256, ctx)
	if err != nil || len(logs) != 1 || logs[0] != (Log{Seq: 257, Text: "saved diagnostic\n"}) {
		t.Fatalf("fallback page = %q, %v", logs, err)
	}
	logs, err = q.Logs(job.ID, 257, ctx)
	if err != nil || len(logs) != 0 {
		t.Fatalf("fallback replay = %q, %v", logs, err)
	}
}

func BenchmarkQueueLogReadPage(b *testing.B) {
	q, _ := fixture(b)
	job, err := q.Submit(spec("experiment"))
	if err != nil {
		b.Fatal(err)
	}
	seedQueueLogPage(b, q, job.ID)
	admissionWaitBenchmarkSettle(q)
	var lock time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var span requestSpan
		ctx := context.WithValue(b.Context(), requestSpanKey{}, &span)
		logs, err := q.Logs(job.ID, 0, ctx)
		if err != nil || len(logs) != 256 {
			b.Fatalf("log page had %d records: %v", len(logs), err)
		}
		lock += span.hold
	}
	b.ReportMetric(float64(lock.Nanoseconds())/float64(b.N), "lock-ns/op")
	b.ReportMetric(256*logReplayRecordSize, "log-bytes/op")
}
