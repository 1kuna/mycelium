package core

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestRunningLogRetainsBoundedEndAcrossRestart(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("running"))
	ref := e.start("worker", "session")
	const limit = 64 << 10
	const chunk = 16 << 10
	var offset int64
	write := func(i int, live bool) {
		t.Helper()
		data := strings.Repeat(string(rune('a'+i%26)), chunk-1) + "\n"
		c := contract.LogChunk{Ref: ref, Span: &contract.LogSpan{Stream: "combined", Offset: offset, Count: chunk, Data: []byte(data)}}
		_, err := e.q.db.Write(func(tx *store.Tx) error { return appendLog(tx, c, t0, live, limit) })
		must(t, err)
		offset += chunk
	}
	for i := range 4 {
		write(i, true)
	}
	before := processWriteBytes()
	for i := 4; i < 100; i++ {
		write(i, true)
	}
	if after := processWriteBytes(); before > 0 && after > before {
		t.Logf("96 appends wrote %d disk bytes; %.0f bytes/hour at one append per second", after-before, float64(after-before)*3600/96)
	}
	e.reopen()
	write(100, true)
	logs, err := e.q.Logs(t.Context(), ref.Job, 0)
	must(t, err)
	if len(logs) != 5 || logs[0].Text != "mycelium: 1589248 bytes of earlier log output removed\n" ||
		!strings.HasPrefix(logs[4].Text, "wwww") {
		t.Fatalf("retained %d rows, first %.120q, last %.120q", len(logs), logs[0].Text, logs[len(logs)-1].Text)
	}
	after, err := e.q.Logs(t.Context(), ref.Job, logs[0].Seq)
	must(t, err)
	if len(after) != 4 {
		t.Fatalf("read %d rows after the notice", len(after))
	}

	must(t, e.complete("worker", "session", ref, true, contract.OutcomeAccepted, nil))
	write(101, false)
	logs, err = e.q.Logs(t.Context(), ref.Job, 0)
	must(t, err)
	if len(logs) != 6 {
		t.Fatalf("late append trimmed finished output: %d rows", len(logs))
	}
}

func TestLogGapRetriesFromTheDurableCursor(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("gap"))
	ref := e.start("worker", "session")
	var from int64
	b := contract.LogBatch{Machine: "worker", Session: "session", Chunks: []contract.LogChunk{{
		Ref: ref, Span: &contract.LogSpan{Stream: "combined", SkipFrom: &from, Offset: 128, Count: 4, Data: []byte("new\n")},
	}}}
	must(t, e.q.AppendLogs(t.Context(), b))
	e.reopen()
	var conflict *contract.APIError
	if err := e.q.AppendLogs(t.Context(), b); !errors.As(err, &conflict) || conflict.LogOffset == nil || *conflict.LogOffset != 132 {
		t.Fatalf("retry got %v, want durable cursor 132", err)
	}
	logs, err := e.q.Logs(t.Context(), ref.Job, 0)
	must(t, err)
	if len(logs) != 1 || logs[0].Text != "\nmycelium: 128 bytes of log output skipped\nnew\n" {
		t.Fatalf("gap log: %+v", logs)
	}
}

func TestRunningLogKeepsItsEndAfterQueueDowngrade(t *testing.T) {
	e := newEnv(t)
	e.submit(spec("running"))
	ref := e.start("worker", "session")
	const limit = 64 << 10
	const chunk = 4 << 10
	var offset int64
	appendText := func(text string, trim bool) {
		t.Helper()
		c := contract.LogChunk{Ref: ref, Span: &contract.LogSpan{Stream: "combined", Offset: offset, Count: int64(len(text)), Data: []byte(text)}}
		// The older queue appends the same span without retention metadata.
		_, err := e.q.db.Write(func(tx *store.Tx) error { return appendLog(tx, c, t0, trim, limit) })
		must(t, err)
		offset += int64(len(text))
	}
	for range 32 {
		appendText(strings.Repeat("x", chunk), true)
	}
	const failure = "fatal: preserve this failure\n"
	appendText(failure, true)
	appendText(strings.Repeat("y", chunk), false)
	appendText(strings.Repeat("z", chunk), false)
	e.reopen()
	appendText("end\n", true)
	rows, err := e.q.Logs(t.Context(), ref.Job, 0)
	must(t, err)
	if len(rows) == 0 || !strings.HasPrefix(rows[0].Text, "mycelium: ") {
		t.Fatalf("missing trim notice across %d rows", len(rows))
	}
	var size int
	var found bool
	for _, row := range rows[1:] {
		size += len(row.Text)
		found = found || row.Text == failure
	}
	if !found || size > limit || size <= limit-chunk {
		t.Fatalf("retained %d bytes across %d rows, failure present: %t", size, len(rows), found)
	}
}

// Linux reports bytes charged to this process, including SQLite's WAL.
func processWriteBytes() int64 {
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if n, ok := strings.CutPrefix(line, "write_bytes: "); ok {
			bytes, _ := strconv.ParseInt(n, 10, 64)
			return bytes
		}
	}
	return 0
}
