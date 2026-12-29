package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestTruncatedLogSpoolSendsNoInventedBytes(t *testing.T) {
	s, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	if _, err := s.Write([]byte("first line\nsecond line\n")); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(s.path, int64(len("first line\n"))); err != nil {
		t.Fatal(err)
	}
	api := &fakeAPI{}
	w := &worker{cfg: Config{API: api}}
	a := &attempt{ref: ref1, spool: s}
	err = w.flushAttempt(t.Context(), a, true)
	if len(api.logs) != 0 || s.sent != 0 {
		t.Fatalf("truncated spool sent %q and advanced to %d", api.logs, s.sent)
	}
	if !errors.Is(err, errSpool) || !errors.Is(err, io.ErrUnexpectedEOF) || retryable(err) {
		t.Fatalf("expected a local short-read error that allows result delivery, got %v", err)
	}
}

// An attempt draining its log backlog over a slow link before its result
// never holds up the machine's check-ins.
func TestLogDrainDoesNotDelayCheckins(t *testing.T) {
	h := newHarness(t)
	ref2 := contract.AttemptRef{Job: "job-2", Attempt: 1}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1), start(ref2)}})
	h.cycle()
	h.until(func() bool { return h.phase(ref1, contract.PhaseRunning)() && h.phase(ref2, contract.PhaseRunning)() }, false)
	finishing := h.runner.proc(0)
	if _, err := h.runner.spec(0).Logs.Write([]byte("backlog\n")); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	h.api.mu.Lock()
	h.api.logGate = gate
	h.api.mu.Unlock()
	finishing.exit(contract.Exit{Code: 0})
	h.w.mu.Lock()
	sp := h.w.attempts[finishing.ref].spool
	h.w.mu.Unlock()
	for deadline := time.Now().Add(5 * time.Second); sp.send.TryLock(); { // until the drain holds the sender, waiting on the link
		sp.send.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the result's log drain never started")
		}
		time.Sleep(time.Millisecond)
	}
	done := make(chan struct{})
	go func() { h.cycle(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		close(gate)
		t.Fatal("a check-in waited on another attempt's log delivery")
	}
	close(gate)
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
}

// Offline for N periods: jobs keep running, nothing new starts, and the
// buffered logs arrive in order, before the result.
func TestOfflineBuffersLogsInOrder(t *testing.T) {
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	logs := h.runner.spec(0).Logs
	h.api.setOffline(true)
	var want strings.Builder
	for i := range 5 {
		line := "line " + string(rune('0'+i)) + "\n"
		want.WriteString(line)
		if _, err := logs.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(firstPeriod)
		h.cycle()
	}
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	for range 3 {
		h.clock.Advance(firstPeriod)
		h.cycle()
	}
	if h.runner.count() != 1 {
		t.Fatal("started work while offline")
	}
	if _, killed, _ := h.runner.proc(0).state(); killed != 0 {
		t.Fatal("offline killed a running job")
	}
	h.api.setOffline(false)
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != want.String() {
		t.Fatalf("logs %q, want %q", got, want.String())
	}
}

// A reader shows each chunk as text, so a chunk never splits a character.
func TestLogChunksKeepCharactersWhole(t *testing.T) {
	s, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	write := func(text string) {
		if _, err := s.Write([]byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	read := func(last bool, want string) {
		t.Helper()
		got, err := s.next(last)
		if err != nil || string(got) != want {
			t.Fatalf("chunk of %d bytes, want %d: %v", len(got), len(want), err)
		}
		s.sent += int64(len(got))
	}
	write("caf\xc3")
	read(false, "caf")
	read(false, "") // wait for the rest
	write("\xa9 ")
	read(false, "\u00e9 ")
	long := strings.Repeat("\u20ac", contract.LogSpanLimit/3+1) // no line break, and 3 does not divide the limit
	write(long)
	whole := contract.LogSpanLimit / 3 * 3
	read(true, long[:whole])
	read(true, long[whole:])
	write("end\xe2\x82") // not text, and nothing follows
	read(false, "end")
	read(true, "\xe2\x82")
}

// logQueue serves only the log route of the real handler.
type logQueue struct {
	contract.Queue
	logs *fakeAPI
}

func (q logQueue) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	return q.logs.AppendLogs(ctx, b)
}

type noBlobs struct{ contract.Blobs }

func (noBlobs) Handler() http.Handler { return http.NotFoundHandler() }

// A local log bookkeeping failure (the sent offset can't be written:
// scratch is full) never costs a finished attempt its result: the logs the
// queue accepted count as sent, and the result with its uploaded outputs
// is delivered, logs first. After a lost reply the queue's refusal names
// the byte it stands at, and the worker carries on from there.
func TestLogCursorFailureKeepsTheResult(t *testing.T) {
	t.Run("replicated lost append across restart", func(t *testing.T) {
		root := t.TempDir()
		prefix := "private installer output\n"
		first := "command output\xff\n"
		if err := os.WriteFile(filepath.Join(root, "log"), []byte(prefix+first), 0600); err != nil {
			t.Fatal(err)
		}
		rec := record{Dirs: contract.AttemptDirs{Root: root}, LogBase: int64(len(prefix)), Custody: &contract.Custody{}}
		logs := &fakeAPI{session: "first", loseLogReply: true}
		open := func() (*worker, *attempt) {
			spool, err := openAttemptSpool(rec)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(spool.close)
			server := httptest.NewServer(api.Handler(logQueue{logs: logs}, noBlobs{}, api.Options{Token: "test"}))
			t.Cleanup(server.Close)
			c, err := client.New(client.Config{Queue: server.URL, Token: "test", HTTP: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			w := &worker{cfg: Config{Cluster: "cluster", API: c}, session: logs.session}
			return w, &attempt{ref: ref1, spool: spool}
		}
		w, a := open()
		if err := w.flushAttempt(t.Context(), a, false); !retryable(err) {
			t.Fatalf("expected lost reply, got %v", err)
		}
		a.spool.close()
		logs.session = "next"
		w, a = open()
		more := strings.Repeat("x", contract.LogSpanLimit+1)
		if _, err := a.spool.Write([]byte(more)); err != nil {
			t.Fatal(err)
		}
		if err := w.flushAttempt(t.Context(), a, true); err != nil {
			t.Fatal(err)
		}
		if strings.Join(logs.logs, "") != first+more || a.spool.sent != a.spool.length() {
			t.Fatal("private prefix, missing bytes or duplicate log after rebind")
		}
		// A copied job ended: what no copy holds goes apart from what one does.
		a.launch.SavesWhole = true
		tail := fmt.Sprint(a.spool.length() - a.spool.base + 6)
		if err := os.WriteFile(filepath.Join(root, contract.LogTailFile), []byte(tail), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := a.spool.Write([]byte("copiednot copied")); err != nil {
			t.Fatal(err)
		}
		if err := w.flushAttempt(t.Context(), a, true); err != nil {
			t.Fatal(err)
		}
		if logs.logsTail != "not copied" || !strings.HasSuffix(strings.Join(logs.logs, "|"), "|copied|not copied") {
			t.Fatalf("its tail came as %q", logs.logsTail)
		}
	})
	h := newHarness(t)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.Outputs = map[string]string{"r.txt": "r.txt"} })}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	spec := h.runner.spec(0)
	// The offset's temporary file can't be written.
	if err := os.MkdirAll(filepath.Join(spec.Dirs.Root, "log.sent.tmp", "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := spec.Logs.Write([]byte("one\n")); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(firstPeriod)
	h.cycle() // a background flush: the chunk is accepted, the offset write fails
	if r, ok := h.report(ref1); !ok || r.Phase != contract.PhaseRunning {
		t.Fatalf("a log offset failure let the attempt go: %+v", r)
	}
	spec.Logs.Write([]byte("two\n"))
	os.WriteFile(filepath.Join(spec.Dirs.Work, "r.txt"), []byte("hi\n"), 0o600)
	h.runner.proc(0).exit(contract.Exit{Code: 0})
	h.until(func() bool { _, ok := h.api.result(); return ok }, false)
	res, _ := h.api.result()
	if !res.Success || res.Outputs["r.txt"].SizeBytes != 3 {
		t.Fatalf("result %+v", res)
	}
	h.api.mu.Lock()
	got := strings.Join(h.api.logs, "")
	h.api.mu.Unlock()
	if got != "one\ntwo\n" {
		t.Fatalf("logs %q", got)
	}
}
