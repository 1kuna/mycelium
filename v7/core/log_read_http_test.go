package core

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func largeLog(t *testing.T, chunks int, text string) (http.Handler, string) {
	t.Helper()
	e := newEnv(t)
	j := e.submit(spec("print"))
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		for range chunks {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: j.ID, Attempt: 1, Text: text}, j.ID, t0.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	return api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}), "/api/jobs/" + j.ID + "/logs"
}

func logRequest(path string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer fixture")
	return req
}

func TestLogHTTPPageByteLimit(t *testing.T) {
	h, path := largeLog(t, 24, strings.Repeat("<", contract.LogSpanLimit))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, logRequest(path+"?page=1"))
	if w.Code != http.StatusOK || w.Body.Len() > 2<<20 {
		t.Fatalf("first log page: HTTP %d, %d bytes", w.Code, w.Body.Len())
	}
}

// The previous CLI and Python client keep reading only after a full array
// of 256 chunks. Exercise that exact loop across byte-bounded internal pages.
func TestLogHTTPLegacyContinuation(t *testing.T) {
	const chunks = 260
	text := strings.Repeat("<", 2048)
	h, path := largeLog(t, chunks, text)
	after := int64(2)
	seen := 0
	for {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, logRequest(fmt.Sprintf("%s?after=%d", path, after)))
		var logs []contract.Log
		if err := json.Unmarshal(w.Body.Bytes(), &logs); w.Code != http.StatusOK || err != nil {
			t.Fatalf("legacy logs: HTTP %d, %v", w.Code, err)
		}
		for _, l := range logs {
			if l.Seq != after+1 || l.Text != text {
				t.Fatalf("bad chunk %d after %d", l.Seq, after)
			}
			after = l.Seq
			seen++
		}
		if len(logs) < 256 {
			break
		}
	}
	if seen != chunks-2 {
		t.Fatalf("read %d chunks, want %d", seen, chunks-2)
	}
}

func TestLogHTTPModernContinuation(t *testing.T) {
	const chunks = 3
	// A single chunk crosses the budget when it is escaped by JSON.
	text := strings.Repeat("<", (contract.LogPageBytes/6)+1)
	h, path := largeLog(t, chunks, text)
	after := int64(0)
	for i := 1; i <= chunks; i++ {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, logRequest(fmt.Sprintf("%s?page=1&after=%d", path, after)))
		var page contract.LogPage
		if err := json.Unmarshal(w.Body.Bytes(), &page); w.Code != http.StatusOK || err != nil {
			t.Fatalf("page %d: HTTP %d, %v", i, w.Code, err)
		}
		if len(page.Chunks) != 1 || page.Chunks[0].Seq != int64(i) || page.Chunks[0].Text != text {
			t.Fatalf("page %d: %d chunks", i, len(page.Chunks))
		}
		if i < chunks && page.Next != int64(i) || i == chunks && page.Next != 0 {
			t.Fatalf("page %d continues at %d", i, page.Next)
		}
		after = page.Next
	}

}

// Dispatch four requests together and hold each writer at its first write.
// This measures the queue heap while all replies are in flight, without
// counting any client or response recorder buffers.
func TestLogHTTPConcurrentHeap(t *testing.T) {
	h, path := largeLog(t, 48, strings.Repeat("x", contract.LogSpanLimit))
	for _, query := range []string{"", "?page=1"} {
		runtime.GC()
		runtime.GC()
		var before, live runtime.MemStats
		runtime.ReadMemStats(&before)
		const readers = 4
		ready, done := make(chan struct{}, readers), make(chan struct{}, readers)
		release := make(chan struct{})
		for range readers {
			go func() {
				h.ServeHTTP(&heldLogWriter{header: make(http.Header), ready: ready, release: release}, logRequest(path+query))
				done <- struct{}{}
			}()
		}
		for range readers {
			<-ready
		}
		runtime.ReadMemStats(&live)
		close(release)
		for range readers {
			<-done
		}
		t.Logf("query %q: four readers, 12 MiB log: %.1f MiB heap above idle at first write", query, float64(live.HeapAlloc-before.HeapAlloc)/(1<<20))
	}
}

type heldLogWriter struct {
	header  http.Header
	ready   chan<- struct{}
	release <-chan struct{}
}

func (w *heldLogWriter) Header() http.Header { return w.header }
func (w *heldLogWriter) WriteHeader(int)     {}
func (w *heldLogWriter) Write(p []byte) (int, error) {
	if w.ready != nil {
		w.ready <- struct{}{}
		w.ready = nil
		<-w.release
	}
	return len(p), nil
}

func TestLogsNoneAcknowledgesOldWorkerAndHidesExistingRows(t *testing.T) {
	e := newEnv(t)
	s := spec("run")
	s.Logs = "none"
	j := e.submit(s)
	r := e.start("m1", "s1")
	const marker = "PRIVATE_OUTPUT_MARKER"
	const old = "PRIVATE_LEGACY_OUTPUT_MARKER"
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		_, err := tx.Append(store.Logs, store.LogRow{Job: j.ID, Attempt: r.Attempt, Text: old, End: int64(len(old))}, j.ID, t0.UnixNano())
		return err
	})
	must(t, err)
	send := func() {
		t.Helper()
		batch := contract.LogBatch{Machine: "m1", Session: "s1", Chunks: []contract.LogChunk{
			{Ref: r, Text: marker},
			{Ref: r, Span: &contract.LogSpan{Stream: "combined", Offset: int64(len(old)), Count: int64(len(marker)), Data: []byte(marker)}},
		}}
		must(t, e.q.AppendLogs(e.ctx, batch))
	}
	send()
	must(t, e.complete("m1", "s1", r, false, contract.OutcomeJobFault, nil))
	rows := 0
	must(t, e.q.read(func(tx *store.Tx) error {
		return tx.Scan(store.Logs, "job=?", []any{j.ID}, func(_ string, _ []byte) error {
			rows++
			return nil
		})
	}))
	if rows != 1 {
		t.Fatalf("stored %d rows, expected only the legacy row", rows)
	}
	e.reopen()
	req := httptest.NewRequest(http.MethodGet, "/api/jobs/"+j.ID+"/logs", nil)
	req.Header.Set("Authorization", "Bearer fixture")
	reply := httptest.NewRecorder()
	api.Handler(e.q, e.blobs, api.Options{Token: "fixture"}).ServeHTTP(reply, req)
	if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != "[]" {
		t.Fatalf("logs: %d %q", reply.Code, reply.Body.String())
	}
}
