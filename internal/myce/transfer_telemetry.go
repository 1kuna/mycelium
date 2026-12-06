package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
)

const (
	transferDay           = "2006-01-02"
	transferDailyLimit    = 64 << 20
	transferRetentionDays = 9 // A week of observations, plus rollover and comparison history.
	largeStorageWrite     = 64 << 20
)

// A host is identified by the directory from which its records are collected.
type transferRecord struct {
	At     int64  `json:"at"`
	Since  int64  `json:"since,omitempty"`
	Kind   string `json:"kind"`
	Via    string `json:"via"`
	Dir    string `json:"dir"`
	Event  string `json:"event,omitempty"`
	Bytes  int64  `json:"bytes,omitempty"`
	Digest string `json:"digest,omitempty"`
	Cache  string `json:"cache,omitempty"`
	Target string `json:"target,omitempty"`
}

type transferLedger struct {
	root string
	now  func() time.Time
	data chan transferRecord
	stop chan struct{}
	done chan struct{}
}

func newTransferLedger(root string, now func() time.Time) *transferLedger {
	l := &transferLedger{root: root, now: now, data: make(chan transferRecord, 1024), stop: make(chan struct{}), done: make(chan struct{})}
	go l.run()
	return l
}

func (l *transferLedger) close() { close(l.stop) }

func (l *transferLedger) record(r transferRecord) {
	if l == nil || r.Bytes <= 0 && r.Event == "" {
		return
	}
	r.At = l.now().UnixNano()
	select {
	case <-l.stop:
	case l.data <- r:
	default:
	}
}

func (l *transferLedger) run() {
	defer close(l.done)
	day := ""
	prune := func() {
		now := l.now().UTC()
		today := now.Format(transferDay)
		if today == day {
			return
		}
		day = today
		cutoff := now.AddDate(0, 0, 1-transferRetentionDays).Format(transferDay)
		entries, _ := os.ReadDir(l.root)
		for _, entry := range entries {
			date, ok := strings.CutSuffix(entry.Name(), ".jsonl")
			if !ok || date >= cutoff {
				continue
			}
			if _, err := time.Parse(transferDay, date); err == nil {
				_ = os.Remove(filepath.Join(l.root, entry.Name()))
			}
		}
	}
	prune()
	for {
		var first transferRecord
		select {
		case first = <-l.data:
		case <-l.stop:
			if len(l.data) == 0 {
				return
			}
			first = <-l.data
		}
		prune()
		batch := map[string]*bytes.Buffer{}
		add := func(record transferRecord) {
			date := time.Unix(0, record.At).UTC().Format(transferDay)
			buf := batch[date]
			if buf == nil {
				buf = &bytes.Buffer{}
				batch[date] = buf
			}
			_ = json.NewEncoder(buf).Encode(record)
		}
		add(first)
		for n := min(len(l.data), 127); n > 0; n-- {
			add(<-l.data)
		}
		if os.MkdirAll(l.root, 0700) != nil {
			continue
		}
		for date, buf := range batch {
			appendTransferBatch(filepath.Join(l.root, date+".jsonl"), buf.Bytes())
		}
	}
}

func appendTransferBatch(path string, data []byte) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return
	}
	defer f.Close()
	// Detached workers and the coordinator can share one local state directory.
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX) != nil {
		return
	}
	if st, err := f.Stat(); err == nil && st.Mode().IsRegular() && st.Size()+int64(len(data)) <= transferDailyLimit {
		if n, err := f.Write(data); err != nil || n != len(data) {
			_ = f.Truncate(st.Size())
		}
	}
}

type trafficContext struct {
	kind, cache, via string
	miss             int64
}
type trafficKey struct{}

func traffic(ctx context.Context, kind string) trafficContext {
	t, _ := ctx.Value(trafficKey{}).(trafficContext)
	if t.kind == "" {
		t.kind = kind
	}
	return t
}

func withTrafficKind(ctx context.Context, kind string) context.Context {
	t := traffic(ctx, kind)
	t.kind = kind
	return context.WithValue(ctx, trafficKey{}, t)
}

func (l *transferLedger) cacheMiss(t trafficContext, key string) trafficContext {
	if l != nil {
		if t.cache == "" {
			t.cache = key
		}
		t.miss = l.now().UnixNano()
	}
	return t
}

func (t trafficContext) record(via, dir, digest string, n int64) transferRecord {
	return transferRecord{Kind: t.kind, Via: via, Dir: dir, Digest: digest, Cache: t.cache, Since: t.miss, Bytes: n}
}

func (l *transferLedger) cacheReady(t trafficContext, via string, n int64, warm bool) {
	if warm {
		l.record(transferRecord{Kind: t.kind, Via: via, Dir: "in", Event: "cache_hit", Cache: t.cache, Bytes: n})
	} else {
		l.record(transferRecord{Kind: t.kind, Via: via, Dir: "in", Event: "cache_fill", Cache: t.cache})
	}
}

type transferReader struct {
	io.Reader
	n atomic.Int64
}

func (r *transferReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n.Add(int64(n))
	return n, err
}

type transferBody struct {
	*transferReader
	io.Closer
}

type transferResponse struct {
	http.ResponseWriter
	status int
	n      int64
}

func (w *transferResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *transferResponse) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *transferResponse) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err
}

func (w *transferResponse) ReadFrom(r io.Reader) (int64, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := io.Copy(w.ResponseWriter, r)
	w.n += n
	return n, err
}

func (l *transferLedger) servePayload(w http.ResponseWriter, r *http.Request, kind, digest string, serve http.HandlerFunc) {
	if l == nil || r.Method == http.MethodHead {
		serve(w, r)
		return
	}
	via := "queue_store"
	if r.Header.Get(sharedProxyHeader) != "" {
		via = "peer"
	}
	if (r.Method == http.MethodPost || r.Method == http.MethodPatch) && r.Body != nil {
		counted := &transferReader{Reader: r.Body}
		r.Body = transferBody{counted, r.Body}
		defer func() {
			l.record(transferRecord{Kind: kind, Via: via, Dir: "in", Digest: digest, Bytes: counted.n.Load()})
		}()
	}
	out := &transferResponse{ResponseWriter: w}
	serve(out, r)
	if r.Method == http.MethodGet && out.status >= 200 && out.status < 300 {
		l.record(transferRecord{Kind: kind, Via: via, Dir: "out", Digest: digest, Bytes: out.n})
	}
}

func (l *transferLedger) nasMirror(kind, target string) func(jobfiles.Ref, int64) func(int64) {
	if l == nil {
		return nil
	}
	return func(ref jobfiles.Ref, remaining int64) func(int64) {
		start := l.now()
		return func(n int64) {
			r := transferRecord{Kind: kind, Via: "nas", Dir: "out", Bytes: n, Target: target}
			if ref.SizeBytes >= largeStorageWrite && remaining > 0 {
				r.Since = start.UnixNano()
			}
			l.record(r)
		}
	}
}

func (l *transferLedger) serveHTTPPayload(w http.ResponseWriter, r *http.Request, serve http.HandlerFunc, forwarding bool) {
	if l == nil {
		serve(w, r)
		return
	}
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(path, filestore.BlobPath):
		digest := strings.TrimPrefix(path, filestore.BlobPath)
		if sha256Name.MatchString(digest) {
			l.servePayload(w, r, "blob", digest, serve)
			return
		}
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/files/checkpoint/resume/"):
		l.servePayload(w, r, "checkpoint", "", serve)
		return
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/jobs/") && strings.HasSuffix(path, "/logs"),
		r.Method == http.MethodPost && logUploadPath(path):
		l.servePayload(w, r, "log", "", serve)
		return
	case (r.Method == http.MethodPost && path == "/api/extensions") ||
		(r.Method == http.MethodGet && strings.HasPrefix(path, "/api/extensions/")):
		l.servePayload(w, r, "environment", "", serve)
		return
	case forwarding && (r.Method == http.MethodPatch || r.Method == http.MethodPost) && strings.HasPrefix(path, filestore.UploadPath):
		digest := strings.TrimPrefix(path, filestore.UploadPath)
		if sha256Name.MatchString(digest) || digest == "" {
			l.servePayload(w, r, "blob", digest, serve)
			return
		}
	}
	serve(w, r)
}

func uploadKind(purpose string) string {
	switch purpose {
	case jobInputUploadPurpose:
		return "input"
	case attemptOutputUploadPurpose:
		return "attempt_file"
	default:
		return "blob"
	}
}

func (l *transferLedger) queueUpload(r *http.Request, root string) func(FileRef, string) func(int64) {
	if l == nil {
		return nil
	}
	via := "queue_store"
	if r.Header.Get(sharedProxyHeader) != "" {
		via = "peer"
	}
	return func(ref FileRef, purpose string) func(int64) {
		start := l.now()
		return func(n int64) {
			rec := transferRecord{Kind: uploadKind(purpose), Via: via, Dir: "in", Digest: ref.SHA256, Bytes: n}
			if ref.SizeBytes >= largeStorageWrite {
				rec.Target = deliveryRootID(root)
				rec.Since = start.UnixNano()
			}
			l.record(rec)
		}
	}
}

func (w *Worker) startTransferLedger(dir string) func() {
	w.Client.transferLedger = newTransferLedger(filepath.Join(dir, "transfer-telemetry"), w.Clock.Now)
	return w.Client.transferLedger.close
}

func (l *transferLedger) classify(kind string, files FileManifest) {
	if l == nil {
		return
	}
	for _, ref := range files {
		if sha256Name.MatchString(ref.SHA256) {
			l.record(transferRecord{Kind: kind, Digest: ref.SHA256, Event: "class"})
		}
	}
}

func logUploadPath(path string) bool {
	switch path {
	case "/api/workers/log", "/api/workers/log-batch", "/api/workers/environment-log":
		return true
	}
	return false
}

func (l *transferLedger) workerLog(req *http.Request) func() {
	if l == nil || !logUploadPath(req.URL.Path) || req.Body == nil {
		return func() {}
	}
	measured := &transferReader{Reader: req.Body}
	req.Body = transferBody{measured, req.Body}
	return func() {
		if n := measured.n.Load(); n > 0 {
			l.record(transferRecord{Kind: "log", Via: "queue_store", Dir: "out", Event: "worker_http", Bytes: n})
		}
	}
}
