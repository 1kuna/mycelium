package myce

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Real client/dispatcher, fake tus/link/store. synctest advances transport timers
// only while all goroutines are blocked: there are no wall-clock sleeps. Body
// transmission is serialized at linkBytesPerSecond; independent request latency
// overlaps. Count every request, including retry/reconciliation and preflight.
type outputTestTransport struct {
	mu                 sync.Mutex
	latency            time.Duration
	linkBytesPerSecond int64
	linkFree           time.Time
	blobs              map[string]FileRef
	uploads            map[string]FileRef
	offsets            map[string]int64
	requests           map[string]int
	preflights         []FileManifest
	newFiles, refuseAt int
	active, peak       int
	lostReply          bool
	legacy             bool
	newFileRequests    int
	cancelAt           int
	cancel             context.CancelFunc
}

func newOutputTestTransport() *outputTestTransport {
	return &outputTestTransport{latency: 50 * time.Millisecond, linkBytesPerSecond: 10_000_000, blobs: map[string]FileRef{}, uploads: map[string]FileRef{}, offsets: map[string]int64{}, requests: map[string]int{}}
}

func outputResponse(r *http.Request, status int, headers http.Header, body string) *http.Response {
	if headers == nil {
		headers = http.Header{}
	}
	return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(strings.NewReader(body)), Request: r, ContentLength: int64(len(body))}
}

func (s *outputTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	var bodySize int64
	var bodyHash string
	if r.Body != nil {
		var err error
		switch {
		case r.URL.Path == "/api/files/preflight":
			body, err = io.ReadAll(r.Body)
			bodySize = int64(len(body))
		case r.Method == "POST" && r.Header.Get("Content-Type") == "application/offset+octet-stream":
			sum := sha256.New()
			bodySize, err = io.Copy(sum, r.Body)
			bodyHash = hex.EncodeToString(sum.Sum(nil))
		default:
			bodySize, err = io.Copy(io.Discard, r.Body)
		}
		r.Body.Close()
		if err != nil {
			return nil, err
		}
	}
	hash := filepath.Base(r.URL.Path)
	if r.Method == "POST" && r.URL.Path == "/api/files/uploads/" {
		raw, _ := base64.StdEncoding.DecodeString(strings.TrimPrefix(r.Header.Get("Upload-Metadata"), "sha256 "))
		hash = string(raw)
	}
	s.mu.Lock()
	s.requests[r.Method+" "+r.URL.Path]++
	if r.Method == "POST" && r.URL.Path == "/api/files/uploads/" && s.cancelAt > 0 && s.requests[r.Method+" "+r.URL.Path] == s.cancelAt {
		s.cancel()
		s.cancelAt = 0
	}
	s.active++
	s.peak = max(s.peak, s.active)
	end := maxTime(time.Now(), s.linkFree).Add(time.Duration(bodySize * int64(time.Second) / s.linkBytesPerSecond))
	s.linkFree = end
	end = end.Add(s.latency)
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.active--; s.mu.Unlock() }()
	// This timer is virtual inside synctest, never a real sleep.
	timer := time.NewTimer(time.Until(end))
	defer timer.Stop()
	select {
	case <-r.Context().Done():
		return nil, r.Context().Err()
	case <-timer.C:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.URL.Path == "/api/files/preflight" {
		var files FileManifest
		if err := json.Unmarshal(body, &files); err != nil {
			return nil, err
		}
		s.preflights = append(s.preflights, files)
		return outputResponse(r, 200, nil, `{"ok":true}`), nil
	}
	if strings.HasPrefix(r.URL.Path, "/api/files/blobs/") {
		if ref, ok := s.blobs[hash]; ok {
			res := outputResponse(r, 200, http.Header{"Etag": {`"` + hash + `"`}}, "")
			res.ContentLength = ref.SizeBytes
			return res, nil
		}
		return outputResponse(r, 404, nil, ""), nil
	}
	if r.Method == "POST" {
		s.newFileRequests++
		size, _ := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
		ref := FileRef{SHA256: hash, SizeBytes: size}
		if _, exists := s.blobs[hash]; exists {
			return outputResponse(r, 201, nil, ""), nil // Previous queue's dedup response.
		}
		if _, exists := s.uploads[hash]; exists {
			return outputResponse(r, 201, nil, ""), nil // Previous queue's resume response.
		}
		s.newFiles++
		if s.refuseAt > 0 && s.newFiles == s.refuseAt {
			return outputResponse(r, 507, nil, `{"error":"file_store_full","message":"fixture capacity refusal"}`), nil
		}
		s.uploads[hash] = ref
		if r.Header.Get("Content-Type") != "application/offset+octet-stream" || s.legacy {
			return outputResponse(r, 201, nil, ""), nil
		}
		if bodySize != size || bodyHash != hash {
			return outputResponse(r, 400, nil, "invalid content"), nil
		}
		s.blobs[hash], s.offsets[hash] = ref, size
		if s.lostReply {
			s.lostReply = false
			return nil, io.ErrUnexpectedEOF
		}
		return outputResponse(r, 201, http.Header{"Upload-Offset": {strconv.FormatInt(size, 10)}}, ""), nil
	}
	ref := s.uploads[hash]
	if r.Method == "HEAD" {
		return outputResponse(r, 200, http.Header{"Upload-Offset": {strconv.FormatInt(s.offsets[hash], 10)}, "Upload-Length": {strconv.FormatInt(ref.SizeBytes, 10)}}, ""), nil
	}
	if r.Method == "PATCH" {
		offset, _ := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
		if offset != s.offsets[hash] {
			return outputResponse(r, 409, nil, "offset conflict"), nil
		}
		s.offsets[hash] += bodySize
		if s.offsets[hash] == ref.SizeBytes {
			s.blobs[hash] = ref
		}
		return outputResponse(r, 204, http.Header{"Upload-Offset": {strconv.FormatInt(s.offsets[hash], 10)}}, ""), nil
	}
	return nil, fmt.Errorf("unexpected fixture request: %s %s", r.Method, r.URL.Path)
}

func outputFixture(t *testing.T, count int, bytes int64) (Job, FileManifest) {
	t.Helper()
	j := Job{ID: ID(), Attempt: 2, Machine: "fixture", Session: "session", Spec: Spec{Run: RunSpec{Workdir: t.TempDir()}, Outputs: map[string]string{"out/": "results"}}}
	if err := os.Mkdir(filepath.Join(j.Spec.Run.Workdir, "out"), 0700); err != nil {
		t.Fatal(err)
	}
	files := FileManifest{}
	payload := make([]byte, (bytes+int64(count)-1)/int64(count))
	for i := range count {
		size := bytes / int64(count)
		if int64(i) < bytes%int64(count) {
			size++
		}
		data := payload[:size]
		copy(data, fmt.Sprintf("unique-output-%08d", i))
		name := fmt.Sprintf("out/%04d.bin", i)
		path := filepath.Join(j.Spec.Run.Workdir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(data)
		files[name] = FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: size}
	}
	return j, files
}

func outputWorker(s *outputTestTransport) Worker {
	return Worker{Client: Client{URL: "https://queue.invalid", Clock: RealClock{}, HTTP: &http.Client{Transport: s}, singleAttempt: true, publication: &publicationProgress{}}}
}

func requestTotal(s *outputTestTransport) int {
	n := 0
	for _, count := range s.requests {
		n += count
	}
	return n
}

func TestSmallOutputPublicationChangedSourceAndFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		j, _ := outputFixture(t, 2, 8192)
		s := newOutputTestTransport()
		w := outputWorker(s)
		parent := t.TempDir()
		step, name := "", ""
		if _, _, err := w.publishOutputFiles(context.Background(), j, parent, &step, &name); err != nil {
			t.Fatal(err)
		}
		requests := requestTotal(s)
		changed := j
		changed.Session = "replacement"
		if _, _, err := w.publishOutputFiles(context.Background(), changed, parent, &step, &name); err == nil {
			t.Fatal("reused another session's progress")
		}
		path := filepath.Join(j.Spec.Run.Workdir, "out/0000.bin")
		st, _ := os.Stat(path)
		if err := os.WriteFile(path, make([]byte, 4096), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, st.ModTime(), st.ModTime()); err != nil {
			t.Fatal(err)
		}
		if _, terminal, err := w.publishOutputFiles(context.Background(), j, parent, &step, &name); err == nil || !terminal {
			t.Fatal("changed source reused confirmed digest", terminal, err)
		}
		if requestTotal(s) != requests {
			t.Fatal("invalid snapshot made remote requests")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := w.Client.uploadOutputFile(ctx, path, jobfiles.Ref(filestore.RefOf([]byte("different")))); !errors.Is(err, context.Canceled) {
			t.Fatal("cancellation ignored", err)
		}
	})
}
