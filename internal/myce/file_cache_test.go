package myce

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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFileCacheLargeInputUsesProgressBudget(t *testing.T) {
	ref := sharedFixtureFile(t, t.TempDir(), "input", "slow healthy input")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		w.Header().Set("ETag", fmt.Sprintf("%q", ref.SHA256))
		w.Header().Set("Content-Length", fmt.Sprint(ref.SizeBytes))
		if r.Method != "HEAD" {
			_, _ = w.Write([]byte("slow healthy input"))
		}
	}))
	defer server.Close()
	cache := FileCache{Root: t.TempDir(), Limit: 1 << 20, Clock: RealClock{}, Client: Client{URL: server.URL, HTTP: &http.Client{Timeout: time.Millisecond}}}
	if err := cache.copyTo(context.Background(), ref, filepath.Join(t.TempDir(), "attempt")); err != nil {
		t.Fatal(err)
	}
}

// #720: an unrelated victim must never require queue availability. Its accepted
// retention may have ended, or its HEAD may fail while the new blob is healthy.
func TestFileCacheEvictionIndependentOfVictimStorage(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1024, true); err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer api.Close()
	client := Client{URL: api.URL, Token: "test"}
	root := t.TempDir()
	cache := FileCache{Root: root, Limit: 8, Clock: clock, Client: client}
	src := filepath.Join(t.TempDir(), "src")
	var old FileRef
	for i, data := range []string{"old-data", "new-data"} {
		if err := os.WriteFile(src, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		ref, err := IdentifyFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.UploadFile(context.Background(), src, ref); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			old = ref
		} else {
			cache.Client.HTTP = &http.Client{Transport: fetchTransport(func(r *http.Request) (*http.Response, error) {
				if strings.Contains(r.URL.Path, old.SHA256) {
					t.Errorf("eviction contacted victim storage")
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
				}
				return http.DefaultTransport.RoundTrip(r)
			})}
		}
		clock.Advance(time.Second)
		if err := cache.copyTo(context.Background(), ref, filepath.Join(t.TempDir(), "private")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, old.SHA256)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("victim not evicted", err)
	}
}

func TestFileCacheConcurrentCustodianStaging(t *testing.T) {
	for _, tc := range []struct {
		name     string
		limit    int64
		wantFits bool
	}{
		{"unrelated entry progresses", 8, true},
		{"in-flight entry reserves capacity", 6, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slowData, fastData := "slow", "fast"
			slow := FileRef{SHA256: digestBytes([]byte(slowData)), SizeBytes: int64(len(slowData))}
			fast := FileRef{SHA256: digestBytes([]byte(fastData)), SizeBytes: int64(len(fastData))}
			started, unblock := make(chan struct{}), make(chan struct{})
			var slowGets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ref, data := fast, fastData
				if strings.HasSuffix(r.URL.Path, slow.SHA256) {
					ref, data = slow, slowData
				}
				w.Header().Set("ETag", fmt.Sprintf("%q", ref.SHA256))
				w.Header().Set("Content-Length", fmt.Sprint(ref.SizeBytes))
				if r.Method == http.MethodHead {
					return
				}
				if ref == slow && slowGets.Add(1) == 1 {
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					close(started)
					<-unblock
				}
				_, _ = io.WriteString(w, data)
			}))
			defer server.Close()
			var finishSlow sync.Once
			release := func() { finishSlow.Do(func() { close(unblock) }) }
			defer release()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			dir := t.TempDir()
			root := filepath.Join(dir, "cache")
			newCache := func() *FileCache {
				return &FileCache{Root: root, Limit: tc.limit, Clock: RealClock{}, Client: Client{URL: server.URL}}
			}
			firstDest, sameDest := filepath.Join(dir, "first"), filepath.Join(dir, "same")
			firstDone, sameDone := make(chan error, 1), make(chan error, 1)
			go func() { firstDone <- newCache().copyTo(ctx, slow, firstDest) }()
			select {
			case <-started:
			case err := <-firstDone:
				t.Fatalf("slow staging ended before reading the body: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			go func() { sameDone <- newCache().copyTo(ctx, slow, sameDest) }()
			fastDest := filepath.Join(dir, "different")
			err := newCache().copyTo(ctx, fast, fastDest)
			if tc.wantFits {
				if err != nil {
					t.Fatal("unrelated input waited for the slow transfer", err)
				}
				if data, err := os.ReadFile(fastDest); err != nil || string(data) != fastData {
					t.Fatalf("unrelated materialization: %q, %v", data, err)
				}
			} else {
				var capacity *stagingCapacityError
				if !errors.As(err, &capacity) || capacity.available != 2 {
					t.Fatal("unreceived bytes did not count toward the cache limit", err)
				}
			}
			release()
			for _, result := range []struct {
				done chan error
				path string
			}{{firstDone, firstDest}, {sameDone, sameDest}} {
				if err := <-result.done; err != nil {
					t.Fatal(err)
				}
				if data, err := os.ReadFile(result.path); err != nil || string(data) != slowData {
					t.Fatalf("shared input materialization: %q, %v", data, err)
				}
			}
			if slowGets.Load() != 1 {
				t.Fatal("same entry was downloaded more than once")
			}
		})
	}
}
