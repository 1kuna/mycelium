//go:build darwin || linux

package paged

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Include both HTTP transports and the consumer in the same process.
// Repeated text shares physical storage, but every byte travels through
// the page reader, escaping, forwarding, client decoder and hash check.
func TestPagedForwardLogs(t *testing.T) {
	leader := open(t, t.TempDir())
	forwarder := open(t, t.TempDir())
	const size = 1 << 20
	var sums [2][32]byte
	update(t, leader, func(b *Batch) error {
		for i := uint64(1); i <= 1000; i++ {
			key := Key{Space: Log, Owner: 9, Seq: i}
			attempt := int64(i%3 + 1)
			if i <= 2 {
				text := strings.Repeat(string(byte('a'+i)), size-5) + "\n<>&\""
				sums[i%2] = sha256.Sum256([]byte(text))
				if err := b.Put(key, attempt, size, strings.NewReader(text)); err != nil {
					return err
				}
			} else if err := b.Link(key, attempt, Key{Space: Log, Owner: 9, Seq: 2 - i%2}); err != nil {
				return err
			}
		}
		return nil
	})
	var barriers atomic.Int32
	handler := leader.Logs(func(ctx context.Context, id string) (uint64, uint64, error) {
		if id != "job" {
			return 0, 0, ErrMissing
		}
		barriers.Add(1)
		return 9, 1, nil
	})
	finished := make(chan struct{}, 4)
	notify := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() { finished <- struct{}{} }()
			next.ServeHTTP(w, r)
		})
	}
	upstream := httptest.NewServer(notify(handler))
	defer upstream.Close()
	downstream := httptest.NewServer(notify(forwarder.ForwardLogs(upstream.URL, upstream.Client())))
	defer downstream.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	baseline, peak := mem.HeapAlloc, mem.HeapAlloc
	var cursor, completed int64
	var delivered int64
	for _, interrupt := range []bool{true, false} {
		path := fmt.Sprintf("%s/api/jobs/job/logs?after=%d", downstream.URL, cursor)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := downstream.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			t.Fatalf("stream: %d", resp.StatusCode)
		}
		var body io.Reader = resp.Body
		if interrupt {
			body = io.LimitReader(body, 2*size+size/2)
		}
		h := sha256.New()
		length := 0
		cursor, err = ConsumeLogs(body, cursor, func(seq, attempt int64, text string, complete bool) error {
			if seq != completed+1 || attempt != seq%3+1 || len(text) > PageSize {
				return ErrCorrupt
			}
			length += len(text)
			io.WriteString(h, text)
			if complete {
				if length != size || [32]byte(h.Sum(nil)) != sums[seq%2] {
					return ErrCorrupt
				}
				delivered += int64(length)
				length = 0
				completed = seq
				h.Reset()
				if seq%10 == 0 {
					runtime.ReadMemStats(&mem)
					peak = max(peak, mem.HeapAlloc)
					// Apply backpressure after complete records. The
					// producer must retain only the root and page cursor.
					time.Sleep(2 * time.Millisecond)
				}
			}
			return nil
		})
		resp.Body.Close()
		if interrupt {
			if err == nil || cursor != 2 || length == 0 || length >= size {
				t.Fatalf("mid-string cursor=%d partial=%d error=%v", cursor, length, err)
			}
		} else if err != nil || cursor != 1000 || delivered != 1000*size {
			t.Fatalf("resumed cursor=%d bytes=%d error=%v", cursor, delivered, err)
		}
		for range 2 {
			select {
			case <-finished:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		checkReleased(t, leader)
		checkReleased(t, forwarder)
	}
	if barriers.Load() != 2 {
		t.Fatal("resume did not confirm a fresh barrier")
	}
	for _, s := range []*Store{leader, forwarder} {
		if stats := s.Stats(); stats.Peak[response] != streamBytes {
			t.Fatalf("stream reservation: %+v", stats)
		}
	}
	var usage unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	rss := int64(usage.Maxrss)
	if runtime.GOOS == "linux" {
		rss *= 1024
	}
	t.Logf("complete bytes=%d peak sampled heap=%d baseline=%d process peak RSS=%d", delivered, peak, baseline, rss)
	if peak-baseline > poolSize*2 {
		t.Fatalf("unbounded streaming heap: %d", peak-baseline)
	}
}
