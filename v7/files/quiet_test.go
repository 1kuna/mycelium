package files

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/localfs"
)

func quietHome(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("USERPROFILE", os.Getenv("HOME"))
	forget := func() {
		quietNow.Lock()
		quietNow.checked, quietNow.said = time.Time{}, Quiet{}
		quietNow.Unlock()
	}
	forget()
	t.Cleanup(forget)
}

// Submissions share one rate, the person waiting is told once, and a running
// one speeds up when it ends. A worker's results and saves are never slowed.
func TestQuietSharesOneRateUntilItEnds(t *testing.T) {
	quietHome(t)
	store, err := OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	store.disk = roomy
	handler := store.Handler()
	hc := &http.Client{Transport: rivalTransport(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPatch {
			httptrace.ContextClientTrace(req.Context()).Got1xxResponse(http.StatusContinue, nil)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Result(), nil
	})}
	const base = "http://queue.test"

	synctest.Test(t, func(t *testing.T) {
		send := func(seed byte, size int, say func(string)) {
			f, err := os.CreateTemp(t.TempDir(), "")
			if err != nil {
				t.Error(err)
				return
			}
			defer f.Close()
			data := pattern(size)
			data[0] ^= seed
			if _, err := f.Write(data); err != nil {
				t.Error(err)
				return
			}
			if _, err := Upload(t.Context(), base, "secret-token", hc, f, nil, say); err != nil {
				t.Error(err)
			}
		}
		if err := SetQuiet(Quiet{Until: time.Now().Add(time.Minute).Unix(), BytesPerSecond: 1e6}); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		var all sync.WaitGroup
		all.Go(func() { send(1, 600_000, nil) })
		all.Go(func() { send(2, 600_000, nil) })
		path := filepath.Join(t.TempDir(), "worker-result")
		writeFile(t, path, pattern(8_000_000))
		workerStarted := time.Now()
		if _, err := putPath(t.Context(), NewTransfer(base, "secret-token", hc), path); err != nil || time.Since(workerStarted) != 0 {
			t.Errorf("a worker's 8 MB took %v: %v", time.Since(workerStarted), err)
		}
		all.Wait()
		if took := time.Since(started); took < 1100*time.Millisecond {
			t.Errorf("1.2 MB took %v at 1 MB/s", took)
		}

		// The notice counts waiting in one upload body. The two short
		// uploads can share the rate without either waiting a full second.
		var said []string
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			send(3, 30_000_000, func(s string) { said = append(said, s) })
		}()
		time.Sleep(quietNotice + 500*time.Millisecond)
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("the upload finished while the quiet request was active")
		default:
		}
		if len(said) != 1 || !strings.Contains(said[0], "share 1 MB/s") {
			t.Errorf("said %q, want one line with the rate", said)
		}
		if err := SetQuiet(Quiet{}); err != nil {
			t.Fatal(err)
		}
		ended := time.Now()
		<-finished
		if took := time.Since(ended); took > quietRecheck+10*time.Millisecond {
			t.Errorf("the upload took %v after the quiet request ended", took)
		}
	})
}

// Anyone else who has a file serves it before a quiet computer does, which
// sends at full speed what only it has.
func TestQuietPeerServesLast(t *testing.T) {
	quietHome(t)
	if err := SetQuiet(Quiet{Until: time.Now().Add(time.Minute).Unix(), BytesPerSecond: 1e5}); err != nil {
		t.Fatal(err)
	}
	for _, stored := range []bool{true, false} {
		q := newQueueSide(t)
		data := pattern(2 << 20)
		if stored {
			q.storeBytes(t, data)
		}
		peerHolding(t, q, "holder", data)
		started := time.Now()
		if err := q.t.Get(t.Context(), refOf(data), filepath.Join(t.TempDir(), "got")); err != nil {
			t.Fatal(err)
		}
		if peer := q.t.(*transfer).moved.peer.Load(); (peer == 0) != stored || time.Since(started) > 10*time.Second {
			t.Errorf("stored by the queue %v: the quiet computer sent %d bytes in %v", stored, peer, time.Since(started))
		}
	}
}

func TestQuietNeverOutlivesItsTimeOrBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quietHome(t)
		for name, until := range map[string]time.Duration{"expired": -time.Second, "another clock": MaxQuiet + time.Minute} {
			if err := SetQuiet(Quiet{Until: time.Now().Add(until).Unix(), BytesPerSecond: 1}); err != nil {
				t.Fatal(err)
			}
			if q := ReadQuiet(); q != (Quiet{}) {
				t.Errorf("%s: still on: %+v", name, q)
			}
		}
		path, _ := quietPath("quiet.next")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		f.WriteString("9999999999999999999") // booked by a clock far ahead
		if wait := takeTurn(time.Millisecond); wait != 0 {
			t.Errorf("waits %v for a booking from another clock", wait)
		}
		held := &localfs.HeldLock{File: f}
		defer held.Close()
		if err := localfs.TryLock(f); err != nil {
			t.Fatal(err)
		}
		if err := SetQuiet(Quiet{Until: time.Now().Add(time.Minute).Unix(), BytesPerSecond: 1e6}); err != nil {
			t.Fatal(err)
		}
		quietNow.checked = time.Time{}
		started := time.Now()
		r := &quietReader{ctx: t.Context(), r: bytes.NewReader(make([]byte, 100))}
		if _, err := io.ReadFull(r, make([]byte, 100)); err != nil || time.Since(started) > recoveryPeriod {
			t.Errorf("a process frozen with the lock held a read for %v: %v", time.Since(started), err)
		}
	})
}
