package files

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type advancingCopyClock struct{ *contract.FakeClock }

func (c advancingCopyClock) After(delay time.Duration) <-chan time.Time {
	c.Advance(delay)
	return c.FakeClock.After(0)
}

func TestNASCopyBudgetSharesRateWithoutAccumulatingCredit(t *testing.T) {
	clock := advancingCopyClock{contract.NewFakeClock(time.Unix(0, 0))}
	budget := NewNASCopyBudget(1000, clock)
	a := budget.reader(t.Context(), strings.NewReader(strings.Repeat("a", 100)))
	b := budget.reader(t.Context(), strings.NewReader(strings.Repeat("b", 100)))
	buf := make([]byte, 128)
	checkRead := func(r io.Reader, wantByte byte, wantAt time.Time) {
		t.Helper()
		n, err := r.Read(buf)
		if err != nil || n != 10 || buf[0] != wantByte || !clock.Now().Equal(wantAt) {
			t.Fatalf("read %d bytes starting with %q at %v, err %v; want 10 bytes of %q at %v",
				n, buf[0], clock.Now(), err, wantByte, wantAt)
		}
	}
	start := clock.Now()
	checkRead(a, 'a', start)
	checkRead(b, 'b', start.Add(10*time.Millisecond))
	clock.Advance(time.Minute)
	resume := clock.Now()
	checkRead(a, 'a', resume)
	checkRead(b, 'b', resume.Add(10*time.Millisecond))
}

type copyWaitClock struct {
	*contract.FakeClock
	waiting chan struct{}
}

func (c copyWaitClock) After(d time.Duration) <-chan time.Time {
	ch := c.FakeClock.After(d)
	c.waiting <- struct{}{}
	return ch
}

func TestNASCopyBudgetCancellationDoesNotSpendARead(t *testing.T) {
	clock := copyWaitClock{contract.NewFakeClock(time.Unix(0, 0)), make(chan struct{}, 1)}
	budget := NewNASCopyBudget(1000, clock)
	buf := make([]byte, 10)
	if _, err := budget.reader(t.Context(), strings.NewReader("0123456789")).Read(buf); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	src := strings.NewReader("untouched")
	result := make(chan error, 1)
	go func() {
		_, err := budget.reader(ctx, src).Read(buf)
		result <- err
	}()
	select {
	case <-clock.waiting:
	case <-time.After(3 * time.Second):
		t.Fatal("second stream did not wait for the shared budget")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || src.Len() != len("untouched") {
			t.Fatalf("paced read = %v, %d bytes left", err, src.Len())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("paced read did not wake on cancellation")
	}
}

func TestBlobDownloadsShareSendRate(t *testing.T) {
	clock := advancingCopyClock{contract.NewFakeClock(time.Unix(0, 0))}
	store, err := OpenStore(t.TempDir(), 1, WithBlobSendRate(1000, clock))
	if err != nil {
		t.Fatal(err)
	}
	data := strings.Repeat("a", 200)
	ref := refOf([]byte(data))
	if err := store.Put(t.Context(), strings.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	h := store.Handler()
	request := func(method, span, encoding string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), method, blobsPath+ref.SHA256, nil)
		r.Header.Set("Range", span)
		r.Header.Set(acceptHeader, encoding)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for _, span := range []string{"bytes=0-99", "bytes=100-199"} {
		w := request(http.MethodGet, span, "")
		if w.Code != http.StatusPartialContent || w.Body.String() != data[:100] {
			t.Fatalf("range response = %d, %q", w.Code, w.Body.String())
		}
	}
	if got := clock.Now(); got != time.Unix(0, int64(190*time.Millisecond)) {
		t.Fatalf("shared send budget ended at %v, want 190ms", got)
	}
	start := clock.Now()
	w := request(http.MethodHead, "", "")
	if w.Code != http.StatusOK || w.Header().Get("Content-Length") != "200" || w.Body.Len() != 0 || clock.Now() != start {
		t.Fatalf("HEAD spent send budget: %d, %v, %d bytes", w.Code, w.Header(), w.Body.Len())
	}
	w = request(http.MethodGet, "", encodingZstd)
	encodedBytes := w.Body.Len()
	r, close, err := original(w.Body, w.Header())
	if err != nil {
		t.Fatal(err)
	}
	defer close()
	got, err := io.ReadAll(r)
	if err != nil || string(got) != data || w.Header().Get(encodingHeader) != encodingZstd {
		t.Fatalf("encoded response = %d, %q, %v", w.Code, got, err)
	}
	if elapsed := clock.Now().Sub(start); elapsed < time.Duration(encodedBytes)*time.Millisecond || elapsed >= 200*time.Millisecond {
		t.Fatalf("sent %d encoded bytes in %v, want a wait based on encoded bytes", encodedBytes, elapsed)
	}
}

func TestColdTierPauseStopsPreparingCopy(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	c.budget = NewNASCopyBudget(1000, advancingCopyClock{clock})
	ref := putHot(t, s, index, strings.Repeat("contents", 12))
	forceCold(s)
	start := clock.Now()
	n, _, err := c.demote(t.Context(), func() bool { return clock.Now().After(start) }, time.Time{})
	if n != 0 || err != nil || !clock.Now().Equal(start.Add(10*time.Millisecond)) {
		t.Fatalf("paused demotion = %d, %v at %v", n, err, clock.Now())
	}
	assertHot(t, s, ref, true)
	if left, err := filepath.Glob(filepath.Join(filepath.Dir(blobPath(c.path, ref.SHA256)), "*")); err != nil || len(left) > 0 {
		t.Fatalf("paused copy left %s: %v", left, err)
	}
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	runCold(t, c, 1)
	assertHot(t, s, ref, false)
}
