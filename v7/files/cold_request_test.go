package files

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestColdRequestsStopStartingOpensDuringHang(t *testing.T) {
	s, cold, inventory, _ := coldFixture(t)
	const data = "verified bytes on the share"
	ref := refOf([]byte(data))
	if err := inventory.store(ref); err != nil {
		t.Fatal(err)
	}
	writeFile(t, blobPath(cold.path, ref.SHA256), []byte(data))
	cold.foreground.wait = 40 * time.Millisecond
	open := cold.open
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var started atomic.Int32
	cold.open = func() (*os.Root, error) {
		started.Add(1)
		<-release
		return open()
	}
	handler := s.Handler()
	path := blobsPath + ref.SHA256
	request := func() *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		handler.ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
		return r
	}
	for range 3 {
		r := request()
		if r.Code != http.StatusServiceUnavailable || !strings.Contains(r.Body.String(), contract.CodeFileStoreUnavailable) {
			t.Fatalf("hung share: %d %q", r.Code, r.Body)
		}
	}
	if got := started.Load(); got != 1 {
		t.Fatalf("hung share started %d opens, want 1", got)
	}
	unblock()
	eventuallyColdRequestsDrain(t, &cold.foreground)
	if r := request(); r.Code != http.StatusOK || r.Body.String() != data {
		t.Fatalf("recovered share: %d %q", r.Code, r.Body)
	}
}

type blockingReadAt func([]byte, int64) (int, error)

func (f blockingReadAt) ReadAt(p []byte, off int64) (int, error) { return f(p, off) }

func TestColdRequestsAbandonStuckReadsWithoutReusingBuffer(t *testing.T) {
	gate := coldRequests{wait: 40 * time.Millisecond}
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var started atomic.Int32
	blocking := blockingReadAt(func(p []byte, off int64) (int, error) {
		if off >= 3 {
			<-release
		}
		started.Add(1)
		return copy(p, "abcdef"[off:]), nil
	})
	r := coldReadAt{t.Context(), &gate, blocking}
	p := make([]byte, 3)
	if n, err := r.ReadAt(p, 0); err != nil || n != 3 || string(p) != "abc" {
		t.Fatalf("initial read = %d %q, %v", n, p, err)
	}
	for range 3 {
		_, err := r.ReadAt(p, 3)
		var api *contract.APIError
		if !errors.As(err, &api) || api.Code != contract.CodeFileStoreUnavailable {
			t.Fatalf("stuck read returned %v", err)
		}
	}
	copy(p, "new")
	unblock()
	eventuallyColdRequestsDrain(t, &gate)
	if got := started.Load(); got != 2 || string(p) != "new" {
		t.Fatalf("got %d calls and caller buffer %q after releasing the abandoned read", got, p)
	}
	if n, err := r.ReadAt(p, 3); err != nil || n != 3 || string(p) != "def" {
		t.Fatalf("recovered read = %d %q, %v", n, p, err)
	}
}

func eventuallyColdRequestsDrain(t *testing.T, gate *coldRequests) {
	t.Helper()
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		gate.mu.Lock()
		running := gate.running
		gate.mu.Unlock()
		if running == 0 {
			return
		}
	}
	t.Fatal("the recovered operation did not release its slot")
}
