package install

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type attachQueue struct {
	contract.Queue
	mu sync.Mutex
	kv map[string][]byte
}

func (q *attachQueue) Setting(_ context.Context, k string) ([]byte, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.kv[k], nil
}

func (q *attachQueue) SetSetting(_ context.Context, k string, v []byte) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.kv[k] = v
	return nil
}

func (q *attachQueue) stored() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.kv)
}

// screen is the new computer's display.
type screen struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *screen) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(b)
}

func (s *screen) code(t *testing.T) string {
	t.Helper()
	for range 300 {
		s.mu.Lock()
		text := s.buf.String()
		s.mu.Unlock()
		if _, after, ok := strings.Cut(text, "myce attach "); ok && len(after) >= 8 {
			return after[:8]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no code shown")
	return ""
}

func attachServer(t *testing.T) (*attachQueue, *httptest.Server, string) {
	q := &attachQueue{kv: map[string][]byte{}}
	srv := httptest.NewUnstartedServer(nil)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	pin := contract.Fingerprint(srv.Certificate().Raw)
	srv.Config.Handler = AttachHandler(q, pin)
	return q, srv, pin
}

func typeCode(t *testing.T, srv *httptest.Server, code string) (int, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"code": code})
	r, err := srv.Client().Post(srv.URL+routeAttachApprove, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

var testKnock = Knock{Credential: strings.Repeat("ab", 32), Machine: "m2-abc", Kind: "linux/arm64", CPUs: 4, MemoryGB: 8}

func TestAttachExchange(t *testing.T) {
	for _, c := range []struct {
		name  string
		typed func(string) string
		ok    bool
	}{
		{"the shown code attaches", func(s string) string { return s }, true},
		{"one wrong digit ends the code and stores nothing", func(s string) string { return s[:7] + string('0'+(s[7]-'0'+1)%10) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			q, srv, pin := attachServer(t)
			var shown screen
			got := make(chan error, 1)
			go func() { got <- pairAt(t.Context(), srv.URL, pin, testKnock, &shown) }()
			code := shown.code(t)
			status, body := typeCode(t, srv, c.typed(code))
			err := <-got
			if (status == 200) != c.ok || (err == nil) != c.ok || (q.stored() == 1) != c.ok {
				t.Fatalf("status %d %s, new computer: %v, stored %d", status, body, err, q.stored())
			}
			if status, _ := typeCode(t, srv, code); status != 404 {
				t.Fatalf("a finished code answered %d", status)
			}
		})
	}
}

// A relay forwards every byte between the two, under its own TLS identity.
func TestAttachRefusesRelay(t *testing.T) {
	q, srv, _ := attachServer(t)
	target, _ := url.Parse(srv.URL)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	relay := httptest.NewUnstartedServer(proxy)
	cert, _, err := TemporaryIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	relay.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	relay.StartTLS()
	defer relay.Close()
	var shown screen
	got := make(chan error, 1)
	pin := contract.Fingerprint(relay.TLS.Certificates[0].Certificate[0])
	go func() { got <- pairAt(t.Context(), relay.URL, pin, testKnock, &shown) }()
	status, _ := typeCode(t, srv, shown.code(t))
	if err := <-got; status == 200 || err == nil || q.stored() != 0 {
		t.Fatalf("relay joined: status %d, new computer %v, stored %d", status, err, q.stored())
	}
}

// Two computers that picked the same number: neither passkey is tried.
func TestAttachAmbiguousNumber(t *testing.T) {
	q, srv, _ := attachServer(t)
	k := testKnock
	k.Select = "42"
	body, _ := json.Marshal(k)
	for range 2 {
		r, err := srv.Client().Post(srv.URL+RouteAttachKnock, "application/json", bytes.NewReader(body))
		if err != nil || r.StatusCode != 200 {
			t.Fatal(r, err)
		}
		r.Body.Close()
	}
	if status, _ := typeCode(t, srv, "42123456"); status != 409 || q.stored() != 0 {
		t.Fatalf("status %d, stored %d", status, q.stored())
	}
}
