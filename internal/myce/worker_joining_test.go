package myce

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestJoiningWorkerRediscoversStoppedSharedMember(t *testing.T) {
	pg := startProofPostgres(t)
	authority := pg.authority(t)
	dir := t.TempDir()
	old := startProofMember(t, dir, "old", "127.0.0.1:0", pg.dsn)
	first := proofLeader(t, authority, old, 0)
	next := startProofMember(t, dir, "next", "127.0.0.1:0", pg.dsn)
	identity, err := LoadJoiningIdentity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cert, err := identity.TLS()
	if err != nil {
		t.Fatal(err)
	}
	oldTLS := sharedJoiningTestFront(t, old.client.URL, cert)
	nextTLS := sharedJoiningTestFront(t, next.client.URL, cert)
	var foreignRequests atomic.Int32
	foreign, _ := joiningTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		foreignRequests.Add(1)
	}))
	discovery := &fakeDiscovery{addresses: []string{foreign.URL, nextTLS.URL}}
	path := filepath.Join(dir, "worker-invitation.json")
	invitation := Invitation{Version: 1, Address: oldTLS.URL, Fingerprint: identity.Fingerprint(), Token: proofToken}
	if err := WriteInvitation(path, invitation); err != nil {
		t.Fatal(err)
	}
	saved, err := ReadInvitation(path)
	if err != nil {
		t.Fatal(err)
	}
	c, err := ResolveJoiningWorker(t.Context(), saved, path, "", discovery)
	if err != nil {
		t.Fatal(err)
	}
	defer c.HTTP.CloseIdleConnections()
	startProofWorker(t, c, dir)
	before, unblock, finished := proofBlockingJob(t, old.client, dir)
	if c.queueRequestClient().URL != oldTLS.URL {
		t.Fatal("worker did not start at the saved member")
	}

	old.stop(t, syscall.SIGKILL)
	oldTLS.CloseClientConnections()
	oldTLS.Close()
	proofLeader(t, authority, next, first.number)
	proofEventually(t, "worker selects the live TLS endpoint", func() bool {
		return c.queueRequestClient().URL == nextTLS.URL
	})
	custody := proofJobState(t, next.client, before.ID, func(j *Job) bool {
		return j.State == "running" && j.StartedAt != nil
	})
	assertProofAttempt(t, before, custody)
	unblock()
	finished()
	after := proofJobState(t, next.client, before.ID, proofSucceeded)
	assertProofAttempt(t, before, after)
	output, ok := after.OutputRefs["result.txt"]
	if !ok {
		t.Fatal("surviving member has no published result")
	}
	destination := filepath.Join(dir, "downloaded-result.txt")
	if err := next.client.DownloadFile(t.Context(), output, destination); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(destination); err != nil || string(data) != "proof" {
		t.Fatalf("result after failover = %q, %v", data, err)
	}
	if foreignRequests.Load() != 0 {
		t.Fatal("rediscovery sent an HTTP request to a different TLS identity")
	}
	if stillSaved, err := ReadInvitation(path); err != nil || stillSaved != saved {
		t.Fatalf("rediscovery changed the saved joining file: %v", err)
	}
	proofEventually(t, "worker saves the replacement endpoint after check-in", func() bool {
		return saved.SavedJoiningAddress(path) == nextTLS.URL
	})
	// The original custody address still opens the same spool on restart.
	reopened, err := ResolveJoiningWorker(t.Context(), saved, path, "", &fakeDiscovery{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.HTTP.CloseIdleConnections()
	if c.URL != oldTLS.URL || reopened.URL != c.URL || reopened.queueRequestClient().URL != nextTLS.URL {
		t.Fatal("re-resolving an invitation changed its durable custody address")
	}
}

func sharedJoiningTestFront(t *testing.T, backend string, cert tls.Certificate) *httptest.Server {
	t.Helper()
	origin, err := url.Parse(backend)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewUnstartedServer(httputil.NewSingleHostReverseProxy(origin))
	front.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	front.StartTLS()
	t.Cleanup(front.Close)
	return front
}

func TestJoiningWorkerKeepsEndpointOnCheckinRefusal(t *testing.T) {
	q, _ := fixture(t)
	var refused atomic.Int32
	var identityRefusal atomic.Bool
	api := API{Queue: q, Token: "throwaway-test-only"}.Handler()
	server, invitation := joiningTestServer(t, http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/workers/checkin" {
			refused.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			rw.WriteHeader(http.StatusForbidden)
			return
		}
		api.ServeHTTP(rw, r)
	}))
	var discoveryCalls atomic.Int32
	discovery := workerJoiningDiscoveryFunc(func(context.Context) ([]string, error) {
		discoveryCalls.Add(1)
		return nil, errors.New("discovery must not run")
	})
	c, err := ResolveJoiningWorker(t.Context(), invitation, "", "", discovery)
	if err != nil {
		t.Fatal(err)
	}
	base := c.HTTP.Transport
	var rejected atomic.Int32
	var firstLoss, secondLoss atomic.Bool
	c.HTTP.Transport = clientTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/workers/checkin" {
			if identityRefusal.Load() {
				if secondLoss.CompareAndSwap(false, true) {
					return nil, syscall.ECONNREFUSED
				}
				rejected.Add(1)
				return nil, errJoiningIdentity
			}
			if firstLoss.CompareAndSwap(false, true) {
				return nil, syscall.ECONNREFUSED
			}
		}
		return base.RoundTrip(r)
	})
	t.Cleanup(c.HTTP.CloseIdleConnections)
	w := Worker{EnvironmentLimit: 1 << 20, StateDir: t.TempDir(), Interval: 20 * time.Millisecond,
		Machine: machine("joining", "fake"), Client: c}
	startTestForegroundWorker(t, w)
	await(t, func() bool { return refused.Load() >= 3 })
	identityRefusal.Store(true)
	await(t, func() bool { return rejected.Load() >= 3 })
	if discoveryCalls.Load() != 0 || c.queueRequestClient().URL != server.URL {
		t.Fatal("worker rediscovered after an HTTP or TLS identity refusal")
	}
}

type workerJoiningDiscoveryFunc func(context.Context) ([]string, error)

func (f workerJoiningDiscoveryFunc) Browse(ctx context.Context) ([]string, error) { return f(ctx) }
