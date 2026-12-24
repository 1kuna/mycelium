package files

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// peerHolding is a worker cache holding data, served to peers and reported
// to the queue once.
func peerHolding(t *testing.T, q *queueSide, machine string, data []byte) *Peers {
	t.Helper()
	cache := t.TempDir()
	ref := refOf(data)
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), data)
	p, err := ServePeers(cache, &meter{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	r := reporter{base: q.srv.URL, token: "secret-token", hc: q.srv.Client(), dir: filepath.Join(cache, "files"), moved: &meter{},
		report: contract.Holdings{Machine: machine, Session: "s-" + machine, Peer: p.Endpoint()}}
	if _, err := r.once(context.Background()); err != nil {
		t.Fatal(err)
	}
	return p
}

// A second machine fetching what a peer holds reads it from the peer: the
// queue's store serves no bytes for it, though it holds them too.
func TestGetReadsFromAPeerNotTheQueue(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(3 << 20)
	ref := refOf(data)
	if _, err := putBytes(t, q, data); err != nil {
		t.Fatal(err)
	}
	peerHolding(t, q, "holder", data)
	before := q.store.index.served.Load()

	dest := filepath.Join(t.TempDir(), "got")
	if err := q.t.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("wrong bytes")
	}
	if served := q.store.index.served.Load() - before; served != 0 {
		t.Fatalf("queue served %d bytes, want 0", served)
	}
	if n := q.t.(*transfer).moved.peer.Load(); !carried(n, ref.SizeBytes) {
		t.Fatalf("peer bytes %d, want %d", n, ref.SizeBytes)
	}
}

func TestVerifyCheckpointRepairsCorruptQueueCopyFromPeer(t *testing.T) {
	q := newQueueSide(t)
	data := []byte("saved state")
	ref, err := putBytes(t, q, data)
	if err != nil {
		t.Fatal(err)
	}
	peerHolding(t, q, "holder", data)
	path := q.store.blobPath(ref.SHA256)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if ok, err := q.store.VerifyCheckpoint(t.Context(), ref); !ok || err != nil {
		t.Fatalf("peer-only checkpoint = %t, %v", ok, err)
	}
	bad := bytes.Clone(data)
	bad[0] ^= 1
	writeFile(t, path, bad)
	if ok, err := q.store.VerifyCheckpoint(t.Context(), ref); !ok || err != nil {
		t.Fatalf("checkpoint with corrupt local shadow = %t, %v", ok, err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("queue copy was not repaired: %q, %v", got, err)
	}
}

// A peer that goes away mid-transfer: the download resumes from the queue
// at the offset it reached and verifies the whole file.
func TestGetResumesFromTheQueueWhenAPeerGoesAway(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(4 << 20)
	ref := refOf(data)
	if _, err := putBytes(t, q, data); err != nil {
		t.Fatal(err)
	}
	// A holder that sends the first half and then drops the connection.
	half := len(data) / 2
	var corrupt atomic.Bool
	cert, pin, err := sessionCertificate()
	if err != nil {
		t.Fatal(err)
	}
	cut := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"`+ref.SHA256+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodHead {
			return
		}
		prefix := data[:half]
		if corrupt.Load() {
			prefix = bytes.Clone(prefix)
			prefix[0] ^= 1
		}
		w.Write(prefix)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	cut.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	cut.StartTLS()
	t.Cleanup(cut.Close)
	q.store.index.report(contract.Holdings{Machine: "flaky", Session: "s", Version: contract.HoldingsVersion([]contract.FileRef{ref}, nil),
		Files: []contract.FileRef{ref}, Peer: &contract.PeerEndpoint{Port: portOf(t, cut.URL), Pin: pin}}, "127.0.0.1")
	before := q.store.index.served.Load()

	dest := filepath.Join(t.TempDir(), "got")
	if err := q.t.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("wrong bytes")
	}
	if served := q.store.index.served.Load() - before; !carried(served, int64(len(data)-half)) {
		t.Fatalf("queue served %d bytes, want the remaining %d", served, len(data)-half)
	}
	if len(q.store.Holders(ref.SHA256)) != 1 {
		t.Fatal("a disconnect alone must not quarantine a verified prefix")
	}

	// The queue can supply a correct suffix to a bad prefix. Remember
	// which peer supplied those bytes even after its socket is gone.
	corrupt.Store(true)
	dest = filepath.Join(t.TempDir(), "repaired")
	if err := q.t.Get(t.Context(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, err := hashFile(dest); err != nil || got != ref {
		t.Fatalf("bad repair: %v, %v", got, err)
	}
	if holders := q.store.Holders(ref.SHA256); len(holders) != 0 {
		t.Fatalf("still offering the peer that sent the bad prefix: %v", holders)
	}
}

// Peers answer only to the key the queue hands out, not the fleet token, and a fetcher trusts only
// the pin the queue handed it.
func TestPeersAuthenticate(t *testing.T) {
	q := newQueueSide(t)
	data := []byte("private bytes")
	ref := refOf(data)
	p := peerHolding(t, q, "holder", data)
	url := "https://127.0.0.1:" + strconv.Itoa(p.Endpoint().Port) + blobsPath + ref.SHA256
	hc := &http.Client{Transport: contract.PinnedTransport(p.Endpoint().Pin)}
	for token, want := range map[string]int{"": 401, "secret-token": 401, p.key: 200} {
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := hc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("token %q: status %d, want %d", token, res.StatusCode, want)
		}
	}
	wrong := &http.Client{Transport: contract.PinnedTransport(ref.SHA256)}
	if _, err := wrong.Get(url); err == nil {
		t.Fatal("a fetcher trusted a certificate other than the pinned one")
	}
}

// The index learns a machine's files once and then only its version; it
// asks again after a change, a new session or a queue restart, and stops
// offering a machine that stopped reporting.
func TestHoldingsIndex(t *testing.T) {
	x := newIndex()
	now := time.Unix(1000, 0)
	x.now = func() time.Time { return now }
	a, b := refOf([]byte("a")), refOf([]byte("b"))
	report := func(session string, files ...contract.FileRef) contract.Holdings {
		return contract.Holdings{Machine: "m", Session: session, Version: contract.HoldingsVersion(files, nil),
			Peer: &contract.PeerEndpoint{Port: 9, Pin: a.SHA256}}
	}
	r := report("s1", a, b)
	if x.report(r, "10.0.0.1").Known {
		t.Fatal("an unknown version was known")
	}
	r.Files = []contract.FileRef{a, b}
	if !x.report(r, "10.0.0.1").Known {
		t.Fatal("a full report was not taken")
	}
	r.Files = nil
	if !x.report(r, "10.0.0.1").Known {
		t.Fatal("the same version was not known")
	}
	if h := x.Holders(a.SHA256, ""); len(h) != 1 || h[0].URL != "https://10.0.0.1:9" {
		t.Fatalf("holders %+v", h)
	}
	r2 := report("s1", a)
	r2.Files = []contract.FileRef{a}
	x.report(r2, "10.0.0.1")
	if len(x.Holders(b.SHA256, "")) != 0 || len(x.Holders(a.SHA256, "")) != 1 {
		t.Fatal("a removed file is still offered")
	}
	if x.report(report("s2", a), "10.0.0.1").Known {
		t.Fatal("a new session was known without its files")
	}
	now = now.Add(3 * contract.IdlePeriod)
	if len(x.Holders(a.SHA256, "")) != 0 {
		t.Fatal("a machine that stopped reporting is still offered")
	}
	if s := x.Summary(); len(s.Machines) != 1 || s.Machines[0].Current {
		t.Fatalf("summary %+v", s)
	}
}

// The reporter's two-step exchange over HTTP, with byte counts.
func TestReportHoldingsOverHTTP(t *testing.T) {
	q := newQueueSide(t)
	peerHolding(t, q, "holder", []byte("held"))
	res := rawRequest(t, q, http.MethodGet, holdingsPath, nil, nil)
	defer res.Body.Close()
	var s contract.HoldingsSummary
	if err := json.NewDecoder(res.Body).Decode(&s); err != nil {
		t.Fatal(err)
	}
	if len(s.Machines) != 1 || s.Machines[0].Files != 1 || !s.Machines[0].Serving || s.DistinctFiles != 1 {
		t.Fatalf("summary %+v", s)
	}
}

func putBytes(t *testing.T, q *queueSide, data []byte) (contract.FileRef, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "up")
	writeFile(t, path, data)
	return putPath(context.Background(), q.t, path)
}

func portOf(t *testing.T, raw string) int {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// A holder whose bytes fail the digest is never used again for the file;
// the download restarts from the queue and verifies.
func TestGetDropsAPeerWithWrongBytes(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(1 << 20)
	ref := refOf(data)
	if _, err := putBytes(t, q, data); err != nil {
		t.Fatal(err)
	}
	cert, pin, err := sessionCertificate()
	if err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(data)
	bad[len(bad)/2] ^= 1
	liar := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"`+ref.SHA256+`"`)
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(bad))
	}))
	liar.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	liar.StartTLS()
	t.Cleanup(liar.Close)
	q.store.index.report(contract.Holdings{Machine: "liar", Session: "s", Version: contract.HoldingsVersion([]contract.FileRef{ref}, nil),
		Files: []contract.FileRef{ref}, Peer: &contract.PeerEndpoint{Port: portOf(t, liar.URL), Pin: pin}}, "127.0.0.1")
	dest := filepath.Join(t.TempDir(), "got")
	if err := q.t.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		t.Fatal("wrong bytes")
	}
	// The queue heard, and offers the liar to no one else.
	if holders := q.store.Holders(ref.SHA256); len(holders) != 0 {
		t.Fatalf("the queue still offers %v after its bytes failed the digest", holders)
	}
}

// The queue's own machine reports over loopback; each fetcher reaches it at
// the address that fetcher reached the queue by.
func TestQueueHostHolderIsReachedAtTheQueueAddress(t *testing.T) {
	x := newIndex()
	a := refOf([]byte("a"))
	r := contract.Holdings{Machine: "queue-host", Session: "s", Version: contract.HoldingsVersion([]contract.FileRef{a}, nil),
		Files: []contract.FileRef{a}, Peer: &contract.PeerEndpoint{Port: 9, Pin: a.SHA256}}
	x.report(r, "127.0.0.1")
	r.Machine = "other"
	x.report(r, "10.0.0.7")
	for queueHost, want := range map[string]string{"queue.example": "https://queue.example:9", "10.0.0.2": "https://10.0.0.2:9", "::1": "https://[::1]:9"} {
		got := x.Holders(a.SHA256, queueHost)
		if len(got) != 2 || got[1].URL != want || got[0].URL != "https://10.0.0.7:9" {
			t.Fatalf("fetcher at %s: %+v", queueHost, got)
		}
	}
	// The holder heard from last comes first: one that just vanished falls
	// behind those still there.
	r.Machine = "queue-host"
	x.report(r, "10.0.0.8")
	if got := x.Holders(a.SHA256, ""); got[0].Machine != "queue-host" {
		t.Fatalf("order %+v", got)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Host = "[fd00::5]:8443"
	if h := requestHost(req); h != "fd00::5" {
		t.Fatalf("requestHost %q", h)
	}
	req.Header.Set("X-Forwarded-Host", "queue.example:443")
	if h := requestHost(req); h != "queue.example" {
		t.Fatalf("forwarded requestHost %q", h)
	}
}

func TestQuarantinedFileCanBeRestored(t *testing.T) {
	for _, method := range []string{"upload", "peer"} {
		t.Run(method, func(t *testing.T) {
			data := []byte("surviving copy of quarantined bytes")
			ref := refOf(data)
			var pending atomic.Bool
			pending.Store(true)
			q := newQueueSide(t, OnStored(func(got contract.FileRef) error {
				if got == ref {
					pending.Store(false)
				}
				return nil
			}), OnExpired(func(_ context.Context, sha string) (bool, error) {
				if sha == ref.SHA256 && pending.Load() {
					return false, &contract.APIError{Status: 503, Code: contract.CodeFileReconciliationPending}
				}
				return false, nil
			}))
			if err := q.store.expireLocal(ref); err != nil {
				t.Fatal(err)
			}
			q.store.index.referenced([]contract.FileRef{ref})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if method == "upload" {
				path := filepath.Join(t.TempDir(), "upload")
				writeFile(t, path, data)
				if _, err := putPath(ctx, q.t, path); err != nil {
					t.Fatal(err)
				}
			} else {
				peerHolding(t, q, "surviving-peer", data)
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, q.srv.URL+blobsPath+ref.SHA256, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer secret-token")
				req.Header.Set("Range", "bytes=2-5")
				res, err := q.srv.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				received, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil || res.StatusCode != http.StatusPartialContent || !bytes.Equal(received, data[2:6]) {
					t.Fatalf("queue range read = %d %q, %v", res.StatusCode, received, err)
				}
			}
			if pending.Load() {
				t.Fatal("verified copy was not published")
			}
			readBlob(t, q.store, ref, string(data))
		})
	}
}
