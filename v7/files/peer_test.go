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
	// Keep source selection separate from the writeback waits exercised by
	// the drain tests. A slow disk can otherwise trigger a queue fallback.
	data := pattern(int(drainWindow / 4))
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

func TestRelayBlobReportsInterruptedChunkedResponse(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(32 << 10)
	prefix := data[:len(data)/2]
	ref := q.storeBytes(t, data)
	if err := os.Remove(q.store.blobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	cert, pin, err := sessionCertificate()
	if err != nil {
		t.Fatal(err)
	}
	holder := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(prefix)
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	holder.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	holder.StartTLS()
	t.Cleanup(holder.Close)
	q.store.index.report(contract.Holdings{Machine: "interrupted", Session: "session",
		Version: contract.HoldingsVersion([]contract.FileRef{ref}, []string{ref.SHA256}), Files: []contract.FileRef{ref},
		Kept: []string{ref.SHA256}, Peer: &contract.PeerEndpoint{Port: portOf(t, holder.URL), Pin: pin}}, "127.0.0.1")

	res := rawRequest(t, q, http.MethodGet, blobsPath+ref.SHA256, nil, nil)
	got, err := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK || len(got) == 0 || !bytes.HasPrefix(prefix, got) || err == nil {
		t.Fatalf("interrupted relay: status %d, body length %d, error %v", res.StatusCode, len(got), err)
	}
}
