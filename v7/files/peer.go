package files

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"log"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// meter counts one worker's payload bytes by path and its cache hits;
// every holdings report carries it. A transfer owns one; the stager and
// peer server over it count into the same one.
type meter struct {
	queue, peer, nas, hub, served, reused, saved, hits, misses atomic.Int64
}

func (m *meter) now() contract.Moved {
	return contract.Moved{Queue: m.queue.Load(), Peer: m.peer.Load(), NAS: m.nas.Load(), Hub: m.hub.Load(),
		Served: m.served.Load(), Reused: m.reused.Load(), Saved: m.saved.Load(), CacheHits: m.hits.Load(), CacheMisses: m.misses.Load()}
}

// meterOf is t's meter, or a fresh one for a transfer that keeps none.
func meterOf(t contract.Transfer) *meter {
	if t, ok := t.(*transfer); ok {
		return &t.moved
	}
	return &meter{}
}

// Peers serves this machine's verified cache files to other machines over
// TLS with a certificate made for this process, authenticated by the fleet
// token as the queue's file routes are, and reports what the cache holds.
type Peers struct {
	cache  string // the stager's cache root; files/SHA256 are served
	token  string
	moved  *meter
	ln     net.Listener
	pin    string
	server *http.Server
}

// ServePeers listens on every interface, on a port the system picks, and
// serves GET and HEAD /api/files/blobs/SHA256 from cacheRoot/files.
func ServePeers(cacheRoot, token string, moved *meter) (*Peers, error) {
	cert, pin, err := sessionCertificate()
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return nil, err
	}
	p := &Peers{cache: cacheRoot, token: token, pin: pin, moved: moved}
	p.ln = tls.NewListener(ln, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}})
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteBlob, p.serveBlob)
	mux.HandleFunc(contract.RouteRecipe, p.serveRecipe)
	p.server = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ErrorLog: log.New(discard{}, "", 0)}
	go func() { _ = p.server.Serve(p.ln) }()
	return p, nil
}

type discard struct{}

func (discard) Write(b []byte) (int, error) { return len(b), nil }

// Endpoint is what the queue hands fetchers.
func (p *Peers) Endpoint() *contract.PeerEndpoint {
	return &contract.PeerEndpoint{Port: p.ln.Addr().(*net.TCPAddr).Port, Pin: p.pin}
}

func (p *Peers) Close() error { return p.server.Close() }

// open authenticates the caller and opens the cached file it names.
func (p *Peers) open(w http.ResponseWriter, r *http.Request) (*os.File, string) {
	credential, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !bearer || p.token == "" || subtle.ConstantTimeCompare([]byte(credential), []byte(p.token)) != 1 {
		writeError(w, http.StatusUnauthorized, contract.CodeAuthRequired, "authentication requires a valid fleet token")
		return nil, ""
	}
	sha := r.PathValue("hash")
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return nil, ""
	}
	f, err := os.Open(filepath.Join(p.cache, contract.FileKey(contract.FileRef{SHA256: sha})))
	if err != nil {
		writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
		return nil, ""
	}
	return f, sha
}

func (p *Peers) serveRecipe(w http.ResponseWriter, r *http.Request) {
	f, sha := p.open(w, r)
	if f == nil {
		return
	}
	defer f.Close()
	serveRecipe(w, f, sha, filepath.Join(p.cache, "recipes", sha))
}

func (p *Peers) serveBlob(w http.ResponseWriter, r *http.Request) {
	f, sha := p.open(w, r)
	if f == nil {
		return
	}
	defer f.Close()
	w.Header().Set("ETag", `"`+sha+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	info, err := f.Stat()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	}
	serveFile(w, r, f, info.Size(), &p.moved.served)
}

// sessionCertificate makes a self-signed certificate for this process. Its
// pin reaches fetchers only through the queue, over the worker's own
// authenticated channel.
func sessionCertificate() (tls.Certificate, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return tls.Certificate{}, "", err
	}
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "myce peer"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.AddDate(10, 0, 0),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, "", err
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, contract.Fingerprint(der), nil
}

// ReportHoldings tells the queue at base what cacheRoot/files holds and the
// bytes this process moved, every period the queue names, until ctx ends.
// peers nil reports a machine that serves no one. A failed report waits for
// the next period; reports never hold up anything else.
func ReportHoldings(ctx context.Context, base, token string, hc *http.Client, machine, cacheRoot string, peers *Peers, moved *meter) {
	if hc == nil {
		hc = http.DefaultClient
	}
	r := reporter{base: strings.TrimRight(base, "/"), token: token, hc: hc, dir: filepath.Join(cacheRoot, "files"),
		moved: moved, report: contract.Holdings{Machine: machine, Session: randomName()}}
	if peers != nil {
		r.report.Peer = peers.Endpoint()
	}
	period, failing := time.Duration(0), false
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(period):
		}
		next, err := r.once(ctx)
		if err != nil && !failing && ctx.Err() == nil {
			log.Printf("files: holdings report: %v", err) // once per run of failures
		}
		failing = err != nil
		period = max(next, time.Second)
	}
}

type reporter struct {
	base, token string
	hc          *http.Client
	dir         string
	moved       *meter
	report      contract.Holdings
	files       []contract.FileRef
	modified    time.Time
}

func (r *reporter) once(ctx context.Context) (time.Duration, error) {
	if err := r.scan(); err != nil {
		return contract.IdlePeriod, err
	}
	r.report.Files, r.report.Moved = nil, r.moved.now()
	reply, err := r.post(ctx)
	if err == nil && !reply.Known {
		r.report.Files = r.files
		if r.report.Files == nil {
			r.report.Files = []contract.FileRef{}
		}
		reply, err = r.post(ctx)
	}
	if err != nil {
		return contract.IdlePeriod, err
	}
	return reply.Period, nil
}

// scan lists the cache's whole files again only when the folder changed:
// entries appear by rename and leave by removal, both of which change it.
func (r *reporter) scan() error {
	info, err := os.Stat(r.dir)
	if err != nil {
		return err
	}
	if r.report.Version != "" && info.ModTime().Equal(r.modified) {
		return nil
	}
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return err
	}
	files := make([]contract.FileRef, 0, len(entries))
	for _, e := range entries {
		if !e.Type().IsRegular() || !validSHA(e.Name()) {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue // removed since the listing
		}
		files = append(files, contract.FileRef{SHA256: e.Name(), SizeBytes: fi.Size()})
	}
	r.files, r.modified, r.report.Version = files, info.ModTime(), contract.HoldingsVersion(files)
	return nil
}

func (r *reporter) post(ctx context.Context) (contract.HoldingsReply, error) {
	var reply contract.HoldingsReply
	body, err := json.Marshal(r.report)
	if err != nil {
		return reply, err
	}
	ctx, cancel := context.WithTimeout(ctx, contract.IdlePeriod)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base+holdingsPath, bytes.NewReader(body))
	if err != nil {
		return reply, err
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Content-Type", "application/json")
	res, err := r.hc.Do(req)
	if err != nil {
		return reply, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return reply, apiError(res)
	}
	return reply, json.NewDecoder(res.Body).Decode(&reply)
}

// Share reports this machine's cache at cacheRoot to the queue until ctx
// ends and, when serve is set, serves it to other machines. A machine that
// cannot listen still reports what it holds and moves.
func (t *transfer) Share(ctx context.Context, machine, cacheRoot string, serve bool) {
	t.chunks = newChunkIndex(cacheRoot)
	var peers *Peers
	if serve {
		var err error
		if peers, err = ServePeers(cacheRoot, t.token, &t.moved); err != nil {
			log.Printf("files: not serving peers: %v", err)
		} else {
			context.AfterFunc(ctx, func() { peers.Close() })
		}
	}
	go ReportHoldings(ctx, t.base, t.token, t.hc, machine, cacheRoot, peers, &t.moved)
}

// Keep moves the file at path, which holds ref's bytes, into this machine's
// shared cache, so the index reports it and peers can fetch it: for files a
// worker made and uploaded, such as a built environment's archive, that it
// would otherwise delete. It takes the file whatever the result. Only a
// file on the cache's volume can be kept; it moves by rename, never copied.
func (t *transfer) Keep(path string, ref contract.FileRef) error {
	if t.chunks == nil {
		os.Remove(path)
		return errors.New("this transfer has no shared cache")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	got, rec, err := identify(f)
	f.Close()
	if err == nil && got != ref {
		err = ErrIntegrity
	}
	dest := t.chunks.dataFile(ref.SHA256)
	if err == nil {
		err = os.Chmod(path, 0o444)
	}
	if err == nil {
		err = os.MkdirAll(filepath.Dir(dest), 0o755)
	}
	if err == nil {
		err = os.Rename(path, dest)
	}
	if err != nil {
		os.Remove(path)
		return err
	}
	touch(dest) // newest in the cache, as if just fetched
	if rec != nil {
		return t.chunks.save(ref.SHA256, rec)
	}
	return nil
}
