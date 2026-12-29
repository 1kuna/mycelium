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
	queue, peer, nas, hub, served, hits, misses atomic.Int64
}

func (m *meter) now() contract.Moved {
	return contract.Moved{Queue: m.queue.Load(), Peer: m.peer.Load(), NAS: m.nas.Load(), Hub: m.hub.Load(),
		Served: m.served.Load(), CacheHits: m.hits.Load(), CacheMisses: m.misses.Load()}
}

// meterOf is t's meter, or a fresh one for a transfer that keeps none.
func meterOf(t contract.Transfer) *meter {
	if t, ok := t.(*transfer); ok {
		return &t.moved
	}
	return &meter{}
}

// Peers serves this machine's verified cache files to other machines over
// TLS with a certificate and a key made for this process, which fetchers get
// from the queue, and reports what the cache holds.
type Peers struct {
	models      *Stager
	publicModel atomic.Pointer[modelVisibility]
	modelKey    string
	cache       string // the stager's cache root; files/SHA256 are served
	key         string
	moved       *meter
	ln          net.Listener
	pin         string
	server      *http.Server
}

// ServePeers listens on every interface, on a port the system picks, and
// serves GET and HEAD /api/files/blobs/SHA256, and its chunk list, from
// cacheRoot/files and the kept files beside it.
func ServePeers(cacheRoot string, moved *meter) (*Peers, error) {
	return servePeers(cacheRoot, moved, nil)
}

func servePeers(cacheRoot string, moved *meter, models *Stager) (*Peers, error) {
	cert, pin, err := sessionCertificate()
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		return nil, err
	}
	p := &Peers{models: models, cache: cacheRoot, key: rand.Text(), pin: pin, moved: moved}
	p.ln = tls.NewListener(ln, &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}})
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteBlob, p.serveBlob)
	mux.HandleFunc(contract.RouteBlobChunks, p.serveBlob)
	if models != nil {
		p.modelKey = rand.Text()
		mux.HandleFunc("GET "+peerModelsPath+"{id}", p.serveModel)
	}
	p.server = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ErrorLog: log.New(discard{}, "", 0)}
	go func() { _ = p.server.Serve(p.ln) }()
	return p, nil
}

type discard struct{}

func (discard) Write(b []byte) (int, error) { return len(b), nil }

// Endpoint is what the queue hands fetchers.
func (p *Peers) Endpoint() *contract.PeerEndpoint {
	return &contract.PeerEndpoint{Port: p.ln.Addr().(*net.TCPAddr).Port, Pin: p.pin, Key: p.key, PublicModelKey: p.modelKey}
}

func (p *Peers) Close() error { return p.server.Close() }

func (p *Peers) serveBlob(w http.ResponseWriter, r *http.Request) {
	credential, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !bearer || subtle.ConstantTimeCompare([]byte(credential), []byte(p.key)) != 1 {
		writeError(w, http.StatusUnauthorized, contract.CodeAuthRequired, "authentication requires the key this machine gave the queue")
		return
	}
	sha := r.PathValue("hash")
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return
	}
	f, err := os.Open(filepath.Join(p.cache, contract.FileKey(contract.FileRef{SHA256: sha})))
	if err != nil {
		f, err = os.Open(keptPath(p.cache, sha))
	}
	if err != nil {
		writeError(w, http.StatusNotFound, "file_unknown", "no stored file has this digest")
		return
	}
	defer f.Close()
	w.Header().Set("ETag", `"`+sha+`"`)
	w.Header().Set("Cache-Control", "private, immutable")
	if r.Pattern == contract.RouteBlobChunks {
		serveChunks(w, r, f)
		return
	}
	info, err := f.Stat()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "file_blob_unavailable", "file read failed")
		return
	}
	if currentQuiet() != (Quiet{}) {
		w.Header().Set(quietHeader, "1") // whoever asks has it sent from elsewhere if it can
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

// Sharing is how one machine takes part in the content location index.
type Sharing struct {
	Models    *Stager // nil serves no public snapshots
	Machine   string
	CacheRoot string  // the stager's cache; files/ and kept/ are reported
	Serve     bool    // serve them to other machines
	Storage   bool    // the operator marked this machine as storage
	Keeper    *Keeper // nil keeps no files for the queue
	Via       string  // the machine a lent disk is reached through
	marker    string  // a file that must exist before the cache is read: a detached share has none
}

// ReportHoldings tells the queue at base what the cache holds and keeps and
// the bytes this process moved, every period the queue names, until ctx
// ends, and carries out the keeps and drops the queue answers with. peers
// nil reports a machine that serves no one. A failed report waits for the
// next period; reports never hold up anything else.
func ReportHoldings(ctx context.Context, base, token string, hc *http.Client, share Sharing, peers *Peers, moved *meter) {
	if hc == nil {
		hc = http.DefaultClient
	}
	r := reporter{base: strings.TrimRight(base, "/"), token: token, hc: hc, dir: filepath.Join(share.CacheRoot, "files"),
		moved: moved, keeper: share.Keeper, marker: share.marker,
		report: contract.Holdings{Machine: share.Machine, Session: randomName(), Storage: share.Storage, Via: share.Via}}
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
	keeper      *Keeper
	marker      string
	report      contract.Holdings
	files       []contract.FileRef
	kept        []string
	modified    [2]time.Time // files/ and kept/
}

func (r *reporter) once(ctx context.Context) (time.Duration, error) {
	if err := r.scan(); err != nil {
		return contract.IdlePeriod, err
	}
	r.report.Files, r.report.Kept, r.report.Moved = nil, nil, r.moved.now()
	r.report.Seq++
	if r.keeper != nil && r.report.Peer != nil {
		r.report.Room, r.report.Short = r.keeper.room()
	}
	if r.keeper != nil {
		r.report.Failed, r.report.Sound = r.keeper.takeFailed()
	}
	reply, err := r.post(ctx)
	if err == nil && !reply.Known {
		r.report.Files, r.report.Kept, r.report.Failed, r.report.Sound = r.files, r.kept, nil, nil
		if r.report.Files == nil {
			r.report.Files = []contract.FileRef{}
		}
		r.report.Seq++
		reply, err = r.post(ctx)
	}
	if err != nil {
		return contract.IdlePeriod, err
	}
	if r.keeper != nil {
		r.keeper.apply(ctx, reply)
	}
	return reply.Period, nil
}

// scan lists the cache's whole files and the kept files again only when a
// folder changed: entries appear by rename or link and leave by removal,
// all of which change it. A kept file is reported whether or not the cache
// still has an entry for it.
func (r *reporter) scan() error {
	if r.marker != "" {
		id, err := diskID(r.marker)
		if err != nil {
			return err
		}
		r.report.Disk = id
	}
	dirs := [2]string{r.dir, filepath.Join(filepath.Dir(r.dir), "kept")}
	var modified [2]time.Time
	for i, dir := range dirs {
		info, err := os.Stat(dir)
		if err != nil && (i == 0 || !missing(err)) {
			return err
		}
		if err == nil {
			modified[i] = info.ModTime()
		}
	}
	changed := r.keeper != nil && r.keeper.changed.Swap(false)
	if r.report.Version != "" && modified == r.modified && !changed {
		return nil
	}
	sizes := map[string]int64{}
	var kept []string
	for i, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil && (i == 0 || !missing(err)) {
			return err
		}
		for _, e := range entries {
			if !e.Type().IsRegular() || !validSHA(e.Name()) {
				continue
			}
			fi, err := e.Info()
			if err != nil {
				continue // removed since the listing
			}
			sizes[e.Name()] = fi.Size()
			if i == 1 {
				kept = append(kept, e.Name())
			}
		}
	}
	files := make([]contract.FileRef, 0, len(sizes))
	for sha, size := range sizes {
		files = append(files, contract.FileRef{SHA256: sha, SizeBytes: size})
	}
	r.files, r.kept, r.modified, r.report.Version = files, kept, modified, contract.HoldingsVersion(files, kept)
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

// Share reports this machine's cache to the queue until ctx ends and, when
// share.Serve is set, serves it to other machines. A machine that cannot
// listen still reports what it holds and moves; it keeps nothing for the
// queue, since no other machine could read it.
func (t *transfer) Share(ctx context.Context, share Sharing) {
	var peers *Peers
	if share.Serve {
		var err error
		if peers, err = servePeers(share.CacheRoot, &t.moved, share.Models); err != nil {
			log.Printf("files: not serving peers: %v", err)
		} else {
			context.AfterFunc(ctx, func() { peers.Close() })
		}
	}
	go ReportHoldings(ctx, t.base, t.token, t.hc, share, peers, &t.moved)
}

// diskMarker names a folder an operator lent as a storage disk, and holds
// the disk's own ID. A share that is not mounted has no marker, so nothing
// is ever written to the empty folder under it. Every machine that mounts
// the share reads the same ID, so the queue counts it as one disk.
const diskMarker = ".myce-storage"

// PrepareDisk marks root, an existing folder, as a lent storage disk. A
// disk that already has an ID keeps it.
func PrepareDisk(root string) error {
	if info, err := os.Stat(root); err != nil || !info.IsDir() {
		return errors.Join(err, errors.New("storage disk must be an existing folder"))
	}
	marker := filepath.Join(root, diskMarker)
	if _, err := diskID(marker); err == nil {
		return nil
	}
	return writeAtomic(marker, []byte(randomName()+"\n"))
}

// diskID reads a lent disk's ID from its marker, each time it is needed:
// two machines that prepared one share at once both end with the ID that
// was written last.
func diskID(marker string) (string, error) {
	data, err := os.ReadFile(marker)
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if id == "" || len(id) > 64 {
		return "", errors.New("storage disk has no ID: prepare it again")
	}
	return id, nil
}

// LendDisk serves root, a folder on another disk or a mounted share, as a
// storage machine of its own that only keeps the fleet's files, lent bytes
// of it. It is reached through host, so a copy on it and a copy on host's
// own disk count as one. A disk that is detached reports nothing and its
// copies stop counting until it is back.
func (t *transfer) LendDisk(ctx context.Context, host, root string, lent uint64) error {
	marker := filepath.Join(root, diskMarker)
	if _, err := diskID(marker); err != nil {
		return err
	}
	moved := &meter{}
	peers, err := ServePeers(root, moved)
	if err != nil {
		return err
	}
	context.AfterFunc(ctx, func() { peers.Close() })
	share := Sharing{Machine: host + "+storage", Via: host, CacheRoot: root, Serve: true, Storage: true, marker: marker,
		Keeper: NewStager(root, "", t, NewSweeper(lent)).Keep(lent)}
	go ReportHoldings(ctx, t.base, t.token, t.hc, share, peers, moved)
	return nil
}
