package files

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/contract"
)

const peerModelsPath = "/api/files/public-models/"

type modelSharing struct {
	*transfer
	receipt, id string
	waitLeft    time.Duration
}

func modelReceipt(root, id string) string {
	return filepath.Join(root, "tmp", "public-models", id)
}

// Only a tree built from an anonymous public listing can get a receipt.
// It is written under the same lock that publishes and removes the tree.
type publicModelReceipt struct {
	Model contract.ModelSnapshot      `json:"model"`
	Files map[string]contract.FileRef `json:"files"`
}

func (m *modelSharing) publish(model contract.ModelSnapshot, refs map[string]contract.FileRef) {
	raw, err := json.Marshal(publicModelReceipt{model, refs})
	if err == nil && len(raw) <= jsonLimit && os.MkdirAll(filepath.Dir(m.receipt), 0700) == nil {
		_ = writeAtomic(m.receipt, raw)
	}
}

// Receipts are in tmp so a rollback to a worker that does not understand
// them clears them before it can replace a cached tree.
func (s *Stager) pruneModelReceipts() {
	dir := modelReceipt(s.root, "")
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		if _, err := os.Stat(filepath.Join(s.root, "trees", entry.Name())); os.IsNotExist(err) {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
}

func (m *modelSharing) find(ctx context.Context) source {
	ctx, cancel := context.WithTimeout(ctx, 2*recoveryPeriod)
	defer cancel()
	holders := m.lookupHolders(ctx, holdersPath+m.id+"?public_model=1")
	started := time.Now()
	answers := make(chan source, len(holders))
	for _, h := range holders {
		go func() {
			if h.Key == "" {
				answers <- source{}
				return
			}
			src := source{base: h.URL, hc: m.pinned(h.Pin), peer: &h}
			res, done, err := m.doAt(ctx, src, &pace{}, http.MethodHead, peerModelsPath+m.id, nil, 0, nil)
			if err == nil {
				done()
				if res.StatusCode == http.StatusOK && res.Header.Get(quietHeader) == "" {
					answers <- src
					return
				}
			}
			answers <- source{}
		}()
	}
	for range holders {
		if src := <-answers; src.peer != nil {
			m.waitLeft = modelPeerWindow - time.Since(started)
			return src
		}
	}
	return source{}
}

func (m *modelSharing) get(ctx context.Context, src source, f sibling) (*http.Response, contract.FileRef, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src.base+peerModelsPath+m.id+"?name="+url.QueryEscape(f.Name), nil)
	if err != nil {
		return nil, contract.FileRef{}, err
	}
	req.Header.Set("Authorization", "Bearer "+src.peer.Key)
	res, err := src.hc.Do(req)
	if err != nil {
		return nil, contract.FileRef{}, err
	}
	size, digest := f.identity()
	ref := contract.FileRef{SHA256: strings.Trim(res.Header.Get("ETag"), `"`), SizeBytes: res.ContentLength}
	if res.Header.Get(quietHeader) != "" || res.StatusCode != http.StatusOK || !validRef(ref) || ref.SizeBytes != size || f.LFS != nil && ref.SHA256 != digest {
		res.Body.Close()
		return nil, contract.FileRef{}, ErrIntegrity
	}
	return res, ref, nil
}

// The 8 MB/s floor is near the high end of small hub samples. Allow
// five seconds of network wait for setup and bursts, across the snapshot.
const modelPeerRate = 8_000_000
const modelPeerWindow = 5 * recoveryPeriod

type modelPeerBody struct {
	io.ReadCloser
	timer    *time.Timer
	waitLeft *time.Duration
}

func (b modelPeerBody) account(started time.Time, n int) {
	b.timer.Stop()
	*b.waitLeft = min(modelPeerWindow, *b.waitLeft-time.Since(started)+time.Duration(n)*time.Second/modelPeerRate)
}

func (b modelPeerBody) Read(p []byte) (int, error) {
	started := time.Now()
	b.timer.Reset(*b.waitLeft)
	n, err := b.ReadCloser.Read(p)
	b.account(started, n)
	return n, err
}

func (h hub) copyPeer(ctx context.Context, sharing *modelSharing, peer source, f sibling, file *os.File, sums modelHashes, progress *download, size int64) (int64, contract.FileRef, error) {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	started := time.Now()
	timer := time.AfterFunc(sharing.waitLeft, stop)
	res, ref, err := sharing.get(ctx, peer, f)
	body := modelPeerBody{timer: timer, waitLeft: &sharing.waitLeft}
	body.account(started, 0)
	if err != nil {
		return 0, ref, err
	}
	defer res.Body.Close()
	body.ReadCloser = res.Body
	res.Body = body
	n, err := copyModel(ctx, res, file, sums, progress, 0, size)
	h.moved.peer.Add(n)
	if err == nil {
		// A completed file can pay for ordinary request latency. A slow
		// response still spends the allowance before it can earn this back.
		sharing.waitLeft = min(modelPeerWindow, sharing.waitLeft+50*time.Millisecond)
	}
	return n, ref, err
}

type modelVisibility struct {
	id      string
	until   time.Time
	stamp   os.FileInfo
	receipt publicModelReceipt
}

func (p *Peers) serveModel(w http.ResponseWriter, r *http.Request) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || subtle.ConstantTimeCompare([]byte(key), []byte(p.modelKey)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	id, name := r.PathValue("id"), r.URL.Query().Get("name")
	if !validSHA(id) || (r.Method != http.MethodHead || name != "") && !cleanName(name) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if _, err := os.Stat(modelReceipt(p.models.root, id)); err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	// A rebuild can replace both receipt and tree. Open the file under the
	// tree lock so the two always describe the same publication.
	lock := p.models.keyLock("trees/" + id)
	if !lock.TryAcquire(1) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	cached := p.publicModel.Load()
	file, ref, model, err := p.models.openPublicModel(id, name, cached)
	lock.Release(1)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if currentQuiet() != (Quiet{}) {
		w.Header().Set(quietHeader, "1")
	}
	if file != nil {
		defer file.Close()
	}
	// Each new snapshot probes with HEAD and gets a fresh anonymous check.
	// Reuse that answer briefly for GETs in the same snapshot.
	if r.Method == http.MethodHead || model != cached || !time.Now().Before(model.until) {
		started := time.Now()
		anonymous := p.models.hub
		anonymous.tokenFile = ""
		ctx, cancel := context.WithTimeout(r.Context(), 2*recoveryPeriod)
		defer cancel()
		if public, err := anonymous.public(ctx, model.receipt.Model); err != nil || !public {
			if cached != nil && cached.id == id {
				p.publicModel.CompareAndSwap(cached, nil)
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		checked := *model
		checked.until = started.Add(time.Minute)
		p.publicModel.Store(&checked)
	}
	if file == nil {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	serveFile(w, r, file, ref.SizeBytes, &p.moved.served)
}

func (s *Stager) openPublicModel(id, name string, cached *modelVisibility) (*os.File, contract.FileRef, *modelVisibility, error) {
	tree := filepath.Join(s.root, "trees", id)
	var ref contract.FileRef
	if _, err := os.Stat(tree); err != nil {
		return nil, ref, nil, err
	}
	model, err := readModelReceipt(modelReceipt(s.root, id), id, cached)
	if err != nil || name == "" {
		return nil, ref, model, err
	}
	ref = model.receipt.Files[name]
	if !validRef(ref) {
		return nil, ref, nil, ErrIntegrity
	}
	root, err := os.OpenRoot(tree)
	if err != nil {
		return nil, ref, nil, err
	}
	defer root.Close()
	file, err := root.Open(filepath.FromSlash(name))
	if err != nil {
		return nil, ref, nil, err
	}
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		file.Close()
		return nil, ref, nil, ErrIntegrity
	}
	return file, ref, model, nil
}

// Checked under the tree lock. A rebuild publishes a new receipt by rename.
func readModelReceipt(path, id string, cached *modelVisibility) (*modelVisibility, error) {
	stamp, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if cached != nil && cached.id == id && os.SameFile(stamp, cached.stamp) &&
		stamp.Size() == cached.stamp.Size() && stamp.ModTime().Equal(cached.stamp.ModTime()) {
		return cached, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	model := &modelVisibility{id: id, stamp: stamp}
	if err := json.NewDecoder(io.LimitReader(file, jsonLimit)).Decode(&model.receipt); err != nil {
		return nil, err
	}
	if snapshot := model.receipt.Model; validateModel(snapshot) != nil || contract.ModelKey(snapshot) != "trees/"+id {
		return nil, ErrIntegrity
	}
	return model, nil
}
