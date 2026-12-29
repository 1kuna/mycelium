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
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

const peerModelsPath = "/api/files/public-models/"

type modelSharing struct {
	*transfer
	receipt, id string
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
			return src
		}
	}
	return source{}
}

func (m *modelSharing) get(ctx context.Context, src source, f sibling) (*http.Response, contract.FileRef, func(), error) {
	res, done, err := m.doAt(ctx, src, &pace{service: recoveryPeriod}, http.MethodGet, peerModelsPath+m.id+"?name="+url.QueryEscape(f.Name), nil, 0, nil)
	if err != nil {
		return nil, contract.FileRef{}, nil, err
	}
	size, digest := f.identity()
	ref := contract.FileRef{SHA256: strings.Trim(res.Header.Get("ETag"), `"`), SizeBytes: res.ContentLength}
	if res.Header.Get(quietHeader) != "" || res.StatusCode != http.StatusOK || !validRef(ref) || ref.SizeBytes != size || f.LFS != nil && ref.SHA256 != digest {
		done()
		return nil, contract.FileRef{}, nil, ErrIntegrity
	}
	return res, ref, done, nil
}

type modelPeerBody struct {
	io.ReadCloser
	bytes *atomic.Int64
}

func (b modelPeerBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes.Add(int64(n))
	return n, err
}

func (h hub) copyPeer(ctx context.Context, raw string, size int64, sharing *modelSharing, peer source, f sibling, file *os.File, sums modelHashes, progress *download) (int64, contract.FileRef, error) {
	ctx, stop := context.WithCancel(ctx)
	var read atomic.Int64
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		h.compareModelSources(ctx, stop, raw, size, &read)
	}()
	defer func() {
		stop()
		<-checked
	}()
	res, ref, done, err := sharing.get(ctx, peer, f)
	if err != nil {
		return 0, ref, err
	}
	defer done()
	res.Body = modelPeerBody{res.Body, &read}
	n, err := copyModel(ctx, res, file, sums, progress, 0, size)
	h.moved.peer.Add(n)
	return n, ref, err
}

// Give the peer a head start. If the transfer is still running, compare how
// much the two sources deliver over the same time using a small hub range.
// A healthy short copy never asks the hub for data. Later samples catch a
// peer that slows down mid-file without requiring a fixed bandwidth floor.
func (h hub) compareModelSources(ctx context.Context, stopPeer context.CancelFunc, raw string, size int64, peer *atomic.Int64) {
	const sample = 64 << 10
	timer := time.NewTimer(recoveryPeriod)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		start := peer.Load()
		if start >= size {
			return
		}
		end := start + min(sample, size-start)
		started := time.Now()
		res, err := h.getSpan(ctx, raw, start, end, size, true)
		if err == nil {
			faster := h.modelSampleFaster(res, started, start, end, size, peer)
			res.Body.Close()
			if faster {
				stopPeer()
				return
			}
		}
		timer.Reset(5 * recoveryPeriod)
	}
}

func (h hub) modelSampleFaster(res *http.Response, started time.Time, start, end, size int64, peer *atomic.Int64) bool {
	// Check during the sample so a slow origin on a small file does not
	// have to send the entire sample once it has already overtaken the peer.
	var buf [4 << 10]byte
	headers := time.Now()
	var sampled int64
	for sampled < end-start {
		n, err := io.ReadFull(res.Body, buf[:min(int64(len(buf)), end-start-sampled)])
		sampled += int64(n)
		h.moved.hub.Add(int64(n))
		// If Range was ignored, switching means reading the prefix
		// again. Discount the sample by that extra work.
		equivalent := float64(sampled)
		if res.StatusCode == http.StatusOK {
			equivalent *= float64(size-start) / float64(size)
		}
		after := peer.Load()
		if after >= size {
			return false
		}
		if equivalent > float64(after-start) {
			return true
		}
		if err != nil {
			return false
		}
	}

	// The hub's connection setup can outweigh a small sample even when
	// the hub would finish a large file much sooner. Include that cost
	// once in the estimate for the bytes still to come.
	after := peer.Load()
	remaining := size - after
	originBytes := remaining
	if res.StatusCode == http.StatusOK {
		originBytes = size
	}
	now := time.Now()
	originTime := headers.Sub(started).Seconds() + now.Sub(headers).Seconds()*float64(originBytes)/float64(sampled)
	peerTime := now.Sub(started).Seconds() * float64(remaining) / float64(after-start)
	return remaining > 0 && originTime < peerTime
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
	file, ref, model, err := p.models.openPublicModel(id, name)
	lock.Release(1)
	if err != nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if currentQuiet() != (Quiet{}) {
		w.Header().Set(quietHeader, "1")
	}
	if file == nil {
		w.WriteHeader(http.StatusOK)
		return
	}
	defer file.Close()
	// A formerly public repository may now require access. Recheck at the
	// sender too: a peer credential grants no access to restricted models.
	anonymous := p.models.hub
	anonymous.tokenFile = ""
	ctx, cancel := context.WithTimeout(r.Context(), 2*recoveryPeriod)
	defer cancel()
	if public, err := anonymous.public(ctx, model); err != nil || !public {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	serveFile(w, r, file, ref.SizeBytes, &p.moved.served)
}

func (s *Stager) openPublicModel(id, name string) (*os.File, contract.FileRef, contract.ModelSnapshot, error) {
	tree := filepath.Join(s.root, "trees", id)
	var ref contract.FileRef
	var receiptInfo publicModelReceipt
	if _, err := os.Stat(tree); err != nil {
		return nil, ref, contract.ModelSnapshot{}, err
	}
	receipt, err := os.Open(modelReceipt(s.root, id))
	if err != nil {
		return nil, ref, contract.ModelSnapshot{}, err
	}
	defer receipt.Close()
	if name == "" {
		return nil, ref, contract.ModelSnapshot{}, nil
	}
	if err := json.NewDecoder(io.LimitReader(receipt, jsonLimit)).Decode(&receiptInfo); err != nil {
		return nil, ref, contract.ModelSnapshot{}, err
	}
	ref = receiptInfo.Files[name]
	if !validRef(ref) || validateModel(receiptInfo.Model) != nil || contract.ModelKey(receiptInfo.Model) != "trees/"+id {
		return nil, ref, contract.ModelSnapshot{}, ErrIntegrity
	}
	root, err := os.OpenRoot(tree)
	if err != nil {
		return nil, ref, contract.ModelSnapshot{}, err
	}
	defer root.Close()
	file, err := root.Open(filepath.FromSlash(name))
	if err != nil {
		return nil, ref, contract.ModelSnapshot{}, err
	}
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		file.Close()
		return nil, ref, contract.ModelSnapshot{}, ErrIntegrity
	}
	return file, ref, receiptInfo.Model, nil
}
