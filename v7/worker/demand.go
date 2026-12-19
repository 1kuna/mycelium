package worker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

type demandState struct {
	mu        sync.Mutex
	index     demandIndex
	fetching  bool
	installed contract.DemandProof
	current   bool
	binding   contract.CheckinBinding
	target    contract.DemandVersion
	private   bool
	expires   time.Time
	epoch     uint64
}

type downloadCursor struct {
	Manifest     contract.DemandManifest
	Page, Bytes  int64
	Digest, Last string
}

func (w *worker) closeDemand() {
	w.invalidateDemand()
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	d.index = demandIndex{}
	d.installed = contract.DemandProof{}
}

func (w *worker) invalidateDemand() {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	d.epoch++
	d.binding = contract.CheckinBinding{}
	d.current = false
}

func (w *worker) demandProof() *contract.DemandProof {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.installed.Digest == "" {
		return nil
	}
	proof := d.installed
	return &proof
}

func (w *worker) acceptDemand(c contract.Checkin, r contract.CheckinReply, private bool) {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	binding := *r.Binding
	if binding.Cluster != d.binding.Cluster || binding.Machine != d.binding.Machine || binding.Term != d.binding.Term || binding.Session != d.binding.Session || binding.Generation != d.binding.Generation || binding.Ledger != d.binding.Ledger || private != d.private {
		d.epoch++
	}
	d.binding, d.private = binding, private
	d.expires = w.clock.Now().Add(3 * r.Period)
	d.current = false
	if r.Demand == nil {
		d.target = contract.DemandVersion{}
		return
	}
	d.target = *r.Demand
	if d.installed.Version == d.target {
		d.current = c.Demand != nil && *c.Demand == d.installed
		return
	}
	if d.fetching || w.cfg.FetchDemand == nil {
		return
	}
	d.fetching = true
	version := d.target
	w.wg.Go(func() {
		err := w.downloadDemand(w.ctx, version)
		d.mu.Lock()
		d.fetching = false
		d.mu.Unlock()
		if err == nil {
			w.poke()
		}
	})
}

// Sorted frames let the worker search the wire index on disk. Every line
// has a local checksum for random reads, in addition to the ordered chain
// verified on download and restart. JSON escapes embedded newlines.
const demandLine = sha256.Size*2 + contract.DemandPageLimit + 1

type demandIndex struct {
	path       string
	start, end int64
}

func demandFrame(raw []byte) []byte {
	h := sha256.Sum256(raw)
	frame := make([]byte, 0, 2*sha256.Size+len(raw)+1)
	frame = hex.AppendEncode(frame, h[:])
	frame = append(frame, raw...)
	return append(frame, '\n')
}

func readFrame(r *bufio.Reader, out any) (int64, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, io.EOF) || errors.Is(err, bufio.ErrBufferFull) {
		return 0, contract.ErrStale
	}
	if err != nil {
		return 0, err
	}
	if len(line) <= 2*sha256.Size+1 {
		return 0, contract.ErrStale
	}
	raw := line[2*sha256.Size : len(line)-1]
	h := sha256.Sum256(raw)
	if !bytes.Equal(line[:2*sha256.Size], hex.AppendEncode(nil, h[:])) || json.Unmarshal(raw, out) != nil {
		return 0, contract.ErrStale
	}
	return int64(len(line)), nil
}

func (d *demandState) holds(key, protection string) bool {
	f, err := os.Open(d.index.path)
	if err != nil {
		return true
	}
	defer f.Close()
	return d.index.contains(f, key) || protection != "" && d.index.contains(f, protection)
}

// Search by byte offset. Read back at most one frame to find the start
// of the page containing mid. An unreadable index cannot authorize eviction.
func (idx demandIndex) contains(f *os.File, key string) bool {
	lo, hi := idx.start, idx.end
	buf := make([]byte, demandLine)
	r := bufio.NewReaderSize(f, demandLine)
	for lo < hi {
		mid := lo + (hi-lo)/2
		start := max(lo, mid-demandLine)
		prev := buf[:mid-start]
		if _, err := f.ReadAt(prev, start); err != nil {
			return true
		}
		start += int64(bytes.LastIndexByte(prev, '\n') + 1)
		r.Reset(io.NewSectionReader(f, start, hi-start))
		var p contract.DemandPage
		n, err := readFrame(r, &p)
		if err != nil || len(p.Entries) == 0 || start+n <= mid {
			return true
		}
		switch {
		case key < p.Entries[0].Key:
			hi = start
		case key > p.Entries[len(p.Entries)-1].Key:
			lo = start + n
		default:
			_, ok := slices.BinarySearchFunc(p.Entries, key, func(e contract.DemandEntry, k string) int { return strings.Compare(e.Key, k) })
			return ok
		}
	}
	return false
}

func (c *downloadCursor) advance(p *contract.DemandPage) ([]byte, error) {
	if p == nil || p.Ordinal != c.Page || c.Page >= c.Manifest.Pages || len(p.Entries) == 0 {
		return nil, contract.ErrStale
	}
	raw, err := json.Marshal(p)
	if err != nil || len(raw) > contract.DemandPageLimit || int64(len(raw)) > c.Manifest.Bytes-c.Bytes || p.Checksum != p.Digest(c.Digest) {
		return nil, contract.ErrStale
	}
	for _, e := range p.Entries {
		if e.Key <= c.Last || !slices.Contains(contract.JobClasses(), e.Class) {
			return nil, contract.ErrStale
		}
		c.Last = e.Key
	}
	c.Bytes += int64(len(raw))
	c.Digest = p.Checksum
	c.Page++
	return raw, nil
}

// Regenerate the cursor from complete, verified frames. Leave the last
// page for the leader so it always confirms the manifest before install.
func resumeDemand(ctx context.Context, f *os.File, v contract.DemandVersion) (downloadCursor, int64, error) {
	var c downloadCursor
	r := bufio.NewReaderSize(f, demandLine)
	end, err := readFrame(r, &c.Manifest)
	if err != nil && !errors.Is(err, contract.ErrStale) {
		return c, 0, err
	}
	if err != nil || c.Manifest.Version != v {
		return downloadCursor{}, 0, nil
	}
	c.Digest = contract.DemandDigest(v)
	for c.Page+1 < c.Manifest.Pages {
		if err := ctx.Err(); err != nil {
			return c, end, err
		}
		var p contract.DemandPage
		n, err := readFrame(r, &p)
		if err != nil {
			if !errors.Is(err, contract.ErrStale) {
				return c, end, err
			}
			break
		}
		next := c
		if _, err := next.advance(&p); err != nil {
			break
		}
		c = next
		end += n
	}
	if c.Page == 0 {
		return downloadCursor{}, 0, nil
	}
	return c, end, nil
}

// The worker holds the exclusive state-root custody lock. Installed
// proofs are session-local, so only a verified download prefix survives
// restart. A rolled-back SQLite worker will rebuild its own derived index.
var retiredDemandFiles = []string{"demand.db-wal", "demand.db-shm", "demand.db-journal", "demand.db", "demand.index"}

func (w *worker) startDemand() {
	for _, name := range retiredDemandFiles {
		path := filepath.Join(w.cfg.Node.StateRoot, name)
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("worker: cannot reclaim %s: %v", name, err)
		}
	}
	if err := w.chargeDemand(); err != nil {
		log.Printf("worker: cannot measure demand scratch: %v", err)
	}
}

func demandSize(root string) (uint64, error) {
	b, err := localfs.NewWriteBudget(root)
	if err != nil {
		return 0, err
	}
	for _, name := range append([]string{"demand.next"}, retiredDemandFiles...) {
		info, err := os.Stat(filepath.Join(root, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if err := b.Add(name, uint64(info.Size())); err != nil {
			return 0, err
		}
	}
	return b.Bytes, nil
}

func (w *worker) chargeDemand() error {
	size, err := demandSize(w.cfg.Node.StateRoot)
	if err == nil {
		files.SetDemandBytes(w.cfg.Sweeper, size)
	}
	return err
}

func (w *worker) appendDemand(ctx context.Context, path string, end int64, data []byte) error {
	if w.cfg.Sweeper != nil {
		b, err := localfs.NewWriteBudget(path)
		if err != nil {
			return err
		}
		previous := b
		if end != 0 {
			if err := previous.Add("demand.next", uint64(end)); err != nil {
				return err
			}
		}
		if err := b.Add("demand.next", uint64(end)+uint64(len(data))); err != nil {
			return err
		}
		hold, err := w.cfg.Sweeper.Need(files.WithBackground(ctx), path, b.Bytes-previous.Bytes)
		if err != nil {
			return err
		}
		defer hold.Release()
	}
	flags := os.O_WRONLY
	if end == 0 {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return err
	}
	_, err = f.WriteAt(data, end)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil && end == 0 {
		err = localfs.SyncParent(path)
	}
	return errors.Join(err, w.chargeDemand())
}

func (w *worker) downloadDemand(ctx context.Context, version contract.DemandVersion) error {
	root := w.cfg.Node.StateRoot
	path := filepath.Join(root, "demand.next")
	var c downloadCursor
	var end int64
	f, err := os.Open(path)
	if err == nil {
		c, end, err = resumeDemand(ctx, f, version)
		if err := errors.Join(err, f.Close()); err != nil {
			return err
		}
		if end == 0 {
			err = os.Remove(path)
		} else {
			err = os.Truncate(path, end)
		}
		if err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := w.chargeDemand(); err != nil {
		return err
	}
	for {
		r, err := w.cfg.FetchDemand(ctx, version, c.Page)
		if err != nil {
			return err
		}
		m := r.Manifest
		if r.Pending || m.Version != version || m.Pages < 0 || m.Bytes < 0 || m.Pages > m.Bytes ||
			m.Pages == 0 && r.Page != nil || m.Bytes > 0 && (m.Bytes-1)/contract.DemandPageLimit >= m.Pages {
			return contract.ErrStale
		}
		var data []byte
		if c.Page == 0 {
			c = downloadCursor{Manifest: m, Digest: contract.DemandDigest(version)}
			header, err := json.Marshal(m)
			if err != nil || len(header) > contract.DemandPageLimit {
				return contract.ErrStale
			}
			data = demandFrame(header)
		} else if c.Manifest != m {
			return contract.ErrStale
		}
		if m.Pages != 0 {
			raw, err := c.advance(r.Page)
			if err != nil {
				return err
			}
			data = append(data, demandFrame(raw)...)
		}
		last := c.Page == m.Pages
		if last && (c.Bytes != m.Bytes || c.Digest != m.Digest) {
			return contract.ErrStale
		}
		if err := w.appendDemand(ctx, path, end, data); err != nil {
			return err
		}
		end += int64(len(data))
		if last {
			break
		}
	}
	header, _ := json.Marshal(c.Manifest)
	idx := demandIndex{path: filepath.Join(root, "demand.index"), start: int64(len(demandFrame(header))), end: end}
	d := &w.demand
	d.mu.Lock()
	if err := ctx.Err(); err != nil {
		d.mu.Unlock()
		return err
	}
	if err := os.Rename(path, idx.path); err != nil {
		d.mu.Unlock()
		return err
	}
	d.index = idx
	d.installed = c.Manifest.DemandProof
	d.current = false
	d.mu.Unlock()
	return errors.Join(localfs.SyncParent(idx.path), w.chargeDemand())
}

// An ordinary check-in can advance the round while an admitted read is
// running. Only a change of custody, policy or contact invalidates it.
func (w *worker) guardEviction(ctx context.Context, pairs []contract.DemandPair) contract.EvictionPermit {
	d := &w.demand
	d.mu.Lock()
	binding, epoch, private, expires := d.binding, d.epoch, d.private, d.expires
	d.mu.Unlock()
	if binding.Round == 0 || binding.Replayed || !w.clock.Now().Before(expires) || len(pairs) == 0 || len(pairs) > contract.DemandBatch {
		return nil
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	req := contract.DemandRequest{Binding: binding, ID: hex.EncodeToString(nonce[:]), Keys: pairs}
	answer := contract.DemandAnswer{Held: make([]bool, len(pairs))}
	if !private {
		if w.cfg.ConfirmDemand == nil {
			return nil
		}
		var err error
		answer, err = w.cfg.ConfirmDemand(ctx, req)
		if err != nil || answer.ID != req.ID || answer.Index == 0 || answer.Version.Root == "" || len(answer.Held) != len(pairs) || answer.Digest != answer.Checksum(req) {
			return nil
		}
	}
	used := make([]bool, len(pairs))
	return func(i int, remove func() error) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		if ctx.Err() != nil || i < 0 || i >= len(pairs) || used[i] || epoch != d.epoch || !w.clock.Now().Before(expires) || !w.clock.Now().Before(d.expires) {
			return nil
		}
		used[i] = true
		if answer.Held[i] {
			return nil
		}
		pair := pairs[i]
		if !private && d.index.path != "" && d.installed.Version == d.target && d.target != answer.Version && d.binding.Round > binding.Round && d.holds(pair.Key, pair.ProtectionKey) {
			return nil
		}
		return remove()
	}
}
