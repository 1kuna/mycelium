package worker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func demandFixture(t *testing.T, n int) (contract.DemandManifest, []contract.DemandPage) {
	t.Helper()
	var m contract.DemandManifest
	m.Version.Root = "v1"
	m.Digest = contract.DemandDigest(m.Version)
	var pages []contract.DemandPage
	for i := range n {
		p := contract.DemandPage{Ordinal: int64(i), Entries: []contract.DemandEntry{{Key: fmt.Sprintf("file/%05d", i), Class: contract.JobClasses()[i%len(contract.JobClasses())]}}}
		p.Checksum = p.Digest(m.Digest)
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		m.Digest = p.Checksum
		m.Bytes += int64(len(raw))
		m.Pages++
		pages = append(pages, p)
	}
	return m, pages
}

func TestDemandDownloadStartsLargeManifest(t *testing.T) {
	dir := t.TempDir()
	m, pages := demandFixture(t, 2)
	// The remaining pages are fetched lazily. The first page is identical
	// to a small manifest and the full size fits the declared page count.
	m.Bytes = 128<<20 + 1
	m.Pages = m.Bytes/int64(contract.DemandPageLimit) + 2
	next := int64(0)
	w := &worker{cfg: Config{Node: contract.NodeConfig{StateRoot: dir}, FetchDemand: func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
		if n != next {
			t.Fatalf("requested page %d, want %d", n, next)
		}
		if n == int64(len(pages)) {
			return contract.DemandReply{}, context.Canceled
		}
		next++
		return contract.DemandReply{Manifest: m, Page: &pages[n]}, nil
	}}}
	defer w.closeDemand()
	if err := w.downloadDemand(t.Context(), m.Version); !errors.Is(err, context.Canceled) || w.demandProof() != nil {
		t.Fatalf("large manifest did not continue by verified pages: %v", err)
	}
}

func TestDemandDownload(t *testing.T) {
	dir := t.TempDir()
	m, pages := demandFixture(t, 3)
	w := &worker{cfg: Config{Node: contract.NodeConfig{StateRoot: dir}}}
	w.cfg.FetchDemand = func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
		if n == 1 {
			return contract.DemandReply{}, context.Canceled
		}
		return contract.DemandReply{Manifest: m, Page: &pages[n]}, nil
	}
	if err := w.downloadDemand(t.Context(), m.Version); !errors.Is(err, context.Canceled) || w.demandProof() != nil {
		t.Fatal("partial installation", err)
	}
	w.closeDemand()
	w = &worker{cfg: Config{Node: contract.NodeConfig{StateRoot: dir}}, clock: contract.SystemClock{}}
	defer w.closeDemand()
	for _, fault := range []string{"order", "checksum", "binding", "length", "none"} {
		w.cfg.FetchDemand = func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
			if n == 0 {
				t.Fatal("lost durable cursor")
			}
			p := pages[n]
			reply := contract.DemandReply{Manifest: m, Page: &p}
			switch fault {
			case "order":
				p = pages[0]
			case "checksum":
				p.Checksum = "corrupt"
			case "binding":
				reply.Manifest.Version.Root = "other"
			case "length":
				reply.Manifest.Bytes++
			}
			return reply, nil
		}
		err := w.downloadDemand(t.Context(), m.Version)
		if fault != "none" {
			if err == nil || w.demandProof() != nil {
				t.Fatalf("accepted %s", fault)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if w.demandNeeded("file/00000") {
		t.Fatal("accepted without round echo")
	}
	w.acceptDemand(contract.Checkin{Demand: w.demandProof()}, contract.CheckinReply{Binding: &contract.CheckinBinding{Round: 1}, Demand: &m.Version, Period: time.Second}, false)
	if !w.demandNeeded("file/00000") || !w.demandNeeded("file/00002") || w.demandNeeded("absent") {
		t.Fatal("wrong installed keys")
	}
}

func TestDemandReplacementPressure(t *testing.T) {
	root := t.TempDir()
	sweep := files.NewSweeper(1 << 30)
	loan := sweep.(interface{ Lend(uint64) })
	cfg := Config{Sweeper: sweep, Node: contract.NodeConfig{StateRoot: root}}
	w := &worker{cfg: cfg}
	m, pages := demandFixture(t, 1)
	w.cfg.FetchDemand = func(context.Context, contract.DemandVersion, int64) (contract.DemandReply, error) {
		return contract.DemandReply{Manifest: m, Page: &pages[0]}, nil
	}
	if err := w.downloadDemand(t.Context(), m.Version); err != nil {
		t.Fatal(err)
	}
	old := m.DemandProof
	m, pages = demandFixture(t, 3)
	m.Version.Root = "replacement"
	m.Digest = contract.DemandDigest(m.Version)
	for i := range pages {
		pages[i].Checksum = pages[i].Digest(m.Digest)
		m.Digest = pages[i].Checksum
	}
	w.cfg.FetchDemand = func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
		if n == 1 {
			loan.Lend(1)
		}
		return contract.DemandReply{Manifest: m, Page: &pages[n]}, nil
	}
	if err := w.downloadDemand(t.Context(), m.Version); !errors.Is(err, files.ErrNoRoom) {
		t.Fatal(err)
	}
	if proof := w.demandProof(); proof == nil || *proof != old || !w.demand.holds("file/00000", "") || w.demand.holds("file/00001", "") {
		t.Fatal("failed replacement changed prior installation")
	}
	w.closeDemand()
	f, err := os.OpenFile(filepath.Join(root, "demand.next"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString("interrupted record")
	if err := errors.Join(err, f.Close()); err != nil {
		t.Fatal(err)
	}
	// The previous process may have been an older SQLite worker. Its
	// derived index cannot consume the loan needed to finish the new one.
	for _, name := range []string{"demand.db", "demand.db-wal", "demand.db-shm"} {
		if err := os.WriteFile(filepath.Join(root, name), make([]byte, 1<<20), 0600); err != nil {
			t.Fatal(err)
		}
	}
	loan.Lend(1 << 20)
	w = &worker{cfg: cfg}
	w.startDemand()
	for _, name := range retiredDemandFiles {
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatal(name, err)
		}
	}
	defer w.closeDemand()
	next := int64(1)
	w.cfg.FetchDemand = func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
		if n != next {
			t.Fatalf("requested %d, want %d", n, next)
		}
		next++
		return contract.DemandReply{Manifest: m, Page: &pages[n]}, nil
	}
	if err := w.downloadDemand(t.Context(), m.Version); err != nil {
		t.Fatal(err)
	}
	if proof := w.demandProof(); proof == nil || *proof != m.DemandProof || !w.demand.holds("absent", "file/00002") {
		t.Fatal("incomplete replacement")
	}
}

type demandShelf struct{ entries []contract.CacheEntry }

func (s *demandShelf) Entries() []contract.CacheEntry { return slices.Clone(s.entries) }
func (s *demandShelf) Remove(_ context.Context, key string) error {
	s.entries = slices.DeleteFunc(s.entries, func(e contract.CacheEntry) bool { return e.Key == key })
	return nil
}

func TestDemandChurn(t *testing.T) {
	dir := t.TempDir()
	shelf := new(demandShelf)
	for i := range 2*contract.DemandBatch + 1 {
		entry := contract.CacheEntry{Key: fmt.Sprintf("file/%05d", i), Volume: dir}
		if i == 0 {
			entry.ProtectionKey = "registered"
		}
		shelf.entries = append(shelf.entries, entry)
	}
	sweep := files.NewSweeper(0)
	sweep.Register(shelf)
	w := &worker{clock: contract.SystemClock{}, ctx: t.Context(), cfg: Config{Node: contract.NodeConfig{StateRoot: dir}}}
	defer w.closeDemand()
	// Keep the generation which still protects the last entry in flight.
	// Each candidate batch advances a page between two newer inventories.
	manifest, pages := demandFixture(t, len(shelf.entries))
	requested := make(chan int64, 1)
	release := make(chan struct{})
	w.cfg.FetchDemand = func(ctx context.Context, version contract.DemandVersion, n int64) (contract.DemandReply, error) {
		if version != manifest.Version {
			return contract.DemandReply{}, contract.ErrStale
		}
		requested <- n
		select {
		case <-ctx.Done():
			return contract.DemandReply{}, ctx.Err()
		case <-release:
			return contract.DemandReply{Manifest: manifest, Page: &pages[n]}, nil
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	w.ctx = ctx
	defer func() { cancel(); w.wg.Wait() }()

	sweep.(contract.GuardedSweeper).SetEvictionGuard(w.guardEviction)
	var round uint64
	advance := func() {
		round++
		version := contract.DemandVersion{Root: fmt.Sprintf("v%d", round)}
		binding := contract.CheckinBinding{Cluster: "test", Term: 1, Session: "session", Ledger: "ledger", Machine: "worker", Round: round}
		w.acceptDemand(contract.Checkin{}, contract.CheckinReply{Binding: &binding, Demand: &version, Period: time.Second}, false)
	}
	advance()
	if n := <-requested; n != 0 {
		t.Fatal(n)
	}
	var next int64
	released := "file/00064"
	drop := true
	w.cfg.ConfirmDemand = func(_ context.Context, r contract.DemandRequest) (contract.DemandAnswer, error) {
		if r.Binding.Round != round || len(r.Keys) > contract.DemandBatch {
			t.Fatal("invalid request")
		}
		advance()
		release <- struct{}{}
		next++
		if n := <-requested; n != next {
			t.Fatal(n)
		}
		answer := contract.DemandAnswer{ID: r.ID, Index: round, Version: w.demand.target}
		for _, p := range r.Keys {
			if p.Key == released && drop {
				return contract.DemandAnswer{}, context.Canceled
			}
			answer.Held = append(answer.Held, p.ProtectionKey == "registered" || p.Key != released && p.Key != "file/00000")
		}
		answer.Digest = answer.Checksum(r)
		advance()
		return answer, nil
	}
	if err := sweep.Trim(t.Context(), dir, true); err != nil || len(shelf.entries) != 65 {
		t.Fatal("lost confirmation removed data", err)
	}
	drop = false
	if err := sweep.Trim(t.Context(), dir, true); err != nil || len(shelf.entries) != 64 || shelf.entries[63].Key == released || shelf.entries[0].ProtectionKey != "registered" {
		t.Fatal("failed one fair pass", err)
	}
	if next != 6 || w.demandProof() != nil {
		t.Fatal("expected one incomplete download during two fair passes")
	}
	w.invalidateDemand()
	if w.guardEviction(t.Context(), []contract.DemandPair{{Key: released}}) != nil {
		t.Fatal("authorized after contact loss")
	}
}

func TestDemandPermit(t *testing.T) {
	w := &worker{clock: contract.SystemClock{}}
	pairs := []contract.DemandPair{{Key: "a", ProtectionKey: "recipe"}}
	binding := contract.CheckinBinding{Cluster: "cluster", Term: 1, Machine: "worker", Session: "session", Ledger: "ledger", Round: 1}
	version := contract.DemandVersion{Root: "one"}
	accept := func() {
		w.acceptDemand(contract.Checkin{}, contract.CheckinReply{Binding: &binding, Demand: &version, Period: time.Minute}, false)
	}
	accept()
	var cached contract.DemandAnswer
	w.cfg.ConfirmDemand = func(_ context.Context, req contract.DemandRequest) (contract.DemandAnswer, error) {
		if cached.ID == "" {
			cached = contract.DemandAnswer{ID: req.ID, Index: 2, Version: version, Held: []bool{false}}
			cached.Digest = cached.Checksum(req)
		}
		return cached, nil
	}
	permit := w.guardEviction(t.Context(), pairs)
	if permit == nil {
		t.Fatal("valid confirmation rejected")
	}
	var removed int
	remove := func() error { removed++; return nil }
	for range 2 {
		if err := permit(0, remove); err != nil {
			t.Fatal(err)
		}
	}
	if removed != 1 || w.guardEviction(t.Context(), pairs) != nil {
		t.Fatal("confirmation replay")
	}
	cached = contract.DemandAnswer{}
	permit = w.guardEviction(t.Context(), pairs)
	binding.Term++
	accept()
	if err := permit(0, remove); err != nil || removed != 1 {
		t.Fatal("permit survived election", err)
	}
	cached = contract.DemandAnswer{}
	permit = w.guardEviction(t.Context(), pairs)
	w.invalidateDemand()
	if err := permit(0, remove); err != nil || removed != 1 {
		t.Fatal("permit survived contact loss", err)
	}
}

func TestDemandInstallEnvelope(t *testing.T) {
	const perPage = 256
	const count = 7 * 4096
	var m contract.DemandManifest
	m.Version.Root = "large"
	m.Digest = contract.DemandDigest(m.Version)
	classes := contract.JobClasses()
	entry := func(i int) contract.DemandEntry {
		return contract.DemandEntry{Key: fmt.Sprintf("files/%064x", i), Class: classes[i%len(classes)]}
	}
	page := func(n int64, prior string) contract.DemandPage {
		p := contract.DemandPage{Ordinal: n}
		for i := range perPage {
			p.Entries = append(p.Entries, entry(int(n)*perPage+i))
		}
		p.Checksum = p.Digest(prior)
		return p
	}
	for range count / perPage {
		p := page(m.Pages, m.Digest)
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		m.Pages++
		m.Bytes += int64(len(raw))
		m.Digest = p.Checksum
	}
	w := &worker{clock: contract.SystemClock{}, cfg: Config{Node: contract.NodeConfig{StateRoot: t.TempDir()}}}
	defer w.closeDemand()
	prior := contract.DemandDigest(m.Version)
	w.cfg.FetchDemand = func(_ context.Context, _ contract.DemandVersion, n int64) (contract.DemandReply, error) {
		p := page(n, prior)
		prior = p.Checksum
		return contract.DemandReply{Manifest: m, Page: &p}, nil
	}
	if err := w.downloadDemand(t.Context(), m.Version); err != nil {
		t.Fatal(err)
	}
	proof := w.demandProof()
	if proof == nil || *proof != m.DemandProof {
		t.Fatal("bad installation")
	}
	idx := w.demand.index
	f, err := os.Open(idx.path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Seek(idx.start, 0); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReaderSize(f, demandLine)
	n := 0
	for i := int64(0); i < m.Pages; i++ {
		var p contract.DemandPage
		if _, err := readFrame(reader, &p); err != nil || p.Ordinal != i {
			t.Fatal(i, err)
		}
		for _, got := range p.Entries {
			if got != entry(n) {
				t.Fatalf("entry %d: %v", n, got)
			}
			n++
		}
	}
	if n != count {
		t.Fatal(n)
	}
	for i := 0; i < count; i += perPage {
		if !idx.contains(f, entry(i).Key) || idx.contains(f, entry(i).Key+"!") {
			t.Fatal(i)
		}
	}

}

func (w *worker) demandNeeded(key string) bool {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.current || d.index.path == "" || !w.clock.Now().Before(d.expires) || d.target.Next != 0 && w.clock.Now().UnixNano() >= d.target.Next {
		return false
	}
	return d.holds(key, "")
}
