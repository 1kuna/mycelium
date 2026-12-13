package worker

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"time"

	_ "modernc.org/sqlite"
	"mycelium/v7/contract"
)

type demandState struct {
	mu        sync.Mutex
	db        *sql.DB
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
	if d.db != nil {
		d.db.Close()
		d.db = nil
	}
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

func (w *worker) demandNeeded(key string) bool {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.current || d.db == nil || !w.clock.Now().Before(d.expires) || d.target.Next != 0 && w.clock.Now().UnixNano() >= d.target.Next {
		return false
	}
	return d.holds(key, "")
}

func (d *demandState) holds(key, protection string) bool {
	var held bool
	err := d.db.QueryRow("SELECT EXISTS(SELECT 1 FROM installed WHERE key IN (?,?))", key, protection).Scan(&held)
	return err != nil || held
}

const downloadSchema = `
CREATE TABLE IF NOT EXISTS installed(key TEXT PRIMARY KEY,class TEXT) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS incoming(key TEXT PRIMARY KEY,class TEXT,page INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY,raw BLOB);`

func (w *worker) demandDB() (*sql.DB, error) {
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.db != nil {
		return d.db, nil
	}
	path := filepath.Join(w.cfg.Node.StateRoot, "demand.db")
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", u.String()+"?_pragma=journal_mode(WAL)&_pragma=cache_size(-1024)&_pragma=synchronous(FULL)&_pragma=max_page_count(32768)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	if _, err := db.Exec(downloadSchema); err != nil {
		db.Close()
		return nil, err
	}
	d.db = db
	return db, nil
}

func (w *worker) downloadDemand(ctx context.Context, version contract.DemandVersion) error {
	db, err := w.demandDB()
	if err != nil {
		return err
	}
	var c downloadCursor
	var raw []byte
	err = db.QueryRowContext(ctx, "SELECT raw FROM cursor WHERE id=1").Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if len(raw) > 0 {
		if json.Unmarshal(raw, &c) != nil || c.Manifest.Version != version || verifyPrefix(ctx, db, c) != nil {
			c = downloadCursor{}
		}
	}
	for {
		reply, err := w.cfg.FetchDemand(ctx, version, c.Page)
		if err != nil {
			return err
		}
		if reply.Pending {
			return contract.ErrStale
		}
		if err := w.acceptPage(ctx, db, &c, version, reply); err != nil {
			return err
		}
		if c.Page == c.Manifest.Pages {
			return nil
		}
	}
}

// A durable cursor is only a hint after a restart. Recompute its chain
// from the private index before requesting a suffix from the leader.
func verifyPrefix(ctx context.Context, db *sql.DB, c downloadCursor) error {
	if c.Page <= 0 || c.Page >= c.Manifest.Pages {
		return contract.ErrStale
	}
	rows, err := db.QueryContext(ctx, "SELECT key,class,page FROM incoming ORDER BY key")
	if err != nil {
		return err
	}
	defer rows.Close()
	digest := contract.DemandDigest(c.Manifest.Version)
	var last string
	var size int64
	var page contract.DemandPage
	finish := func() error {
		if len(page.Entries) == 0 {
			return contract.ErrStale
		}
		page.Checksum = page.Digest(digest)
		raw, err := json.Marshal(page)
		if err != nil || len(raw) > contract.DemandPageLimit {
			return contract.ErrStale
		}
		size += int64(len(raw))
		digest = page.Checksum
		page = contract.DemandPage{Ordinal: page.Ordinal + 1}
		return nil
	}
	for rows.Next() {
		var entry contract.DemandEntry
		var ordinal int64
		if err := rows.Scan(&entry.Key, &entry.Class, &ordinal); err != nil {
			return err
		}
		if ordinal != page.Ordinal {
			if err := finish(); err != nil {
				return err
			}
		}
		if ordinal != page.Ordinal || entry.Key <= last || len(page.Entries) >= 2048 {
			return contract.ErrStale
		}
		page.Entries = append(page.Entries, entry)
		last = entry.Key
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := finish(); err != nil {
		return err
	}
	if digest != c.Digest || last != c.Last || size != c.Bytes || page.Ordinal != c.Page {
		return contract.ErrStale
	}
	return nil
}

func (w *worker) acceptPage(ctx context.Context, db *sql.DB, c *downloadCursor, version contract.DemandVersion, r contract.DemandReply) error {
	m := r.Manifest
	if m.Version != version || m.Pages < 0 || m.Bytes < 0 || m.Bytes > 128<<20 || m.Pages > m.Bytes || m.Pages == 0 && r.Page != nil {
		return contract.ErrStale
	}
	first := c.Page == 0
	if first {
		*c = downloadCursor{Manifest: m, Digest: contract.DemandDigest(version)}
	} else if m != c.Manifest {
		return contract.ErrStale
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if first {
		if _, err := tx.Exec("DELETE FROM incoming; DELETE FROM cursor"); err != nil {
			return err
		}
	}
	if m.Pages != 0 {
		p := r.Page
		if p == nil || p.Ordinal != c.Page || c.Page >= m.Pages || len(p.Entries) == 0 || len(p.Entries) > 2048 {
			return contract.ErrStale
		}
		raw, err := json.Marshal(p)
		if err != nil || len(raw) > contract.DemandPageLimit || p.Checksum != p.Digest(c.Digest) {
			return contract.ErrStale
		}
		for _, entry := range p.Entries {
			if entry.Key <= c.Last {
				return contract.ErrStale
			}
			if !slices.Contains(contract.JobClasses(), entry.Class) {
				return contract.ErrStale
			}
			if _, err := tx.Exec("INSERT INTO incoming VALUES(?,?,?)", entry.Key, entry.Class, p.Ordinal); err != nil {
				return err
			}
			c.Last = entry.Key
		}
		c.Page++
		c.Bytes += int64(len(raw))
		c.Digest = p.Checksum
	}
	if c.Bytes > m.Bytes {
		return contract.ErrStale
	}
	if c.Page < m.Pages {
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT OR REPLACE INTO cursor VALUES(1,?)", raw); err != nil {
			return err
		}
		return tx.Commit()
	}
	if c.Bytes != m.Bytes || c.Digest != m.Digest {
		return contract.ErrStale
	}
	d := &w.demand
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, err := tx.Exec("DROP TABLE installed; ALTER TABLE incoming RENAME TO installed; DELETE FROM cursor;" + downloadSchema); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	d.installed = m.DemandProof
	d.current = false
	return nil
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
		if !private && d.db != nil && d.installed.Version == d.target && d.target != answer.Version && d.binding.Round > binding.Round && d.holds(pair.Key, pair.ProtectionKey) {
			return nil
		}
		return remove()
	}
}
