package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/paged"
	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

func demandVersion(v *paged.View, cluster [16]byte) (contract.DemandVersion, error) {
	root, err := store.DemandRoot(v)
	if err != nil {
		return contract.DemandVersion{}, err
	}
	raw, _ := json.Marshal(struct {
		Cluster [16]byte
		Rules   uint16
		Source  [32]byte
	}{cluster, 2, root})
	return contract.DemandVersion{Root: contract.VersionOf(raw).Digest}, nil
}

func currentDemand(v *paged.View) (contract.DemandVersion, error) {
	return demandVersion(v, v.Root().Cluster)
}

// The scratch database is private to one consumer. No SQL transaction
// here holds the replica writer or a WAL reader on its database.
const demandSchema = `
CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, state BLOB, checksum TEXT);
CREATE TABLE IF NOT EXISTS claims(key TEXT PRIMARY KEY,live INTEGER,worker INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ranges(id INTEGER PRIMARY KEY, owner INTEGER, dependency INTEGER, class TEXT, contributors INTEGER, parent INTEGER, UNIQUE(owner,dependency,class));
CREATE TABLE IF NOT EXISTS pieces(family INTEGER,piece INTEGER,PRIMARY KEY(family,piece)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shadows(family INTEGER,name TEXT,count INTEGER,PRIMARY KEY(family,name)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pages(n INTEGER PRIMARY KEY,data BLOB);
CREATE TABLE IF NOT EXISTS recipes(id TEXT PRIMARY KEY) WITHOUT ROWID;`

type demandCursor struct {
	Manifest    contract.DemandManifest
	After       paged.Key
	Phase       int
	Steps       uint64
	Family      int64
	Range       int
	Piece, Page uint64
	Last        string
	Sealed      bool
}

type demandBuild struct {
	db       *demandDB
	view     *paged.View
	filter   map[string]bool
	liveOnly bool
}

type demandDB struct {
	*sql.DB
	dir   string
	block uint64
	usage func(string) (uint64, uint64, error)
}

func openDemand(path string) (*demandDB, error) {
	return openDemandWithUsage(path, localfs.Usage)
}

func openDemandWithUsage(path string, usage func(string) (uint64, uint64, error)) (*demandDB, error) {
	db := &demandDB{dir: filepath.Dir(path), usage: usage}
	// An empty SQLite filename keeps confirmation and audit scratch private
	// and delete-on-close, including abnormal process exit.
	dsn := ""
	if path == "" {
		db.dir = demandTempDir()
	} else {
		name := filepath.ToSlash(path)
		if filepath.VolumeName(path) != "" {
			name = "/" + name
		}
		u := url.URL{Scheme: "file", Path: name}
		dsn = u.String() + "?_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)"
	}
	db.DB = quietsql.Open(dsn)
	db.SetMaxOpenConns(1)
	if err := db.init(path); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func (db *demandDB) init(path string) error {
	// Existing snapshots can be served or retired at the floor. Only a
	// writer needs a budget, including a first-time schema installation.
	var err error
	db.block, err = localfs.AllocationBlockSize(db.dir)
	if err != nil {
		return err
	}
	if db.block == 0 {
		return errors.New("demand scratch volume has a zero allocation block size")
	}
	if path != "" {
		if err := db.recoverJournal(path); err != nil {
			return err
		}
	}
	if _, err := db.Exec("PRAGMA cache_size=-2048"); err != nil {
		return err
	}
	// Recipes is the final table in both the previous and current schema.
	var ready bool
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='recipes')").Scan(&ready); err != nil {
		return err
	}
	if ready {
		return nil
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(demandSchema); err != nil {
		return err
	}
	return tx.Commit()
}

func (db *demandDB) recoverJournal(path string) error {
	// A previous worker-page build may have crashed with committed frames
	// still in its WAL. Opening SQLite can itself trigger recovery on close.
	// Check before the first connection, including space to recreate the WAL
	// index (32 KiB regions, each covering thousands of database pages).
	wal, err := os.Stat(path + "-wal")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil && wal.Size() > 0 {
		free, total, err := db.usage(db.dir)
		if err != nil {
			return err
		}
		room := free - min(free, localfs.DiskFloor(total))
		size := uint64(wal.Size())
		if room < 2*size+(32<<10)+3*db.block {
			return fmt.Errorf("demand scratch WAL recovery: %w", syscall.ENOSPC)
		}
	}
	var mode string
	if err := db.QueryRow("PRAGMA journal_mode=TRUNCATE").Scan(&mode); err != nil {
		return err
	}
	if mode != "truncate" {
		return fmt.Errorf("demand scratch journal mode %q", mode)
	}
	return nil
}

// A single private writer uses a rollback journal so each original page
// is copied at most once, even on cache spills. Refresh the available
// growth after recovery and on the same connection as the write.
func (db *demandDB) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	free, total, err := db.usage(db.dir)
	if err != nil {
		return nil, err
	}
	floor := localfs.DiskFloor(total)
	if free <= floor {
		return nil, syscall.ENOSPC
	}
	tx, err := db.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	if err := db.limit(tx, free-floor); err != nil {
		return nil, errors.Join(err, tx.Rollback())
	}
	return tx, nil
}

func (db *demandDB) limit(tx *sql.Tx, room uint64) error {
	var pages, size uint64
	if err := tx.QueryRow("SELECT page_count,page_size FROM pragma_page_count,pragma_page_size").Scan(&pages, &size); err != nil {
		return err
	}
	// Allow each journal record its page number and checksum, alignment
	// padding and a sector-sized header in case of a spill.
	sector := max(size, db.block)
	journal := sector + pages*(size+8+2*sector)
	// Round the journal and growth to allocation blocks. Account for
	// directory entries when the journal or database must be created.
	journal += 2 * db.block
	if pages == 0 {
		journal += db.block
	}
	room -= room % db.block
	if room < journal || pages == 0 && room-journal < size {
		return fmt.Errorf("demand scratch needs rollback room above disk floor: %w", syscall.ENOSPC)
	}
	// SQLite reserves page number 0xffffffff.
	growth := room - journal
	growth -= growth % db.block
	limit := min(uint64(0xfffffffe), pages+growth/size)
	if limit == 0 {
		return syscall.ENOSPC
	}
	_, err := tx.Exec(fmt.Sprintf("PRAGMA max_page_count=%d", limit))
	return err
}

func readDemandCursor(db *demandDB) (demandCursor, error) {
	var c demandCursor
	var raw []byte
	var checksum string
	err := db.QueryRow("SELECT state,checksum FROM progress WHERE id=1").Scan(&raw, &checksum)
	if errors.Is(err, sql.ErrNoRows) {
		return c, nil
	}
	if err != nil {
		return c, err
	}
	if contract.VersionOf(raw).Digest != checksum {
		return c, paged.ErrCorrupt
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return c, err
	}
	return c, nil
}

func (b *demandBuild) run(version contract.DemandVersion) (contract.DemandManifest, error) {
	c, err := readDemandCursor(b.db)
	if err != nil {
		return c.Manifest, err
	}
	if c.Manifest.Version.Root == "" {
		c.After = paged.Key{Space: paged.Demand}
		c.Manifest.Version = version
		c.Manifest.Digest = contract.DemandDigest(version)
	}
	if c.Manifest.Version != version {
		return c.Manifest, contract.ErrStale
	}
	for !c.Sealed {
		if err := b.step(&c); err != nil {
			return c.Manifest, err
		}
	}
	return c.Manifest, nil
}

func (b *demandBuild) step(c *demandCursor) error {
	tx, err := b.db.BeginTx(b.view.Context(), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if c.Phase == 2 {
		err = sealDemandPage(tx, c)
	} else {
		err = b.view.ReadStep(func(v *paged.View) error {
			step := *b
			step.view = v
			switch c.Phase {
			case 0:
				return step.source(tx, c)
			case 1:
				return step.files(tx, c)
			default:
				return paged.ErrCorrupt
			}
		})
	}
	if err != nil {
		return err
	}
	c.Steps++
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT OR REPLACE INTO progress VALUES(1,?,?)", raw, contract.VersionOf(raw).Digest); err != nil {
		return err
	}
	return tx.Commit()
}

func (b *demandBuild) claim(tx *sql.Tx, key, class string, live bool) error {
	if b.liveOnly && !live || key == "" || b.filter != nil && !b.filter[key] {
		return nil
	}
	rank := demandRank(class)
	var priority any
	if live {
		priority = rank
	}
	_, err := tx.Exec(`INSERT INTO claims VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET
 live=coalesce(min(live,excluded.live),live,excluded.live), worker=min(worker,excluded.worker)`, key, priority, rank)
	return err
}

func (b *demandBuild) source(tx *sql.Tx, c *demandCursor) error {
	r, err := b.view.Next(c.After)
	if err == io.EOF || err == nil && (r.Space != paged.Demand || r.Owner > store.DemandLatest || b.liveOnly && r.Owner != store.DemandJobs) {
		c.Phase++
		return nil
	}
	if err != nil {
		return err
	}
	c.After = r.Key
	var src store.DemandSource
	if err := readJSON(b.view, r.Key, &src); err != nil {
		return err
	}
	live := r.Owner == store.DemandJobs

	if live && (src.Manifest != 0 || src.Dependency != 0) {
		var family int64
		err = tx.QueryRow(`INSERT INTO ranges(owner,dependency,class,contributors,parent) VALUES(?,?,?,?,?)
  ON CONFLICT(owner,dependency,class) DO UPDATE SET contributors=contributors+excluded.contributors,parent=max(parent,excluded.parent) RETURNING id`,
			int64(src.Manifest), int64(src.Dependency), src.Class, src.Contributors(), src.Contributes(0)).Scan(&family)
		if err != nil {
			return err
		}
		for piece := uint64(1); piece <= 256; piece++ {
			if !src.Contributes(piece) {
				continue
			}
			if _, err = tx.Exec("INSERT OR IGNORE INTO pieces VALUES(?,?)", family, piece); err != nil {
				return err
			}
		}
	}
	// Piece arguments do not change recipe or shared-input identities.
	identity := "job/" + src.ID
	if !live {
		identity = "registered/" + src.Digest
	} else if src.Manifest != 0 {
		identity = fmt.Sprintf("spec/%d/%s", src.Manifest, src.Class)
	}
	inserted, err := tx.Exec("INSERT OR IGNORE INTO recipes VALUES(?)", identity)
	if err != nil {
		return err
	}
	if n, err := inserted.RowsAffected(); err != nil || n == 0 {
		return err
	}
	var ext *contract.Extension
	if src.Digest != "" {
		ext, err = demandExtension(b.view, src.Digest)
		if err != nil {
			return err
		}
		var writeErr error
		registrationDemand(*ext, func(key, class string) {
			if writeErr == nil {
				writeErr = b.claim(tx, key, class, false)
			}
		})
		if writeErr != nil {
			return writeErr
		}
	}
	if !live {
		return nil
	}
	j, err := loadWorkerJob(b.view, src.ID)
	if err != nil {
		return err
	}
	for _, key := range contract.InputKeys(j.Spec.Files, j.Spec.SharedInputs, j.Spec.ModelSnapshots) {
		if err := b.claim(tx, key, src.Class, true); err != nil {
			return err
		}
	}
	liveRecipes(j, ext, src.Class, func(key, class string) {
		if err == nil {
			err = b.claim(tx, key, class, true)
		}
	})
	return err
}

func liveRecipes(j *pagedJob, ext *contract.Extension, class string, claim func(string, string)) {
	if variants, err := environment.Variants(j.Spec, ext); err == nil {
		variantDemand(variants, class, claim)
	}
}

// Dependency names supersede both manifest layers. A live parent
// contributes every original name. Otherwise each piece subtracts its
// own overrides before the common range is folded once.
func (b *demandBuild) files(tx *sql.Tx, c *demandCursor) error {
	var owner, dep int64
	var count int
	var parent bool
	var class string
	err := tx.QueryRow("SELECT id,owner,dependency,class,contributors,parent FROM ranges WHERE id>=? ORDER BY id LIMIT 1", c.Family).Scan(&c.Family, &owner, &dep, &class, &count, &parent)
	if errors.Is(err, sql.ErrNoRows) {
		c.Phase++
		c.Sealed = b.filter != nil || b.liveOnly
		return nil
	}
	if err != nil {
		return err
	}
	key := paged.Key{Space: paged.Manifest, Owner: uint64(owner)}
	switch c.Range {
	case 0:
		if dep == 0 {
			c.Range++
			return nil
		}
		key = paged.Key{Space: paged.Dependency, Owner: uint64(dep)}
	case 1:
		if c.Page == 0 {
			if parent {
				r, err := b.view.Seek(paged.Key{Space: paged.LaunchFiles, Owner: key.Owner, Seq: c.Piece + 1})
				if err != nil && err != io.EOF {
					return err
				}
				if err == io.EOF || r.Space != paged.LaunchFiles || r.Owner != key.Owner || r.Seq > 256 {
					c.Range++
					return nil
				}
				c.Piece = r.Seq
			} else {
				err := tx.QueryRow("SELECT piece FROM pieces WHERE family=? AND piece>? ORDER BY piece LIMIT 1", c.Family, c.Piece).Scan(&c.Piece)
				if errors.Is(err, sql.ErrNoRows) {
					c.Range++
					return nil
				}
				if err != nil {
					return err
				}
			}
		}
		key.Seq = c.Piece
	case 2:
	default:
		return paged.ErrCorrupt
	}
	var index store.LaunchRange
	err = readJSON(b.view, store.LaunchRangeKey(key), &index)
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	inputs := index.Inputs
	last := c.Page == index.InputPages
	if !last {
		c.Page++
		if b.filter != nil && (c.Range == 2 || c.Range == 1 && parent) && !index.MayContain(c.Page, b.filter) {
			return nil
		}
		if err := readJSON(b.view, store.InputPageKey(key, c.Page), &inputs); err != nil {
			return err
		}
	}
	for _, input := range inputs {
		if c.Range == 0 || c.Range == 1 && !parent {
			n := 1
			if c.Range == 0 {
				n = count
			}
			if _, err := tx.Exec(`INSERT INTO shadows VALUES(?,?,?) ON CONFLICT(family,name) DO UPDATE SET count=count+excluded.count`, c.Family, input.Name, n); err != nil {
				return err
			}
		}
		if c.Range == 2 && (!parent || dep != 0) || c.Range == 1 && !parent && dep != 0 {
			var n int
			err := tx.QueryRow("SELECT count FROM shadows WHERE family=? AND name=?", c.Family, input.Name).Scan(&n)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if c.Range == 2 && n >= count || c.Range == 1 && n > count {
				continue
			}
		}
		if err := b.claim(tx, input.Key, class, true); err != nil {
			return err
		}
	}
	if last {
		c.Page = 0
		switch c.Range {
		case 0:
			c.Range++
		case 2:
			c.Family++
			c.Range = 0
			c.Piece = 0
		}
	}
	return nil
}

func sealDemandPage(tx *sql.Tx, c *demandCursor) error {
	after := c.Last
	rows, err := tx.Query("SELECT key,worker FROM claims WHERE key>? ORDER BY key LIMIT 256", c.Last)
	if err != nil {
		return err
	}
	defer rows.Close()
	page := contract.DemandPage{Ordinal: c.Manifest.Pages}
	size := 256
	for rows.Next() {
		var key string
		var rank int
		if err := rows.Scan(&key, &rank); err != nil {
			return err
		}
		if rank < 0 || rank >= len(demandClasses) {
			return paged.ErrCorrupt
		}
		entry := contract.DemandEntry{Key: key, Class: demandClasses[rank]}
		raw, _ := json.Marshal(entry)
		if size+len(raw)+1 > contract.DemandPageLimit {
			if len(page.Entries) == 0 {
				return paged.ErrCorrupt
			}
			break
		}
		size += len(raw) + 1
		page.Entries = append(page.Entries, entry)
		c.Last = key
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(page.Entries) == 0 {
		c.Sealed = true
		return nil
	}
	page.Checksum = page.Digest(c.Manifest.Digest)
	raw, err := json.Marshal(page)
	if err != nil || len(raw) > contract.DemandPageLimit {
		return paged.ErrCorrupt
	}
	// Only the full worker projection enters the sealing phase. Reuse
	// its claim pages as we publish each ordered range. A rollback restores
	// both the claims and the cursor for replay.
	if _, err := tx.Exec("DELETE FROM claims WHERE key>? AND key<=?", after, c.Last); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO pages VALUES(?,?)", page.Ordinal, raw); err != nil {
		return err
	}
	c.Manifest.Digest = page.Checksum
	c.Manifest.Pages++
	c.Manifest.Bytes += int64(len(raw))
	return nil
}

// demandReader obtains a current-read barrier for each page and confirmation.
// A returned member serves under its terminal seal's generation; a quorum
// has none. A binding must name the generation that issued it.
type demandReader struct {
	clock                    contract.Clock
	data                     *paged.Store
	dir, cluster, generation string
	mu                       sync.Mutex
	target                   contract.DemandVersion
	expires                  time.Time
	barrier                  func(context.Context) (uint64, uint64, error)
}

func (d *demandReader) fetch(ctx context.Context, version contract.DemandVersion, n int64) (contract.DemandReply, error) {
	var reply contract.DemandReply
	index, term, err := d.barrier(ctx)
	if err != nil {
		return reply, err
	}
	if !d.mu.TryLock() {
		return contract.DemandReply{Pending: true}, nil
	}
	defer d.mu.Unlock()
	if n < 0 || version.Root == "" {
		return reply, contract.ErrStale
	}
	err = d.data.Read(ctx, func(v *paged.View) error {
		if v.Root().Index < index || v.Root().Term != term {
			return contract.ErrStale
		}
		current, err := currentDemand(v)
		if err != nil {
			return err
		}
		active := d.clock.Now().Before(d.expires)
		if version != current && (!active || version != d.target) {
			return contract.ErrStale
		}
		if version != d.target && active {
			reply.Pending = true
			return nil
		}
		path := filepath.Join(d.dir, "demand.db")
		db, err := openDemand(path)
		if err != nil {
			return err
		}
		defer db.Close()
		cursor, err := readDemandCursor(db)
		if err != nil && !errors.Is(err, paged.ErrCorrupt) {
			return err
		}
		if err != nil || cursor.Manifest.Version.Root != "" && cursor.Manifest.Version != version {
			if version != current {
				return contract.ErrStale
			}
			if err := db.Close(); err != nil {
				return err
			}
			if err := os.Remove(path); err != nil {
				return err
			}
			db, err = openDemand(path)
			if err != nil {
				return err
			}
			defer db.Close()
		}
		if !active {
			d.target = version
			d.expires, _ = v.Context().Deadline()
		}
		if version != current && !cursor.Sealed {
			return contract.ErrStale
		}
		build := demandBuild{db: db, view: v}
		manifest, err := build.run(version)
		if err != nil {
			d.expires = time.Time{}
			return err
		}
		if d.data.Current().Term != term || !d.clock.Now().Before(d.expires) {
			return contract.ErrStale
		}
		reply.Manifest = manifest
		if manifest.Pages == 0 && n == 0 {
			d.expires = time.Time{}
			return nil
		}
		if n >= manifest.Pages {
			return contract.ErrStale
		}
		var raw []byte
		if err := db.QueryRowContext(v.Context(), "SELECT data FROM pages WHERE n=?", n).Scan(&raw); err != nil {
			return err
		}
		if len(raw) > contract.DemandPageLimit {
			return paged.ErrCorrupt
		}
		if err := json.Unmarshal(raw, &reply.Page); err != nil {
			return err
		}
		if n+1 == manifest.Pages {
			d.expires = time.Time{}
		}
		return nil
	})
	return reply, err
}

func (d *demandReader) confirm(ctx context.Context, req contract.DemandRequest) (contract.DemandAnswer, error) {
	var answer contract.DemandAnswer
	binding := req.Binding
	if binding.Replayed || binding.Cluster != d.cluster || req.ID == "" || len(req.ID) > 64 || len(req.Keys) == 0 || len(req.Keys) > contract.DemandBatch {
		return answer, contract.ErrStale
	}
	filter := map[string]bool{}
	for _, pair := range req.Keys {
		if pair.Key == "" || len(pair.Key)+len(pair.ProtectionKey) > 1024 {
			return answer, contract.ErrStale
		}
		filter[pair.Key] = true
		if pair.ProtectionKey != "" {
			filter[pair.ProtectionKey] = true
		}
	}
	index, term, err := d.barrier(ctx)
	if err != nil {
		return answer, err
	}
	err = d.data.Read(ctx, func(v *paged.View) error {
		if v.Root().Index < index || v.Root().Term != term || binding.Term != term {
			return contract.ErrStale
		}
		var receipt decisionReceipt
		if err := readJSON(v, workerKey(workerReceipt, checkinPrefix+binding.Machine), &receipt); err != nil {
			return err
		}
		r := receipt.Round
		if binding.Generation != d.generation || r == nil || r.Machine != binding.Machine || r.Session != binding.Session || r.Ledger != binding.Ledger || r.Round != binding.Round {
			return contract.ErrStale
		}
		var machine store.Machine
		ok, err := readWorkerRow(v, store.Machines, binding.Machine, &machine)
		if err != nil {
			return err
		}
		if !ok || machine.Session != binding.Session || machine.Ledger != binding.Ledger || !machine.Inventory.RetainsData(machine.InteractiveReserveGB) {
			return contract.ErrStale
		}
		version, err := currentDemand(v)
		if err != nil {
			return err
		}
		db, err := openDemand("")
		if err != nil {
			return err
		}
		defer db.Close()
		build := demandBuild{db: db, view: v, filter: filter}
		if _, err := build.run(version); err != nil {
			return err
		}
		answer = contract.DemandAnswer{ID: req.ID, Index: v.Root().Index, Version: version}
		for _, pair := range req.Keys {
			var held bool
			if err := db.QueryRowContext(v.Context(), "SELECT EXISTS(SELECT 1 FROM claims WHERE key IN (?,?))", pair.Key, pair.ProtectionKey).Scan(&held); err != nil {
				return err
			}
			answer.Held = append(answer.Held, held)
		}
		if d.data.Current().Term != term {
			return contract.ErrStale
		}
		answer.Digest = answer.Checksum(req)
		return nil
	})
	return answer, err
}

func demandExtension(v *paged.View, digest string) (*contract.Extension, error) {
	key, err := store.WorkerExtension(v, digest)
	if err != nil {
		return nil, err
	}
	ext := new(contract.Extension)
	if err := readWorkerJSON(v, key, ext); err != nil {
		return nil, err
	}
	if ext.Digest != digest {
		return nil, paged.ErrCorrupt
	}
	return ext, nil
}
