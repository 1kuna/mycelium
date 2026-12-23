package paged

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/quietsql"
)

// Replace builds a fresh index from a verified seed. Reuse the object
// store so old pins and interrupted conversion can coexist with staging.
func (s *Store) Replace(ctx context.Context, base Root, next Position, fn func(*Batch) error) error {
	return s.stage(ctx, base, next, nil, false, func(b *Batch) error {
		return b.writeBatches(PageSize, fn)
	})
}

func (b *Batch) writeBatches(unit int64, fn func(*Batch) error) error {
	b.batchUnit = unit
	if err := b.flushSeed(); err != nil {
		return err
	}
	defer func() {
		if b.seed != nil {
			b.seed.Rollback()
		}
	}()
	if err := fn(b); err != nil {
		return err
	}
	if b.err != nil {
		return b.err
	}
	return b.commitSeed()
}

func (b *Batch) commitSeed() error {
	if err := b.seed.Commit(); err != nil {
		return err
	}
	if observe := b.store.SeedCheckpoint; observe != nil {
		observe()
	}
	return nil
}

// Seed conversion and snapshot install write unpublished generations. A
// durable transaction groups objects, payload pages, digests and references.
func (b *Batch) flushSeed() error {
	if b.seed != nil {
		if err := b.commitSeed(); err != nil {
			return err
		}
	}
	var err error
	b.seed, err = b.store.db.BeginTx(b.ctx, nil)
	b.remaining = StepPages * PageSize / b.batchUnit
	return err
}

func (b *Batch) reserveBatch(size int64) error {
	if b.seed == nil {
		return nil
	}
	unit := b.batchUnit
	if unit == 0 {
		// An atomic catch-up uses its caller's transaction throughout.
		return nil
	}
	units := 1 + max(0, size-1)/unit
	if b.remaining < units && b.remaining != StepPages*PageSize/unit {
		if err := b.flushSeed(); err != nil {
			return b.fail(err)
		}
	}
	b.remaining -= units
	return nil
}

// View is local to the batch and observes its earlier edits.
func (b *Batch) View() *View {
	meter, _ := b.ctx.Value(readMeterKey{}).(*ReadMeter)
	v := &View{step: b.step, store: b.store, ctx: b.ctx, gen: generation{id: b.id}, meter: meter}
	if b.seed != nil {
		v.seed = b
	}
	return v
}

// Seek is inclusive, including the minimum signed rowid in an index.
func (v *View) Seek(key Key) (Record, error) {
	if v.gen.id < 0 {
		r, _, err := (directory{v.ctx, v.sql(), v.gen.id, primary}).record(key, false, false)
		return v.meterRecord(r, err)
	}
	row := v.sql().QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
		WHERE gen=? AND k>=? ORDER BY k LIMIT 1`, v.gen.id, key.bytes())
	r, _, err := scan(row)
	return v.meterRecord(r, err)
}

// Predecessor includes equality and never walks the expiry backlog.
func (v *View) Predecessor(key Key) (Record, error) {
	if v.gen.id < 0 {
		r, _, err := (directory{v.ctx, v.sql(), v.gen.id, primary}).record(key, false, true)
		return v.meterRecord(r, err)
	}
	row := v.sql().QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
 WHERE gen=? AND k<=? ORDER BY k DESC LIMIT 1`, v.gen.id, key.bytes())
	r, _, err := scan(row)
	return v.meterRecord(r, err)
}

// Last finds the greatest rowid in a table without walking earlier rows.
func (v *View) Last(space Space, owner uint64) (Record, error) {
	first := Key{Space: space, Owner: owner}
	last := Key{Space: space, Owner: owner, Seq: ^uint64(0), Ordinal: ^uint64(0)}
	r, err := v.Predecessor(last)
	if err == nil && r.Key.less(first) {
		return Record{}, io.EOF
	}
	return r, err
}

// Freeze excludes publication through the seal transaction. Recheck the
// actual projection file and directory again at the pin retirement point.
func (s *Store) Freeze(ctx context.Context, fn func(*View, func() error) error) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	ctx = uninterrupted(ctx)
	return s.Read(ctx, func(v *View) error {
		check := func() error {
			if err := v.ctx.Err(); err != nil {
				return err
			}
			return s.CheckCustody()
		}
		if err := check(); err != nil {
			return err
		}
		return fn(v, check)
	})
}

// CheckCustody checks the paths our process lock and SQLite handles were
// opened against. Call it before publishing an external image of a pin.
func (s *Store) CheckCustody() error {
	dir := filepath.Dir(s.lock.Name())
	current, err := os.Stat(dir)
	if err != nil || !os.SameFile(current, s.dir) {
		return errors.Join(ErrBase, err)
	}
	file, err := os.Lstat(filepath.Join(dir, "projection.db"))
	if err != nil || !os.SameFile(file, s.file) {
		return errors.Join(ErrBase, err)
	}
	return nil
}

// Verify recomputes the logical root and checks the bytes behind every
// reference. This includes secondary indexes and retained piece outputs.
func (v *View) Verify() error {
	if v.step != nil {
		return ErrBase
	}
	g := generation{id: v.gen.id, Root: Root{Cluster: v.gen.Cluster, Version: v.gen.Version, Position: v.gen.Position}}
	if err := v.store.measure(v.ctx, v.sql(), &g); err != nil {
		return err
	}
	if g.Root != v.Root() {
		return ErrCorrupt
	}
	var cursor Key
	for {
		r, object, err := nextRecord(v.ctx, v.sql(), v.gen.id, cursor)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		first, err := firstKey(v.ctx, v.sql(), v.gen.id, object)
		if err != nil {
			return err
		}
		if first == r.Key {
			if err := v.Copy(r.Key, io.Discard); err != nil {
				return err
			}
		}
		cursor = r.Key
	}
}

// BindWriter records the externally verified terminal root once. The
// binding is local and never travels to another member in a snapshot.
func (s *Store) BindWriter(ctx context.Context, expected Root) error {
	return s.bindWriter(ctx, expected, expected, true)
}

// RetireWriter transfers the original application in place after a quorum
// signed its exact applied root. Unlike an export there was no copy to
// verify. The role marker prevents this projection from voting again.
func (s *Store) RetireWriter(ctx context.Context, expected Root) error {
	return s.bindWriter(ctx, expected, expected, false)
}

func (s *Store) bindWriter(ctx context.Context, expected, seal Root, verifyCopy bool) error {
	return s.Freeze(ctx, func(v *View, check func() error) error {
		if expected != v.Root() || expected.Index == 0 {
			return ErrBase
		}
		if verifyCopy {
			if err := v.Verify(); err != nil {
				return err
			}
		}
		if err := check(); err != nil {
			return err
		}
		custody, err := writerCustody(filepath.Dir(s.lock.Name()), s.file)
		if err != nil {
			return err
		}
		raw, _ := binary.Append(nil, binary.BigEndian, seal)
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec("CREATE TABLE writer(id INTEGER PRIMARY KEY CHECK(id=1), root BLOB NOT NULL, custody TEXT NOT NULL)"); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO writer VALUES(1,?,?)", raw, custody); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func writerCustody(dir string, info os.FileInfo) (string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	return memberfs.Custody(root, "projection", "projection.db", info)
}

// Check the stored seal and physical custody read-only before a writable
// SQLite connection can checkpoint an alias's WAL into the original.
func checkRole(dir string, dsn url.URL, info os.FileInfo, seal *Root) error {
	if !info.Mode().IsRegular() {
		return ErrBase
	}
	dsn.RawQuery = "mode=ro&_pragma=query_only(1)"
	db := quietsql.Open(dsn.String())
	defer db.Close()
	var writer bool
	if err := db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='writer')").Scan(&writer); err != nil {
		return err
	}
	if writer != (seal != nil) {
		return ErrBase
	}
	if !writer {
		return nil
	}
	custody, err := writerCustody(dir, info)
	if err != nil {
		return err
	}
	raw, _ := binary.Append(nil, binary.BigEndian, *seal)
	var ok bool
	if err := db.QueryRow("SELECT root=? AND custody=? FROM writer WHERE id=1", raw, custody).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrBase
	}
	return nil
}

func OpenWriter(dir string, limits Limits, seal Root) (*Store, error) {
	if seal.Index == 0 || seal.Version != Format {
		return nil, ErrBase
	}
	s, err := openStore(dir, seal.Cluster, limits, &seal, false)
	if err != nil {
		return nil, err
	}
	if !s.Current().FollowsWriterSeal(seal) {
		return nil, errors.Join(ErrBase, s.Close())
	}
	return s, nil
}

// EndWriter closes this projection to every queue binary, older releases
// included, and records the queue that continues it. Its records stay
// readable. It refuses if anything was committed after the root at.
func (s *Store) EndWriter(ctx context.Context, at Root, next string) error {
	return s.Freeze(ctx, func(v *View, check func() error) error {
		if v.Root() != at {
			return ErrBase
		}
		if err := check(); err != nil {
			return err
		}
		done, err := s.db.ExecContext(ctx, "UPDATE writer SET custody=? WHERE id=1", endedWriter+next)
		if err != nil {
			return err
		}
		if n, err := done.RowsAffected(); err != nil || n != 1 || next == "" {
			return errors.Join(ErrBase, err)
		}
		return nil
	})
}

const endedWriter = "ended:" // never the custody of a file

// WriterEnded names the queue that continues an ended projection, or
// nothing while it can still be served.
func WriterEnded(dir string) (string, error) {
	path, err := filepath.Abs(filepath.Join(dir, "projection.db"))
	if err != nil {
		return "", err
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_pragma=query_only(1)"}
	db := quietsql.Open(dsn.String())
	defer db.Close()
	var custody string
	if err := db.QueryRow("SELECT custody FROM writer WHERE id=1").Scan(&custody); err != nil {
		return "", err
	}
	next, ended := strings.CutPrefix(custody, endedWriter)
	if !ended {
		return "", nil
	}
	return next, nil
}

// FollowsWriterSeal checks the position rules of a retired single writer.
// The caller must authenticate the terminal seal separately.
func (r Root) FollowsWriterSeal(seal Root) bool {
	return seal.Index != 0 && r.Cluster == seal.Cluster && r.Version == Format && seal.Version == Format &&
		r.Term == seal.Term && r.Index >= seal.Index && r.Sequence >= seal.Sequence &&
		r.Index-seal.Index == r.Sequence-seal.Sequence && (r.Index != seal.Index || r == seal)
}

// RestoreWriter builds an isolated projection from a complete image.
// The recovered head may advance the independently supplied terminal seal.
func (s *Store) RestoreWriter(ctx context.Context, in io.Reader, head, seal Root) error {
	if s.Current().Index != 0 || !head.FollowsWriterSeal(seal) {
		return ErrBase
	}
	if err := s.InstallCommitted(ctx, in, head); err != nil {
		return err
	}
	if err := s.PrepareIndex(ctx); err != nil {
		return err
	}
	return s.bindWriter(ctx, head, seal, false)
}
