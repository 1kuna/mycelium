package paged

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// Replace builds a fresh index from a verified seed. Reuse the object
// store so old pins and interrupted conversion can coexist with staging.
func (s *Store) Replace(ctx context.Context, base Root, next Position, fn func(*Batch) error) error {
	return s.stage(ctx, base, next, nil, false, fn)
}

// View is local to the batch and observes its earlier edits.
func (b *Batch) View() *View {
	return &View{store: b.store, ctx: b.ctx, gen: generation{id: b.id}}
}

// Seek is inclusive, including the minimum signed rowid in an index.
func (v *View) Seek(key Key) (Record, error) {
	row := v.store.db.QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
		WHERE gen=? AND k>=? ORDER BY k LIMIT 1`, v.gen.id, key.bytes())
	r, _, err := scan(row)
	return r, err
}

// Last finds the greatest rowid in a table without walking earlier rows.
func (v *View) Last(space Space, owner uint64) (Record, error) {
	first := Key{Space: space, Owner: owner}
	last := Key{Space: space, Owner: owner, Seq: ^uint64(0), Ordinal: ^uint64(0)}
	row := v.store.db.QueryRowContext(v.ctx, `SELECT k,attr,object,size,digest FROM facts LEFT JOIN objects ON object=id
		WHERE gen=? AND k BETWEEN ? AND ? ORDER BY k DESC LIMIT 1`, v.gen.id, first.bytes(), last.bytes())
	r, _, err := scan(row)
	return r, err
}

// Freeze excludes publication through the seal transaction. Recheck the
// actual projection file and directory again at the pin retirement point.
func (s *Store) Freeze(ctx context.Context, fn func(*View, func() error) error) error {
	if !s.writer.TryLock() {
		return ErrBusy
	}
	defer s.writer.Unlock()
	return s.Read(ctx, func(v *View) error {
		check := func() error {
			if err := v.ctx.Err(); err != nil {
				return err
			}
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
		if err := check(); err != nil {
			return err
		}
		return fn(v, check)
	})
}

// Verify recomputes the logical root and checks the bytes behind every
// reference. This includes secondary indexes and retained piece outputs.
func (v *View) Verify() error {
	g := generation{id: v.gen.id, Root: Root{Cluster: v.gen.Cluster, Version: v.gen.Version, Position: v.gen.Position}}
	if err := v.store.measure(v.ctx, &g); err != nil {
		return err
	}
	if g.Root != v.Root() {
		return ErrCorrupt
	}
	var cursor Key
	for {
		r, object, err := v.store.next(v.ctx, v.gen.id, cursor)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		first, err := v.store.first(v.ctx, v.gen.id, object)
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
	return s.Freeze(ctx, func(v *View, check func() error) error {
		if expected != v.Root() || expected.Index == 0 {
			return ErrBase
		}
		if err := v.Verify(); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		raw, _ := binary.Append(nil, binary.BigEndian, expected)
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec("CREATE TABLE writer(id INTEGER PRIMARY KEY CHECK(id=1), root BLOB NOT NULL)"); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO writer VALUES(1,?)", raw); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (s *Store) CheckWriter(ctx context.Context, expected Root) error {
	raw, _ := binary.Append(nil, binary.BigEndian, expected)
	var ok bool
	if err := s.db.QueryRowContext(ctx, "SELECT root=? FROM writer WHERE id=1", raw).Scan(&ok); err != nil {
		return err
	}
	if !ok || expected.Index == 0 || expected.Version != Format || expected.Cluster != s.Current().Cluster {
		return ErrBase
	}
	return nil
}
