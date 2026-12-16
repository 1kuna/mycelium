package paged

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"
)

// Open a separate WAL reader. Neither copying the initial file nor
// sending a suffix holds the projection writer or the queue connection.
func seedReader(dir string, immutable bool) (*sql.DB, error) {
	path, err := filepath.Abs(filepath.Join(dir, "projection.db"))
	if err != nil {
		return nil, err
	}
	path = filepath.ToSlash(path)
	if filepath.VolumeName(path) != "" {
		path = "/" + path
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	if immutable {
		// SQLite skips journal recovery for immutable files. Only a closed,
		// self-contained backup can be rehearsed this way.
		for _, suffix := range []string{"-wal", "-journal"} {
			info, err := os.Stat(filepath.Join(dir, "projection.db"+suffix))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if info.Size() != 0 {
				return nil, errors.New("queue: rehearsal requires a checkpointed backup")
			}
		}
		uri.RawQuery += "&immutable=1"
	}
	return sql.Open("sqlite", uri.String())
}

// ReadBackup exposes only a view over the closed immutable projection.
// A checkpointed WAL can be empty while the writer still owns the
// projection. Hold its existing lock through the last immutable read.
// A standalone backup contains only projection.db. Never create sidecars.
func ReadBackup(ctx context.Context, dir string, fn func(*View) error) error {
	path := filepath.Join(dir, "projection.lock")
	lock, err := os.Open(path)
	if err == nil {
		defer lock.Close()
		if err := localfs.TrySharedLock(lock); err != nil {
			return fmt.Errorf("queue: rehearsal requires a stopped projection: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	db, err := seedReader(dir, true)
	if err != nil {
		return err
	}
	defer db.Close()
	var raw []byte
	var g generation
	if err := db.QueryRowContext(ctx, "SELECT gen,root FROM active JOIN generations ON id=gen WHERE singleton=1").Scan(&g.id, &raw); err != nil {
		return err
	}
	if n, err := binary.Decode(raw, binary.BigEndian, &g.Root); err != nil || n != len(raw) || g.Version != Format || g.Count < 0 || g.Bytes < 0 {
		return ErrCorrupt
	}
	meter, _ := ctx.Value(readMeterKey{}).(*ReadMeter)
	v := &View{store: &Store{cold: db}, reader: db, ctx: ctx, gen: g, meter: meter}
	if g.id < 0 {
		v.cache = new(leafCache)
	}
	err = fn(v)
	if lock == nil {
		// Opening a bare copy as a store creates a persistent lock file.
		// Discard the result if that happened during rehearsal.
		if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
			return errors.New("queue: projection lock changed during rehearsal")
		}
	}
	return err
}

// ConversionPin is read from the isolated projection's migration metadata.
func (v *View) ConversionPin() (string, error) {
	var pin string
	err := v.reader.QueryRowContext(v.ctx, "SELECT pin FROM seed_source WHERE id=1").Scan(&pin)
	return pin, err
}

// CopySeed makes a closed, self-contained image. Transport it before
// asking for changes since its embedded sequence.
func CopySeed(ctx context.Context, dir, dst string) error {
	db, err := seedReader(dir, false)
	if err != nil {
		return err
	}
	defer db.Close()
	_, err = db.ExecContext(ctx, "VACUUM INTO ?", dst)
	return err
}

// SendSeed writes the last value of each key touched since base. This
// includes deletions and derived keys. A receiver can skip any number
// of intermediate roots and validates the new root before committing.
func SendSeed(ctx context.Context, dir string, base Root, out io.Writer) error {
	db, err := seedReader(dir, false)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var raw []byte
	var g generation
	if err := tx.QueryRowContext(ctx, "SELECT active.gen,root FROM active JOIN seed_source ON active.gen=seed_source.gen WHERE singleton=1").Scan(&g.id, &raw); err != nil {
		return err
	}
	if n, err := binary.Decode(raw, binary.BigEndian, &g.Root); err != nil || n != len(raw) {
		return ErrCorrupt
	}
	if g.Index != 1 || base.Index != 1 || base.Cluster != g.Cluster || base.Sequence > g.Sequence {
		return ErrBase
	}
	if err := binary.Write(out, binary.BigEndian, g.Root); err != nil {
		return err
	}
	if g.Root == base {
		return nil
	}
	v := View{ctx: ctx, gen: g, seed: &Batch{seed: tx}}
	rows, err := tx.QueryContext(ctx, "SELECT k FROM seed_edits WHERE seq>? ORDER BY seq,k", base.Sequence)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var key Key
		if n, err := binary.Decode(raw, binary.BigEndian, &key); err != nil || n != len(raw) {
			return ErrCorrupt
		}
		r, _, err := v.lookup(key)
		if errors.Is(err, io.EOF) {
			r = Record{Key: key, Size: -1}
		} else if err != nil {
			return err
		}
		if err := binary.Write(out, binary.BigEndian, r); err != nil {
			return err
		}
		if r.Size >= 0 {
			if err := v.Copy(key, out); err != nil {
				return err
			}
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return binary.Write(out, binary.BigEndian, Record{})
}

// Verify the received image once, before asking the source for a tail.
// RefreshSeed moves the verification marker and root together only if
// the edits reproduce the exact advertised Merkle root.
func (s *Store) VerifySeedCopy(ctx context.Context) error {
	return s.Freeze(ctx, func(v *View, check func() error) error {
		if v.gen.Index != 1 || v.gen.Term != 1 {
			return ErrBase
		}
		var verified bool
		if err := s.db.QueryRowContext(ctx, "SELECT verified FROM seed_source WHERE gen=?", v.gen.id).Scan(&verified); err != nil {
			return err
		}
		if verified {
			return nil
		}
		if err := v.Verify(); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		_, err := s.db.ExecContext(ctx, "UPDATE seed_source SET verified=1 WHERE gen=?", v.gen.id)
		return err
	})
}

func (s *Store) ReceiveSeed(ctx context.Context, in io.Reader) error {
	base := s.Current()
	var target Root
	if err := binary.Read(in, binary.BigEndian, &target); err != nil {
		return err
	}
	if target == base {
		return nil
	}
	if target.Cluster != base.Cluster || target.Index != 1 || target.Term != 1 || target.Bytes < 0 || target.Bytes > s.limits.PinnedBytes {
		return ErrBase
	}
	var pin string
	if err := s.db.QueryRowContext(ctx, "SELECT pin FROM seed_source WHERE id=1").Scan(&pin); err != nil {
		return err
	}
	return s.refreshSeed(ctx, base, pin, target.Sequence, &target, func(b *Batch) error {
		remaining := target.Bytes
		for {
			var r Record
			if err := binary.Read(in, binary.BigEndian, &r); err != nil {
				return err
			}
			if r == (Record{}) {
				return nil
			}
			if r.Space == Work || r.Space == 0 || r.Size < -1 || r.Size > remaining {
				return ErrCorrupt
			}
			if r.Size == -1 {
				if _, _, err := b.View().lookup(r.Key); errors.Is(err, io.EOF) {
					continue
				} else if err != nil {
					return err
				}
				if err := b.Delete(r.Key); err != nil {
					return err
				}
				continue
			}
			remaining -= r.Size
			if err := b.Put(r.Key, r.Attribute, r.Size, in); err != nil {
				return err
			}
		}
	})
}
