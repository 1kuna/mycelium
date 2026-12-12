package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// CopyPagedSeed stages one pinned generation. A retry may finish verifying
// an installed root, but cannot silently rebase a different destination.
func CopyPagedSeed(ctx context.Context, source *paged.Store, dir string, limits paged.Limits, expected paged.Root) error {
	if expected.Index == 0 || expected != source.Current() {
		return paged.ErrBase
	}
	dst, err := paged.Open(dir, expected.Cluster, limits)
	if err != nil {
		return err
	}
	defer dst.Close()
	if dst.Current().Index == 0 {
		root, err := source.Save(ctx, dir)
		if err != nil {
			return err
		}
		if root != expected {
			return paged.ErrBase
		}
		f, err := os.Open(filepath.Join(dir, "snapshot.bin"))
		if err != nil {
			return err
		}
		if err := errors.Join(dst.Install(ctx, f), f.Close()); err != nil {
			return err
		}
	}
	if dst.Current() != expected {
		return ErrManifest
	}
	return dst.Read(ctx, func(v *paged.View) error {
		if err := v.Verify(); err != nil {
			return err
		}
		_, err := PagedDigest(v)
		return err
	})
}

// ExportStandalone checks the target reader/writer before spending the
// terminal seal. The coordinator supplies that same independent root on
// reopen. A seed alone has no local writer authorization.
func ExportStandalone(ctx context.Context, source *paged.Store, dir string, limits paged.Limits, expected paged.Root, writer uint16) error {
	if writer != paged.Format || writer != expected.Version {
		return paged.ErrBase
	}
	if err := CopyPagedSeed(ctx, source, dir, limits, expected); err != nil {
		// A crash may have committed the writer marker before the caller
		// learned the result. Only that exact, still unused export can retry.
		if !errors.Is(err, paged.ErrBase) || source.Current() != expected {
			return err
		}
		prior, openErr := paged.OpenWriter(dir, limits, expected)
		if openErr != nil {
			return errors.Join(err, openErr)
		}
		defer prior.Close()
		if prior.Current() != expected {
			return paged.ErrBase
		}
		return prior.Read(ctx, func(v *paged.View) error { return v.Verify() })
	}
	dst, err := paged.Open(dir, expected.Cluster, limits)
	if err != nil {
		return err
	}
	defer dst.Close()
	return source.Freeze(ctx, func(v *paged.View, check func() error) error {
		if v.Root() != expected {
			return paged.ErrBase
		}
		if err := check(); err != nil {
			return err
		}
		return dst.BindWriter(ctx, expected)
	})
}

type PagedStandalone struct{ data *paged.Store }

func OpenPagedStandalone(ctx context.Context, dir string, limits paged.Limits, seal paged.Root, writer uint16) (*PagedStandalone, error) {
	if writer != paged.Format || seal.Version != writer {
		return nil, paged.ErrBase
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := paged.OpenWriter(dir, limits, seal)
	if err != nil {
		return nil, err
	}
	if err := s.Collect(ctx); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return &PagedStandalone{data: s}, nil
}

func (s *PagedStandalone) Close() error { return s.data.Close() }
func (s *PagedStandalone) Read(ctx context.Context, fn func(*paged.View) error) error {
	return s.data.Read(ctx, fn)
}

type PagedTx struct {
	b                *paged.Batch
	seq, at, ordinal int64
	err              error
}

// Mutations, high-water marks and ordered changes switch together. The
// same writer operates on a private replica batch during rehearsal.
func (s *PagedStandalone) Write(ctx context.Context, at int64, fn func(*PagedTx) error) error {
	// Reclaim before cloning, including abandoned staging from a failed
	// write. A cleanup error can never obscure a successful commit.
	if err := s.data.Collect(ctx); err != nil {
		return err
	}
	return updatePaged(ctx, s.data, at, fn)
}

func updatePaged(ctx context.Context, s *paged.Store, at int64, fn func(*PagedTx) error) error {
	base := s.Current()
	if base.Sequence >= math.MaxInt64 {
		return paged.ErrBase
	}
	next := base.Position
	next.Index++
	next.Sequence++
	return s.Update(ctx, base, next, func(b *paged.Batch) error {
		t := &PagedTx{b: b, seq: int64(next.Sequence), at: at}
		if err := fn(t); err != nil {
			return err
		}
		if t.err != nil {
			return t.err
		}
		row, err := t.upsert("meta", "key", "seq")
		if err != nil {
			return err
		}
		return t.scalar("meta", row, 2, t.seq)
	})
}

func (t *PagedTx) scalar(table string, row int64, col int, value any) error {
	var c cell
	if err := c.Scan(value); err != nil {
		return err
	}
	return putColumn(t.b, table, row, col, c.Class, c.Bits, int64(len(c.Bytes)), bytes.NewReader(c.Bytes))
}

func (t *PagedTx) newRow(table string) (int64, error) {
	last, err := t.b.View().Last(paged.Column, columnKey(table, 0, 0).Owner)
	if err == io.EOF {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	n := int64(last.Seq ^ signBit)
	if n == math.MaxInt64 {
		return 0, paged.ErrBase
	}
	return n + 1, nil
}

func (t *PagedTx) upsert(table, name, id string) (int64, error) {
	row, err := findRow(t.b.View(), table, name, id)
	if !errors.Is(err, sql.ErrNoRows) {
		return row, err
	}
	row, err = t.newRow(table)
	if err != nil {
		return 0, err
	}
	if err := t.scalar(table, row, 0, row); err != nil {
		return 0, err
	}
	return row, t.scalar(table, row, 1, id)
}

func (t *PagedTx) columns(table string, row int64, values []any) error {
	for i, value := range values {
		if err := t.scalar(table, row, i+3, value); err != nil {
			return err
		}
	}
	return nil
}

func (t *PagedTx) change(table string, row int64, id, op string) error {
	n, err := t.newRow("changes")
	if err != nil {
		return err
	}
	for i, x := range []any{n, t.seq, t.ordinal, t.at, table, id, op} {
		if err := t.scalar("changes", n, i, x); err != nil {
			return err
		}
	}
	t.ordinal++
	return t.b.Link(columnKey("changes", n, 7), int64(slices.Index(storageClasses, "blob")), columnKey(table, row, 2))
}

func (t *PagedTx) fail(err error) error {
	if t.err == nil {
		t.err = err
	}
	return t.err
}

// Put streams encoded payloads, including keys whose JSON bytes must be
// preserved verbatim. The history row references the same immutable object.
func (t *PagedTx) Put(table, id string, size int64, data io.Reader, cols ...any) error {
	names, ok := keyed[table]
	if (!ok && table != "receipts") || len(names) != len(cols) {
		return t.fail(paged.ErrBase)
	}
	row, err := t.upsert(table, "id", id)
	if err != nil {
		return t.fail(err)
	}
	if err := putColumn(t.b, table, row, 2, "blob", 0, size, data); err != nil {
		return t.fail(err)
	}
	if err := t.columns(table, row, cols); err != nil {
		return t.fail(err)
	}
	if table == "receipts" {
		return nil
	}
	return t.fail(t.change(table, row, id, "put"))
}

func (t *PagedTx) Append(table string, size int64, data io.Reader, cols ...any) (int64, error) {
	names, ok := appended[table]
	if !ok || len(cols) != len(names) {
		return 0, t.fail(paged.ErrBase)
	}
	counter, err := t.upsert("sqlite_sequence", "name", table)
	if err != nil {
		return 0, t.fail(err)
	}
	var raw bytes.Buffer
	key := columnKey("sqlite_sequence", counter, 2)
	record, err := t.b.View().Seek(key)
	if err != nil && err != io.EOF {
		return 0, t.fail(err)
	}
	if record.Key == key && (record.Size != 8 || record.Attribute != int64(slices.Index(storageClasses, "integer"))) {
		return 0, t.fail(paged.ErrCorrupt)
	}
	err = CopyColumn(t.b.View(), "sqlite_sequence", counter, "seq", &raw)
	var n int64
	if err == nil {
		if raw.Len() != 8 {
			return 0, t.fail(paged.ErrCorrupt)
		}
		n = int64(binary.LittleEndian.Uint64(raw.Bytes()))
	} else if !errors.Is(err, paged.ErrMissing) {
		return 0, t.fail(err)
	}
	if n < 0 || n == math.MaxInt64 {
		return 0, t.fail(paged.ErrBase)
	}
	n++
	if err := t.scalar("sqlite_sequence", counter, 2, n); err != nil {
		return 0, t.fail(err)
	}
	for i := range 2 {
		if err := t.scalar(table, n, i, n); err != nil {
			return 0, t.fail(err)
		}
	}
	if err := putColumn(t.b, table, n, 2, "blob", 0, size, data); err != nil {
		return 0, t.fail(err)
	}
	if err := t.columns(table, n, cols); err != nil {
		return 0, t.fail(err)
	}
	return n, t.fail(t.change(table, n, strconv.FormatInt(n, 10), "append"))
}

// CompletePiece stores a successful child's manifest once. The parent's
// ordered output index and retained change both own immutable references.
func (t *PagedTx) CompletePiece(child Job, ordinal uint64, size int64, manifest io.Reader, project string, finished int64) error {
	if child.State != contract.StateSucceeded || child.Parent == "" || child.Piece == "" || child.ID == child.Parent || child.ID == "" || len(child.Outputs) != 0 || ordinal >= 256 {
		return t.fail(paged.ErrBase)
	}
	parent, err := findRow(t.b.View(), Jobs, "id", child.Parent)
	if err != nil {
		return t.fail(err)
	}
	raw, err := json.Marshal(child)
	if err != nil {
		return t.fail(err)
	}
	if err := t.Put(Jobs, child.ID, int64(len(raw)), bytes.NewReader(raw), project, int64(0), finished); err != nil {
		return err
	}
	row, err := findRow(t.b.View(), Jobs, "id", child.ID)
	if err != nil {
		return t.fail(err)
	}
	key := paged.Key{Space: paged.Piece, Owner: uint64(row) ^ signBit}
	if err := t.b.Put(key, 0, size, manifest); err != nil {
		return t.fail(err)
	}
	link := paged.Key{Space: paged.Piece, Owner: uint64(parent) ^ signBit, Seq: ordinal + 1}
	if err := t.b.Link(link, row, key); err != nil {
		return t.fail(err)
	}
	return t.fail(t.b.Link(paged.Key{Space: paged.History, Owner: uint64(parent) ^ signBit, Seq: uint64(t.seq), Ordinal: uint64(t.ordinal - 1)}, row, key))
}

func CopyPiece(v *paged.View, parent string, ordinal uint64, dst io.Writer) error {
	if ordinal >= 256 {
		return paged.ErrBase
	}
	row, err := findRow(v, Jobs, "id", parent)
	if err != nil {
		return err
	}
	return v.Copy(paged.Key{Space: paged.Piece, Owner: uint64(row) ^ signBit, Seq: ordinal + 1}, dst)
}
