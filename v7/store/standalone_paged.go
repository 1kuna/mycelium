package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/launch"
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
		_, err := EditPaged(b, next.Sequence, at, &paged.Cursor{}, func(t *PagedTx) (bool, error) {
			return true, fn(t)
		})
		return err
	})
}

// EditPaged runs one part of a logical write. The change ordinal resumes
// across durable steps. Only the last part installs the new sequence.
func EditPaged(b *paged.Batch, seq uint64, at int64, cursor *paged.Cursor, fn func(*PagedTx) (bool, error)) (bool, error) {
	if seq > math.MaxInt64 || cursor.Change > math.MaxInt64 {
		return false, paged.ErrBase
	}
	t := &PagedTx{b: b, seq: int64(seq), at: at, ordinal: int64(cursor.Change)}
	done, err := fn(t)
	if err != nil {
		return false, err
	}
	if t.err != nil {
		return false, t.err
	}
	cursor.Change = uint64(t.ordinal)
	if !done {
		return false, nil
	}
	row, err := t.upsert("meta", "key", "seq")
	if err != nil {
		return false, err
	}
	return true, t.scalar("meta", row, 2, t.seq)
}

// PagedGet uses the same ordered, byte-checked lookup as the writer.
func PagedGet(v *paged.View, table, id string, dst io.Writer) (bool, error) {
	row, err := findRow(v, table, "id", id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, CopyColumn(v, table, row, "data", dst)
}

// PagedData locates a value without reading its payload.
func PagedData(v *paged.View, table, id string) (paged.Key, error) {
	row, err := findRow(v, table, "id", id)
	if errors.Is(err, sql.ErrNoRows) {
		return paged.Key{}, fmt.Errorf("%w: %s %s", paged.ErrMissing, table, id)
	}
	return columnKey(table, row, 2), err
}

// MatchNext scans one registration in source rowid order. Leave After on
// the prior row until the entire value has passed its digest check.
func MatchNext(v *paged.View, table string, c *paged.Cursor, fields ...[2]string) (matches uint8, more bool, err error) {
	row, more, err := NextRow(v, table, c.After)
	if err != nil || !more {
		return 0, more, err
	}
	data := columnKey(table, row, slices.Index(sourceColumns(table), "data"))
	matches, done, err := v.MatchStrings(data, &c.Scan, fields...)
	if done {
		c.After = AfterRow(table, row)
	}
	return matches, true, err
}

func (t *PagedTx) Delete(table, id string) error {
	if _, ok := keyed[table]; !ok {
		return t.fail(paged.ErrBase)
	}
	row, err := findRow(t.b.View(), table, "id", id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return t.fail(err)
	}
	return t.remove(table, row, id)
}

func (t *PagedTx) remove(table string, row int64, id any) error {
	if err := t.dropRow(table, row); err != nil {
		return err
	}
	return t.fail(t.change(table, row, id, "delete"))
}

// PruneRow removes history without appending a change about that history.
func (t *PagedTx) PruneRow(table string, row int64) error {
	switch table {
	case "changes", CapacityMisses, Logs, Ledger, Observations, Jobs, Attempts, Submissions:
		return t.dropRow(table, row)
	}
	return t.fail(paged.ErrBase)
}

// Expire removes a keyed row past retention. Expiry is not an edit of the
// record, so it appends no change.
func (t *PagedTx) Expire(table, id string) error {
	if _, ok := keyed[table]; !ok {
		return t.fail(paged.ErrBase)
	}
	row, err := findRow(t.b.View(), table, "id", id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return t.fail(err)
	}
	return t.dropRow(table, row)
}

func (t *PagedTx) dropRow(table string, row int64) error {
	for col := range sourceColumns(table) {
		key := columnKey(table, row, col)
		if indexed(table, col) {
			r, err := t.b.View().Seek(key)
			if err != nil || r.Key != key {
				return t.fail(errors.Join(err, paged.ErrCorrupt))
			}
			if err := t.b.Delete(lookupKey(key, r.Digest)); err != nil {
				return t.fail(err)
			}
		}
		if err := t.b.Delete(key); err != nil {
			return t.fail(err)
		}
	}
	return nil
}

func (t *PagedTx) scalar(table string, row int64, col int, value any) error {
	if key, ok := value.(paged.Key); ok {
		return t.linkText(table, row, col, key)
	}
	var c cell
	if err := c.Scan(value); err != nil {
		return err
	}
	return putColumn(t.b, table, row, col, c.Class, c.Bits, int64(len(c.Bytes)), bytes.NewReader(c.Bytes))
}

// DetachedJob reserves a job row while cleanup still owns dictionaries
// addressed by that row. Reusing the highest row could alias a new job.
func DetachedJob(row int64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: math.MaxUint64, Seq: uint64(row)}
}

func (t *PagedTx) newRow(table string) (int64, error) {
	last, err := t.b.View().Last(paged.Column, columnKey(table, 0, 0).Owner)
	if err != nil && err != io.EOF {
		return 0, err
	}
	var n int64
	if err == nil {
		n = int64(last.Seq ^ signBit)
	}
	if table == Jobs {
		reserved, err := t.b.View().Last(paged.Maintenance, DetachedJob(0).Owner)
		if err != nil && err != io.EOF {
			return 0, err
		}
		if err == nil {
			n = max(n, int64(reserved.Seq))
		}
	}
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

func (t *PagedTx) change(table string, row int64, id any, op string) error {
	n, err := t.newRow("changes")
	if err != nil {
		return err
	}
	for i, x := range []any{n, t.seq, t.ordinal, t.at, table, id, op} {
		if err := t.scalar("changes", n, i, x); err != nil {
			return err
		}
	}
	switch table {
	case Machines, Policies, Receivers:
		event := contract.Event{At: time.Unix(0, t.at).UTC(), Seq: uint64(t.seq)}
		switch table {
		case Machines:
			event.Kind = "machine"
			var machine bytes.Buffer
			if err := CopyColumn(t.b.View(), "changes", n, "id", &machine); err != nil {
				return err
			}
			event.Machine = machine.String()
		case Policies:
			event.Kind = "policy"
		case Receivers:
			event.Kind = "receiver"
		}
		data, err := json.Marshal(event)
		if err != nil {
			return err
		}
		key := paged.Key{Space: paged.Event, Seq: event.Seq, Ordinal: uint64(t.ordinal)}
		if err := t.b.Put(key, 0, int64(len(data)), bytes.NewReader(data)); err != nil {
			return err
		}
	}
	t.ordinal++
	if op == "delete" {
		return t.scalar("changes", n, 7, nil)
	}
	return t.b.Link(columnKey("changes", n, 7), int64(slices.Index(storageClasses, "blob")), columnKey(table, row, 2))
}

func (t *PagedTx) fail(err error) error {
	if t.err == nil {
		t.err = err
	}
	return t.err
}

// BindIndexed installs a preassembled row after FindID has compared its
// entire key. Both history and the secondary index retain references.
// A zero data key means deletion.
func (t *PagedTx) BindIndexed(table string, row int64, id, data paged.Key) (int64, error) {
	if cols, ok := keyed[table]; !ok || len(cols) != 0 {
		return 0, paged.ErrBase
	}
	if data == (paged.Key{}) {
		if row == 0 {
			return 0, nil
		}
		return row, t.remove(table, row, id)
	}
	if row == 0 {
		var err error
		row, err = t.newRow(table)
		if err != nil {
			return 0, err
		}
		if err := t.scalar(table, row, 0, row); err != nil {
			return 0, err
		}
		if err := t.scalar(table, row, 1, id); err != nil {
			return 0, err
		}
	}
	if err := t.b.Link(columnKey(table, row, 2), int64(slices.Index(storageClasses, "blob")), data); err != nil {
		return 0, err
	}
	return row, t.change(table, row, id, "put")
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
	if table == SubmissionDeliveries {
		if err := indexSubmission(t.b, row); err != nil {
			return t.fail(err)
		}
	}
	if table == Receivers && len(id) > ReceiverInlineLimit {
		if err := indexReceiver(t.b, row, id); err != nil {
			return t.fail(err)
		}
	}
	return t.fail(t.change(table, row, columnKey(table, row, 1), "put"))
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

// NextRow returns only an ordinal. Callers advance after consuming the
// selected columns, including any partial value left by a prior step.
func NextRow(v *paged.View, table string, after paged.Key) (int64, bool, error) {
	first := columnKey(table, math.MinInt64, 0)
	if after == (paged.Key{}) {
		after = first
	}
	r, err := v.Seek(after)
	if err == io.EOF || err == nil && (r.Space != first.Space || r.Owner != first.Owner) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if r.Ordinal != 0 {
		return 0, false, paged.ErrCorrupt
	}
	return int64(r.Seq ^ signBit), true, nil
}

func AfterRow(table string, row int64) paged.Key {
	k := columnKey(table, row, 0)
	k.Ordinal = math.MaxUint64
	return k
}

func (t *PagedTx) Batch() *paged.Batch { return t.b }

type PagedLedger struct {
	ledgerRow
	GrantRef  uint64     `json:"grant_ref,omitempty"`
	PauseRef  uint64     `json:"pause_ref,omitempty"`
	Missing   *paged.Key `json:"missing,omitempty"`
	FamilyRef uint64     `json:"family_ref,omitempty"`
	Pieces    int        `json:"pieces,omitempty"`
}

func (t *PagedTx) Ledger(j *PagedJob, e contract.LedgerEntry, grant uint64) error {
	row := PagedLedger{ledgerRow: ledgerRow{At: e.At, Attempt: e.Attempt, Machine: e.Machine, Session: e.Session, Kind: e.Kind, Reason: e.Reason, State: e.State}, Missing: j.Missing, GrantRef: grant}
	if j.FamilyRef != 0 {
		row.FamilyRef, row.Pieces = j.FamilyRef, len(j.Children)
	}
	if j.PauseRef != 0 && strings.HasPrefix(e.Reason, "paused: ") {
		row.Reason = ""
		row.PauseRef = j.PauseRef
	}
	raw, err := encodeControl(row)
	if err != nil {
		return err
	}
	_, err = t.Append(Ledger, int64(len(raw)), bytes.NewReader(raw), j.ID)
	return err
}

// StageUsage accumulates all charges to a project in the private row.
// Lookup has already compared a non-inline name in the resumable cursor.
func (t *PagedTx) StageUsage(row int64, project paged.Key, inline string, use Use) (int64, error) {
	var err error
	if project == (paged.Key{}) {
		row, err = t.upsert(Usage, "id", inline)
		if err != nil {
			return 0, err
		}
	} else if row == 0 {
		row, err = t.newRow(Usage)
		if err != nil {
			return 0, err
		}
		if err := t.scalar(Usage, row, 0, row); err != nil {
			return 0, err
		}
		if err := t.scalar(Usage, row, 1, project); err != nil {
			return 0, err
		}
	}
	raw, err := encodeControl(use)
	if err != nil {
		return 0, err
	}
	return row, t.scalar(Usage, row, 2, raw)
}

func (t *PagedTx) RecordUsage(row int64) error {
	return t.change(Usage, row, Column(Usage, row, "id"), "put")
}

// StageJob exposes a writable copy only inside this private generation.
// PutJob publishes the final projection, indexes and retained version once.
func (t *PagedTx) StageJob(j *PagedJob) (int64, error) {
	raw, err := encodeControl(j)
	if err != nil {
		return 0, err
	}
	row, err := t.upsert(Jobs, "id", j.ID)
	if err != nil {
		return 0, err
	}
	if j.SpecRef >= signBit {
		key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef, Seq: 1}
		if old, err := t.b.View().Seek(key); err != nil && err != io.EOF {
			return 0, err
		} else if old.Key == key {
			if err := t.b.Delete(key); err != nil {
				return 0, err
			}
		}
	}
	return row, t.scalar(Jobs, row, 2, raw)
}

func (t *PagedTx) PutAttempt(a *PagedAttempt) error {
	if err := t.productionUse(a); err != nil {
		return err
	}
	raw, err := encodeControl(a)
	if err != nil {
		return err
	}
	if a.KeptRef != 0 {
		k := paged.Key{Space: paged.Attempt, Owner: a.KeptRef}
		if old, err := t.b.View().Seek(k); err != nil && err != io.EOF {
			return err
		} else if old.Key == k {
			if err := t.b.Delete(k); err != nil {
				return err
			}
		}
	}
	return t.Put(Attempts, AttemptID(a.Ref), int64(len(raw)), bytes.NewReader(raw), a.Ref.Job, int64(live(a.Live())))
}

// Job and attempt commands share this page boundary with seed conversion.
// No ordinary blob writer can publish a multi-page control image.
func encodeControl(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if len(raw) > paged.PageSize {
		return nil, paged.ErrCorrupt
	}
	return raw, err
}

const ProjectInlineLimit = 1024

// The same label encoding is used at migration and on first admission.
// One immutable project is shared across every job in a submission.
func (j *PagedJob) projectLabels(b *paged.Batch, owner uint64) error {
	if len(j.Notify) > ProjectInlineLimit || j.Notify != "" && len(j.Spec.Project) > ProjectInlineLimit {
		target := j.Spec.Project + "/" + j.Notify
		j.TargetRef = owner
		if err := b.Put(paged.Key{Space: paged.Target, Owner: owner}, 0, int64(len(target)), strings.NewReader(target)); err != nil {
			return err
		}
		j.Notify = ""
	}
	if len(j.Spec.Project) <= ProjectInlineLimit {
		return nil
	}
	project := j.Spec.Project
	j.ProjectRef, j.Spec.Project = owner, ""
	k := ProjectKey(owner, false)
	if rec, err := b.View().Seek(k); err != nil && err != io.EOF {
		return err
	} else if rec.Key == k {
		return nil
	}
	if err := b.Put(k, 0, int64(len(project)), strings.NewReader(project)); err != nil {
		return err
	}
	quoted, _ := json.Marshal(project)
	return b.Put(ProjectKey(owner, true), 0, int64(len(quoted)), bytes.NewReader(quoted))
}

func (t *PagedTx) PutJob(j *PagedJob) error {
	if err := indexDemandJob(t.b, j); err != nil {
		return err
	}
	if len(j.Notify) > ProjectInlineLimit || len(j.Spec.Project) > ProjectInlineLimit {
		return paged.ErrBase
	}
	raw, err := encodeControl(j)
	if err != nil {
		return err
	}
	var project any = j.Spec.Project
	if j.ProjectRef != 0 {
		project = ProjectKey(j.ProjectRef, false)
	}
	return t.Put(Jobs, j.ID, int64(len(raw)), bytes.NewReader(raw), project, int64(live(!j.State.Terminal())), nanos(j.FinishedAt))
}

// Job transitions only change completion eligibility. Keep the original
// outcome and receiver bytes by reference, even on reopen and re-finish.
func (t *PagedTx) PutCompletion(j *PagedJob) error {
	if j.Parent != "" || (j.Notify == "" && j.TargetRef == 0) {
		return nil
	}
	var finished any
	if j.State.Terminal() && j.FinishedAt != nil {
		finished = webhookTimeKey(*j.FinishedAt)
	}
	row, err := findRow(t.b.View(), CompletionDeliveries, "id", j.ID)
	if errors.Is(err, sql.ErrNoRows) {
		if !j.State.Terminal() {
			return nil
		}
		var target any = j.Spec.Project + "/" + j.Notify
		if j.TargetRef != 0 {
			target = paged.Key{Space: paged.Target, Owner: j.TargetRef}
		}
		return t.Put(CompletionDeliveries, j.ID, 2, strings.NewReader("{}"), target, finished)
	}
	if err != nil {
		return err
	}
	if err := t.scalar(CompletionDeliveries, row, 4, finished); err != nil {
		return err
	}
	return t.change(CompletionDeliveries, row, j.ID, "put")
}

func RowNumber(after paged.Key) int64 { return int64(after.Seq ^ signBit) }
func (t *PagedTx) Ordinal() uint64    { return uint64(t.ordinal) }

// Keep the exact source cell for seal verification and old history. Build
// a separate control projection while streaming the seed, so even the first
// short cancellation never has to decode a legacy manifest in one step.
// Positive source rowids occupy the upper half of the reference space.
// New specs use the lower half (their signed queue sequence).
type ManifestFile struct {
	NameRef *paged.Key `json:",omitempty"`
	Name    string
	Ref     contract.FileRef
}

// The seed value is immutable. It owns every execution-only collection and
// human-readable diagnostic. A transition records when it supersedes text
// from that version, including a deliberate clear on resume.
type PagedJob struct {
	ManifestRef uint64 `json:"manifest_ref,omitempty"`
	Job
	OutputRef          uint64     `json:"output_ref,omitempty"`
	CheckpointRef      uint64     `json:"checkpoint_ref,omitempty"`
	WorkerUpdated      bool       `json:"worker_updated,omitempty"`
	BuildUntil         *time.Time `json:"build_until,omitempty"`
	Yielded            bool       `json:"yielded,omitempty"`
	PauseRef           uint64     `json:"pause_ref,omitempty"`
	SpecRef            uint64     `json:"spec_ref,omitempty"`
	DependencyRef      uint64     `json:"dependency_ref,omitempty"`
	PieceNumber        uint64     `json:"piece_number,omitempty"`
	Missing            *paged.Key `json:"missing,omitempty"`
	FamilyRef          uint64     `json:"family_ref,omitempty"`
	OriginalOpening    bool       `json:"original_opening,omitempty"`
	OriginalReason     bool       `json:"original_reason,omitempty"`
	OriginalNeeds      bool       `json:"original_needs,omitempty"`
	OriginalDiagnostic bool       `json:"original_diagnostic,omitempty"`
	ProjectRef         uint64     `json:"project_ref,omitempty"`
	TargetRef          uint64     `json:"target_ref,omitempty"`
}

func ProjectKey(owner uint64, quoted bool) paged.Key {
	k := paged.Key{Space: paged.Target, Owner: owner, Seq: 1}
	if quoted {
		k.Seq++
	}
	return k
}

func (j *PagedJob) Restore(source Job) {
	if !j.WorkerUpdated {
		if j.OriginalOpening {
			j.Opening = source.Opening
		}
		j.Refused, j.EnvironmentHeadroomUntil, j.RetryReasons = source.Refused, source.EnvironmentHeadroomUntil, source.RetryReasons
		j.BuildPauseDeadlines, j.ReplacementRelease = source.BuildPauseDeadlines, source.ReplacementRelease
		j.LastHold, j.PieceHolds, j.Outputs = source.LastHold, source.PieceHolds, source.Outputs
		j.Checkpoint, j.Cause = source.Checkpoint, source.Cause
	}
	j.Fingerprint, j.Notify = source.Fingerprint, source.Notify
	if !j.WorkerUpdated && j.StartBuildWait != nil {
		j.StartBuildWait = source.StartBuildWait
	}
	if j.OriginalReason {
		j.Reason = source.Reason
	}
	if j.OriginalNeeds {
		j.NeedsYou = source.NeedsYou
	}
	if j.OriginalDiagnostic {
		j.Diagnostic = source.Diagnostic
	}
	if j.Pause != nil && source.Pause != nil && j.PauseRevision == source.PauseRevision {
		j.Pause.Reason = source.Pause.Reason
	}
	if j.Dependency != nil && source.Dependency != nil && j.DependencyRef == 0 {
		j.Dependency.Files = source.Dependency.Files
	}
}

// ControlSpec is the complete set of immutable scalar inputs used by
// job transitions. Bulk execution fields remain on the immutable source,
// even when a future version adds another dictionary to the spec.
func ControlSpec(spec contract.Spec) contract.Spec {
	out := contract.Spec{Project: spec.Project, SubmissionKey: spec.SubmissionKey,
		Class: spec.Class, JobPriority: spec.JobPriority, Preemptible: spec.Preemptible, StartBy: spec.StartBy, Resumable: spec.Resumable}
	// Only a SHA-256 identity can name a registration. Preserve arbitrary
	// historical text on the immutable row, outside the control page.
	if len(spec.ExtensionDigest) <= sha256.Size*2 {
		out.ExtensionDigest = spec.ExtensionDigest
	}
	if d, err := time.ParseDuration(spec.StartWindow); err == nil {
		out.StartWindow = d.String()
	}
	if spec.After != nil {
		out.After = &contract.PieceDependency{Job: spec.After.Job, Piece: spec.After.Piece}
	}
	if spec.FanOut != nil {
		out.FanOut = &contract.FanOut{}
		for _, piece := range spec.FanOut.Pieces {
			out.FanOut.Pieces = append(out.FanOut.Pieces, contract.FanOutPiece{Key: piece.Key})
		}
	}
	return out
}

// Mapping values never cross a checkpoint. Both names are raw immutable
// values so an arbitrarily long source can be compared page by page and a
// destination can be shared with a resolved dependency without copying.
func PutMapping(b *paged.Batch, owner, n uint64, destination, source string) error {
	key := paged.Key{Space: paged.Mapping, Owner: owner, Ordinal: n}
	if err := b.Put(key, 0, int64(len(destination)), strings.NewReader(destination)); err != nil {
		return err
	}
	key.Space = paged.Source
	return b.Put(key, 0, int64(len(source)), strings.NewReader(source))
}

func DeclarationKey(owner uint64, name string) paged.Key {
	k := OutputKey(owner, name)
	k.Space = paged.Declaration
	return k
}

// SeedAttemptDeletion reads the receipt omitted from the original seed
// control index. Use the file-free copy when present. Previous expiry
// commands may already have removed it, leaving the source column.
func SeedAttemptDeletion(v *paged.View, row int64) (*contract.DeletionReceipt, error) {
	data := Column(Attempts, row, "data")
	key := paged.Key{Space: paged.Attempt, Owner: data.Seq, Seq: 3}
	found, err := v.Seek(key)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if found.Key == key {
		data = key
	}
	var receipt *contract.DeletionReceipt
	d := json.NewDecoder(v.Reader(data))
	err = readEntries(d, func(field string, _ uint64) error {
		if field == "deletion" {
			return d.Decode(&receipt)
		}
		return skipJSON(d)
	})
	return receipt, err
}

// Skip a seed subtree token by token, including nested dictionaries.
func skipJSON(d *json.Decoder) error {
	depth := 0
	for {
		token, err := d.Token()
		if err != nil {
			return err
		}
		switch token {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}

// Entries are in the canonical order of the stored JSON object.
func readEntries(d *json.Decoder, visit func(string, uint64) error) error {
	tok, err := d.Token()
	if err != nil || tok == nil {
		return err
	}
	if tok != json.Delim('{') {
		return paged.ErrCorrupt
	}
	for n := uint64(1); d.More(); n++ {
		name, err := d.Token()
		if err != nil {
			return err
		}
		if err := visit(name.(string), n); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

// Retention needs the shared archive, never its nested file listing.
func readArchive(d *json.Decoder) (contract.FileRef, error) {
	var ref contract.FileRef
	var nas string
	err := readEntries(d, func(field string, _ uint64) error {
		switch field {
		case "nas":
			return d.Decode(&nas)
		case "sha256":
			return d.Decode(&ref.SHA256)
		case "size_bytes":
			return d.Decode(&ref.SizeBytes)
		default:
			return skipJSON(d)
		}
	})
	if nas != "" {
		return contract.FileRef{}, err
	}
	return ref, err
}

// Only fields named by the transition schema enter control memory. In
// particular a new field on Job, Attempt, Spec or a nested value cannot
// silently become part of a command read. The source owns everything else.
// Read only the active receipt and its matching recipe deadline during
// conversion. The projection never needs the inventory or the owner list.
func seedProgress(ctx context.Context, tx *sql.Tx, b *paged.Batch, key paged.Key, j *PagedJob) error {
	var row, size int64
	wait := j.StartBuildWait
	err := tx.QueryRowContext(ctx, "SELECT rowid,octet_length(data) FROM machines WHERE id=?", wait.Machine).Scan(&row, &size)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var prep Preparation
	err = readBlob(ctx, tx, Machines, "data", row, size, func(src io.Reader) error {
		d := json.NewDecoder(src)
		return readEntries(d, func(field string, _ uint64) error {
			if field != "preparation" {
				return skipJSON(d)
			}
			return readEntries(d, func(name string, _ uint64) error {
				switch name {
				case "id":
					return d.Decode(&prep.ID)
				case "key":
					return d.Decode(&prep.Key)
				case "progress_until":
					return d.Decode(&prep.ProgressUntil)
				}
				return skipJSON(d)
			})
		})
	})
	if err != nil || prep.ID == "" || prep.ID != wait.Receipt {
		return err
	}
	d := json.NewDecoder(b.View().Reader(key))
	err = readEntries(d, func(field string, _ uint64) error {
		if field != "build_pause_deadlines" {
			return skipJSON(d)
		}
		return readEntries(d, func(recipe string, _ uint64) error {
			if recipe != prep.Key {
				return skipJSON(d)
			}
			var until time.Time
			if err := d.Decode(&until); err != nil {
				return err
			}
			j.BuildPauseDeadlines = map[string]time.Time{recipe: until}
			return nil
		})
	})
	j.BuildUntil = j.BuildProgress(&prep)
	j.BuildPauseDeadlines = nil
	return err
}

// Consume an indexed dictionary from the same forward-only seed stream,
// replacing its value without accumulating the surrounding fields.
type skippedDictionary struct {
	source io.Reader
	skip   int64
	value  *strings.Reader
}

func (d *skippedDictionary) Read(p []byte) (int, error) {
	if d.skip != 0 {
		if _, err := io.CopyN(io.Discard, d.source, d.skip); err != nil {
			return 0, err
		}
		d.skip = 0
	}
	return d.value.Read(p)
}

// retainWorkerFields removes dictionaries owned by immutable file ranges
// or by the registered bundle. Preserve the exact source for seal and history.
func retainWorkerFields(b *paged.Batch, key, target paged.Key, ranges [][2]int64) error {
	if len(ranges) == 0 {
		return b.Link(target, 0, key)
	}
	v := b.View()
	rec, err := v.Seek(key)
	if err != nil || rec.Key != key {
		return errors.Join(err, paged.ErrCorrupt)
	}
	r := v.Reader(key)
	var parts []io.Reader
	var offset int64
	size := rec.Size
	for _, span := range ranges {
		length := span[1] - span[0]
		if span[0] < offset || length <= 0 || span[1] > rec.Size {
			return paged.ErrCorrupt
		}
		const replacement = ":null"
		parts = append(parts, io.LimitReader(r, span[0]-offset), &skippedDictionary{r, length, strings.NewReader(replacement)})
		size += int64(len(replacement)) - length
		offset = span[1]
	}
	return b.Put(target, 0, size, io.MultiReader(append(parts, r)...))
}

// Standalone registration expands every recipe from its bundle. The
// replica representation, like new registrations, resolves recipe files
// from that single bundle. Locate only the derived dictionaries, without
// decoding the expanded extension into memory or altering the source cell.
func indexExtension(b *paged.Batch, key paged.Key) error {
	d := json.NewDecoder(b.View().Reader(key))
	var derived [][2]int64
	recipe := func(_ string, _ uint64) error {
		return readEntries(d, func(field string, _ uint64) error {
			start := d.InputOffset()
			if err := skipJSON(d); err != nil {
				return err
			}
			if field == "files" {
				derived = append(derived, [2]int64{start, d.InputOffset()})
			}
			return nil
		})
	}
	err := readEntries(d, func(field string, _ uint64) error {
		if field != "variants" {
			return skipJSON(d)
		}
		if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
			return paged.ErrCorrupt
		}
		for d.More() {
			err := readEntries(d, func(field string, _ uint64) error {
				if field == "environments" {
					return readEntries(d, recipe)
				}
				return skipJSON(d)
			})
			if err != nil {
				return err
			}
		}
		_, err := d.Token()
		return err
	})
	if err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return paged.ErrCorrupt
	}
	if len(derived) == 0 {
		return nil
	}
	return retainWorkerFields(b, key, paged.Key{Space: paged.Extension, Owner: key.Seq}, derived)
}

// WorkerExtension returns the compact registration. Only expanded seed
// rows need an index. Native registrations own the compact column directly.
func WorkerExtension(v *paged.View, digest string) (paged.Key, error) {
	key, err := PagedData(v, Extensions, digest)
	if err != nil {
		return paged.Key{}, err
	}
	index := paged.Key{Space: paged.Extension, Owner: key.Seq}
	record, err := v.Seek(index)
	if err != nil && err != io.EOF {
		return paged.Key{}, err
	}
	if record.Key == index {
		return index, nil
	}
	return key, nil
}

func indexControl(ctx context.Context, tx *sql.Tx, b *paged.Batch, key paged.Key, table string) error {
	if key.Seq < signBit {
		return paged.ErrBase
	}
	d := json.NewDecoder(b.View().Reader(key))
	var j PagedJob
	var facts JobWaitFields
	var supersedes string
	var a PagedAttempt
	j.SpecRef = key.Seq
	a.KeptRef = key.Seq
	write := func(k paged.Key, value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		return b.Put(k, 0, int64(len(data)), bytes.NewReader(data))
	}
	var pieces map[string]uint64
	if table == Jobs {
		var err error
		pieces, err = seedFamily(ctx, tx, &j)
		if err != nil {
			return err
		}
	}
	files := func(space paged.Space, seq uint64) error {
		if space == paged.Manifest && j.ManifestRef != 0 {
			return skipJSON(d)
		}
		ranges := map[uint64]*LaunchRange{}
		var overlays []seedOverlay
		err := readEntries(d, func(name string, n uint64) error {
			k := paged.Key{Space: space, Owner: key.Seq, Seq: seq, Ordinal: n}
			var ref contract.FileRef
			if space == paged.Manifest && seq == 257 {
				var err error
				ref, err = readArchive(d)
				if err != nil || ref.SHA256 == "" {
					return err
				}
			} else if err := d.Decode(&ref); err != nil {
				return err
			}

			if space == paged.Output {
				return PutOutput(b, key.Seq, n, name, ref)
			}
			file := ManifestFile{Name: name, Ref: ref}
			if space == paged.Manifest && seq == 0 && len(pieces) != 0 && strings.HasPrefix(name, ".myce-pieces/") {
				piece, dest, _ := strings.Cut(strings.TrimPrefix(name, ".myce-pieces/"), "/")
				k.Seq = pieces[piece]
				if k.Seq == 0 {
					return paged.ErrCorrupt
				}
				file.Name = dest
				overlays = append(overlays, seedOverlay{k, dest})
			}
			if space == paged.Checkpoint || space == paged.Dependency || space == paged.Manifest && seq == 0 {
				if ranges[k.Seq] == nil {
					ranges[k.Seq] = new(LaunchRange)
				}
				if err := ranges[k.Seq].add(b, k, file, 0); err != nil {
					return err
				}
			}
			return write(k, file)
		})
		if err != nil {
			return err
		}
		if err := seedShadows(b, key.Seq, overlays, ranges); err != nil {
			return err
		}
		for _, group := range slices.Sorted(maps.Keys(ranges)) {
			if err := write(LaunchRangeKey(paged.Key{Space: space, Owner: key.Seq, Seq: group}), ranges[group]); err != nil {
				return err
			}
		}
		return nil
	}
	var fileFields [][2]int64
	var project func(string, any) error
	project = func(section string, out any) error {
		fields := map[string]json.RawMessage{}
		err := readEntries(d, func(field string, _ uint64) error {
			switch section + "." + field {
			case "spec.supersedes":
				return d.Decode(&supersedes)
			case "spec.deadline":
				return d.Decode(&facts.Deadline)
			case "spec.expected_minutes":
				return d.Decode(&facts.ExpectedMinutes)
			case "spec.logs":
				var logs string
				if err := d.Decode(&logs); err != nil {
					return err
				}
				facts.NoLogs = logs == "none"
				return nil
			case "jobs.last_hold":
				return d.Decode(&facts.LastHold)
			case "jobs.piece_holds":
				return d.Decode(&facts.PieceHolds)
			case "jobs.spec":
				return project("spec", &j.Spec)
			case "jobs.pause":
				return project("pause", &j.Pause)
			case "jobs.checkpoint":
				j.CheckpointRef = key.Seq
				return project("checkpoint", &j.Checkpoint)
			case "jobs.dependency":
				return project("dependency", &j.Dependency)
			case "spec.after":
				return project("after", &j.Spec.After)
			case "spec.fan_out":
				return project("fan_out", &j.Spec.FanOut)
			case "fan_out.pieces":
				if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
					return paged.ErrCorrupt
				}
				f := &contract.FanOut{}
				for d.More() {
					var piece contract.FanOutPiece
					if len(f.Pieces) >= 256 {
						return paged.ErrCorrupt
					}
					if err := project("piece", &piece); err != nil {
						return err
					}
					f.Pieces = append(f.Pieces, piece)
				}
				j.Spec.FanOut = f
				_, err := d.Token()
				return err
			case "spec.files", "dependency.files":
				space := paged.Manifest
				if section == "dependency" {
					space = paged.Dependency
					j.DependencyRef = key.Seq
					if j.ManifestRef != 0 {
						// Fan-out inherits the resolved dictionary. Preserve independent
						// resolutions if an older seed has different file bindings.
						var same bool
						err := tx.QueryRowContext(ctx, `SELECT json_extract(child.data,'$.dependency.files')
                            IS json_extract(parent.data,'$.dependency.files')
                            FROM jobs child,jobs parent WHERE child.rowid=? AND parent.rowid=?`,
							int64(key.Seq^signBit), int64(j.ManifestRef^signBit)).Scan(&same)
						if err != nil {
							return err
						}
						if same {
							j.DependencyRef = j.ManifestRef
						}
					}
				}
				start := d.InputOffset()
				if space == paged.Dependency && j.DependencyRef != key.Seq {
					if err := skipJSON(d); err != nil {
						return err
					}
				} else if err := files(space, 0); err != nil {
					return err
				}
				fileFields = append(fileFields, [2]int64{start, d.InputOffset()})
				return nil
			case "checkpoint.files":
				start := d.InputOffset()
				if err := files(paged.Checkpoint, 0); err != nil {
					return err
				}
				fileFields = append(fileFields, [2]int64{start, d.InputOffset()})
				return nil
			case "spec.shared_inputs":
				return files(paged.Manifest, 257)
			case "checkpoint.marker":
				var marker contract.FileRef
				if err := d.Decode(&marker); err != nil {
					return err
				}
				return PutCheckpointFile(b, key.Seq, 0, "", marker)
			case "jobs.outputs":
				start := d.InputOffset()
				if err := files(paged.Output, 0); err != nil {
					return err
				}
				j.OutputRef = key.Seq
				fileFields = append(fileFields, [2]int64{start, d.InputOffset()})
				return nil
			case "attempts.kept":
				start := d.InputOffset()
				if err := files(paged.Attempt, 0); err != nil {
					return err
				}
				fileFields = append(fileFields, [2]int64{start, d.InputOffset()})
				a.KeptFiles = key.Seq
				return nil
			case "after.outputs":
				return readEntries(d, func(name string, n uint64) error {
					var source string
					if err := d.Decode(&source); err != nil {
						return err
					}
					return PutMapping(b, key.Seq, n, name, source)
				})
			case "spec.outputs":
				return readEntries(d, func(name string, n uint64) error {
					if err := skipJSON(d); err != nil {
						return err
					}
					k := DeclarationKey(key.Seq, name)
					k.Ordinal = n
					return b.Put(k, 0, int64(len(name)), strings.NewReader(name))
				})
			case "jobs.start_build_wait":
				return d.Decode(&j.StartBuildWait)
			case "pause.reason":
				var reason string
				if err := d.Decode(&reason); err != nil {
					return err
				}
				j.PauseRef = key.Seq
				return write(paged.Key{Space: paged.Pause, Owner: key.Seq}, reason)
			case "jobs.opening":
				// A prepared opening may carry large device and release lists.
				// Keep it on the immutable job until a transition supersedes it.
				j.OriginalOpening = true
				return skipJSON(d)
			case "jobs.reason":
				j.OriginalReason = true
				return d.Decode(&facts.Reason)
			case "jobs.needs_you":
				j.OriginalNeeds = true
				return d.Decode(&facts.NeedsYou)
			case "jobs.diagnostic_code":
				var diag string
				if err := d.Decode(&diag); err != nil {
					return err
				}
				if diag == "infrastructure_retries_exhausted" {
					j.Diagnostic = diag
				} else {
					j.OriginalDiagnostic = true
					facts.Diagnostic = diag
				}
				return nil
			case "attempts.machine":
				var id string
				if err := d.Decode(&id); err != nil {
					return err
				}
				err := tx.QueryRowContext(ctx, "SELECT rowid FROM machines WHERE id=?", id).Scan(&a.MachineRow)
				if errors.Is(err, sql.ErrNoRows) {
					return nil
				}
				return err
			case "attempts.devices":
				if tok, err := d.Token(); err != nil || tok != json.Delim('[') {
					return paged.ErrCorrupt
				}
				for d.More() {
					if err := skipJSON(d); err != nil {
						return err
					}
					a.DeviceCount++
				}
				_, err := d.Token()
				return err
			case "attempts.stop":
				return project("stop", &a.Stop)
			case "jobs.id", "jobs.state", "jobs.revision", "jobs.queued", "jobs.waiting_since", "jobs.front", "jobs.priority", "jobs.notify",
				"jobs.attempt", "jobs.last_granted", "jobs.starts", "jobs.losses", "jobs.infrastructure_retries", "jobs.preemption_count",
				"jobs.planned_stops", "jobs.last_planned_stop", "jobs.pause_revision", "jobs.start_by", "jobs.paused_at", "jobs.start_wait",
				"jobs.last_ram_retry", "jobs.finished_at", "jobs.cancelled_at", "jobs.cancel_acked_at", "jobs.exit_code",
				"jobs.parent", "jobs.piece", "jobs.children", "jobs.pieces_ran",
				"spec.extension_digest", "spec.project", "spec.submission_key", "spec.class", "spec.resumable", "spec.preemptible", "spec.job_priority", "spec.start_by", "spec.start_window",
				"piece.key", "after.job", "after.piece", "pause.until", "pause.parent", "dependency.state", "dependency.job", "dependency.piece", "dependency.execution",
				"checkpoint.attempt", "checkpoint.save_seconds",
				"attempts.ref", "attempts.unsent",
				"attempts.started_at", "attempts.expired_at", "attempts.ended_at", "attempts.release_by",
				"attempts.outcome", "attempts.released", "stop.cause", "stop.at":
				var raw json.RawMessage
				if err := d.Decode(&raw); err != nil {
					return err
				}
				fields[field] = raw
				return nil
			default:
				return skipJSON(d)
			}
		})
		if err != nil {
			return err
		}
		raw, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		return json.Unmarshal(raw, out)
	}
	owner := paged.Key{Space: paged.JobSpec, Owner: key.Seq}
	var control any = &j
	if table == Attempts {
		control = &a
		owner.Space = paged.Attempt
		owner.Seq = 1
	}
	if err := project(table, control); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return paged.ErrCorrupt
	}
	if err := b.Link(owner, 0, key); err != nil {
		return err
	}
	if table == Attempts {
		owner.Seq = 3
		if err := retainWorkerFields(b, key, owner, fileFields); err != nil {
			return err
		}
		owner.Seq = 0
	} else {
		owner.Seq = 2
		if err := retainWorkerFields(b, key, owner, fileFields); err != nil {
			return err
		}
		owner.Seq = 1
		if j.StartBuildWait != nil {
			if err := seedProgress(ctx, tx, b, key, &j); err != nil {
				return err
			}
			facts.StartBuildWait = j.StartBuildWait
			j.StartBuildWait = &BuildWait{}
		}
		if err := PutJobFacts(b, RowNumber(key), References(&j, supersedes), facts); err != nil {
			return err
		}
		j.Spec = ControlSpec(j.Spec)
		if err := j.projectLabels(b, key.Seq); err != nil {
			return err
		}
	}
	if table == Jobs {
		if err := indexDemandJob(b, &j); err != nil {
			return err
		}
	}
	raw, err := encodeControl(control)
	if err != nil {
		return err
	}
	return b.Put(owner, 0, int64(len(raw)), bytes.NewReader(raw))
}

// A checkpoint owns an ordered launch range and a separate retention
// marker. Seed and command publications use the same immutable layout.
// The marker is never a file in the worker's resume directory.
func PutCheckpointFile(b *paged.Batch, owner, n uint64, name string, ref contract.FileRef) error {
	key := paged.Key{Space: paged.Checkpoint, Owner: owner, Ordinal: n}
	file := ManifestFile{Name: name, Ref: ref}
	if n == 0 {
		key.Seq = 1
	} else if err := ExtendLaunchRange(b, key, file, 0); err != nil {
		return err
	}
	raw, err := json.Marshal(file)
	if err != nil {
		return err
	}
	return b.Put(key, 0, int64(len(raw)), bytes.NewReader(raw))
}

// PutOutput indexes both converted and newly committed results. Each
// completion owns one immutable range, even for pieces sharing a spec.
func PutOutput(b *paged.Batch, owner, n uint64, name string, ref contract.FileRef) error {
	nameKey := paged.Key{Space: paged.Name, Owner: owner, Ordinal: n}
	if err := b.Put(nameKey, 0, int64(len(name)), strings.NewReader(name)); err != nil {
		return err
	}
	key := OutputKey(owner, name)
	key.Ordinal = n
	raw, err := json.Marshal(ManifestFile{NameRef: &nameKey, Ref: ref})
	if err != nil {
		return err
	}
	return b.Put(key, 0, int64(len(raw)), bytes.NewReader(raw))
}

func OutputKey(owner uint64, name string) paged.Key {
	sum := sha256.Sum256([]byte(name))
	return paged.Key{Space: paged.Output, Owner: owner, Seq: binary.BigEndian.Uint64(sum[:8])}
}

// PagedAttempt keeps the retained dictionary immutable across stop orders.
type PagedAttempt struct {
	Attempt
	MachineRow  int64  `json:"machine_row,omitempty"`
	KeptFiles   uint64 `json:"kept_files,omitempty"`
	KeptRef     uint64 `json:"kept_ref,omitempty"`
	DeviceCount int    `json:"device_count,omitempty"`
}

// Walk only the indexed live bit. Seed controls are superseded by the
// first write to that job or attempt, independently of retained history.
func NextLiveAttempt(v *paged.View, after paged.Key) (paged.Key, paged.Key, error) {
	return nextLive(v, after, Attempts, paged.Key{Space: paged.Attempt})
}

func NextLiveJob(v *paged.View, after paged.Key) (paged.Key, paged.Key, error) {
	return nextLive(v, after, Jobs, paged.Key{Space: paged.JobSpec, Seq: 1})
}

// LiveJobData is the data key NextLiveJob yields for a job row.
func LiveJobData(v *paged.View, row int64) (paged.Key, error) {
	key := columnKey(Jobs, row, 2)
	projection := paged.Key{Space: paged.JobSpec, Owner: uint64(row) ^ signBit, Seq: 1}
	index, err := v.Seek(projection)
	if err != nil && err != io.EOF {
		return paged.Key{}, err
	}
	if index.Key == projection {
		key = projection
	}
	return key, nil
}

// DataDigest is the content digest of a job's data record, which changes
// whenever the job does.
func DataDigest(v *paged.View, data paged.Key) ([32]byte, error) {
	r, err := v.Seek(data)
	if err == nil && r.Key != data {
		err = paged.ErrMissing
	}
	return r.Digest, err
}

func nextLive(v *paged.View, after paged.Key, table string, projection paged.Key) (paged.Key, paged.Key, error) {
	one := binary.LittleEndian.AppendUint64(nil, 1)
	first := lookupKey(columnKey(table, math.MinInt64, 4), sha256.Sum256(one))
	var r paged.Record
	var err error
	if after == (paged.Key{}) {
		r, err = v.Seek(first)
	} else {
		r, err = v.Next(after)
	}
	if err != nil {
		return paged.Key{}, paged.Key{}, err
	}
	if r.Space != first.Space || r.Owner != first.Owner || r.Seq != first.Seq {
		return paged.Key{}, paged.Key{}, io.EOF
	}
	equal, err := v.EqualInput(r.Key, one)
	if err != nil {
		return paged.Key{}, paged.Key{}, err
	}
	if !equal || r.Attribute != int64(slices.Index(storageClasses, "integer")) {
		return r.Key, paged.Key{}, nil
	}
	key := columnKey(table, int64(r.Ordinal^signBit), 2)
	projection.Owner = r.Ordinal
	index, err := v.Seek(projection)
	if err != nil && err != io.EOF {
		return paged.Key{}, paged.Key{}, err
	}
	if index.Key == projection {
		key = projection
	}
	return r.Key, key, nil
}

// A range is identified by the same owner, group and index as its
// immutable file rows, independent of the order of other groups.
func LaunchRangeKey(files paged.Key) paged.Key {
	return paged.Key{Space: paged.LaunchFiles, Owner: files.Owner, Seq: files.Seq, Ordinal: uint64(files.Space)}
}

// LaunchRange keeps disk admission independent of manifest size. The
// shared range includes every shared name. Each overlay records exactly
// which of those bytes it supersedes for the effective piece.
type LaunchRange struct {
	launch.Range
	FileBytes, Shadowed uint64
	InputFilters        []byte       `json:",omitempty"`
	InputPages          uint64       `json:",omitempty"`
	Inputs              []CacheInput `json:",omitempty"`
}

// The same immutable range owns launch bytes and cache references.
// Hashes of destination names keep overlays exact without carrying paths.
type CacheInput struct {
	Name string
	Key  string
}

func InputPageKey(files paged.Key, page uint64) paged.Key {
	k := LaunchRangeKey(files)
	k.Ordinal |= page << 16
	return k
}

func ExtendLaunchRange(b *paged.Batch, key paged.Key, file ManifestFile, shadowed int64) error {
	v := b.View()
	index := LaunchRangeKey(key)
	var raw bytes.Buffer
	var r LaunchRange
	if err := v.Copy(index, &raw); err != nil {
		if !errors.Is(err, paged.ErrMissing) {
			return err
		}
	} else if err := json.Unmarshal(raw.Bytes(), &r); err != nil {
		return err
	}
	if err := r.add(b, key, file, shadowed); err != nil {
		return err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return b.Put(index, 0, int64(len(data)), bytes.NewReader(data))
}

func (r *LaunchRange) add(b *paged.Batch, key paged.Key, file ManifestFile, shadowed int64) error {
	v := b.View()
	size, digest := int64(len(file.Name)), sha256.Sum256([]byte(file.Name))
	if file.NameRef != nil {
		rec, err := v.Seek(*file.NameRef)
		if err != nil || rec.Key != *file.NameRef {
			return errors.Join(paged.ErrCorrupt, err)
		}
		size, digest = rec.Size, rec.Digest
	}
	r.FileBytes += min(uint64(max(0, file.Ref.SizeBytes)), math.MaxUint64-r.FileBytes)
	r.Shadowed += min(uint64(max(0, shadowed)), math.MaxUint64-r.Shadowed)
	if err := r.Add(size, digest, file.Ref); err != nil {
		return err
	}
	if key.Space != paged.Checkpoint {
		r.Inputs = append(r.Inputs, CacheInput{hex.EncodeToString(digest[:]), contract.FileKey(file.Ref)})
		if len(r.Inputs) == 128 {
			raw, err := json.Marshal(r.Inputs)
			if err != nil {
				return err
			}
			r.InputPages++
			// A fixed-size filter can rule a page out. A hit always requires an
			// exact key comparison in the reducer.
			var filter [256]byte
			for _, input := range r.Inputs {
				inputBits(filter[:], input.Key, true)
			}
			r.InputFilters = append(r.InputFilters, filter[:]...)
			if err := b.Put(InputPageKey(key, r.InputPages), 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
				return err
			}
			r.Inputs = nil
		}
	}
	return nil
}

func inputBits(filter []byte, key string, insert bool) bool {
	h := sha256.Sum256([]byte(key))
	for i := 0; i < 8; i += 2 {
		n := binary.BigEndian.Uint16(h[i:]) % 2048
		mask := byte(1 << (n % 8))
		if insert {
			filter[n/8] |= mask
		} else if filter[n/8]&mask == 0 {
			return false
		}
	}
	return true
}

func (r *LaunchRange) MayContain(page uint64, keys map[string]bool) bool {
	if page == 0 || page > uint64(len(r.InputFilters)/256) {
		return true
	}
	filter := r.InputFilters[(page-1)*256 : page*256]
	for key := range keys {
		if inputBits(filter, key, false) {
			return true
		}
	}
	return false
}
