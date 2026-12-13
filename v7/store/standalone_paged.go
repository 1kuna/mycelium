package store

import (
	"bytes"
	"context"
	"crypto/sha256"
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
		return paged.Key{}, paged.ErrMissing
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
	return t.fail(t.change(table, row, id, "delete"))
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

func (t *PagedTx) Ledger(job string, e contract.LedgerEntry) error {
	raw, err := json.Marshal(ledgerRow{At: e.At, Attempt: e.Attempt, Machine: e.Machine, Session: e.Session, Kind: e.Kind, Reason: e.Reason, State: e.State})
	if err != nil {
		return err
	}
	_, err = t.Append(Ledger, int64(len(raw)), bytes.NewReader(raw), job)
	return err
}

func (t *PagedTx) PutJob(j *Job, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return t.Put(Jobs, j.ID, int64(len(raw)), bytes.NewReader(raw), j.Spec.Project, int64(live(!j.State.Terminal())), nanos(j.FinishedAt))
}

func (t *PagedTx) PutCompletion(j *Job, out contract.WebhookOutcome) error {
	var finished any
	if j.State.Terminal() && j.FinishedAt != nil {
		finished = webhookTimeKey(*j.FinishedAt)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return t.Put(CompletionDeliveries, j.ID, int64(len(raw)), bytes.NewReader(raw), j.Spec.Project+"/"+j.Notify, finished)
}

func RowNumber(after paged.Key) int64 { return int64(after.Seq ^ signBit) }
func (t *PagedTx) Ordinal() uint64    { return uint64(t.ordinal) }

// Keep the exact source cell for seal verification and old history. Build
// a separate control projection while streaming the seed, so even the first
// short cancellation never has to decode a legacy manifest in one step.
// Positive source rowids occupy the upper half of the reference space.
// New specs use the lower half (their signed queue sequence).
type ManifestFile struct {
	Name string
	Ref  contract.FileRef
}

// ControlSpec is the complete set of immutable scalar inputs used by
// job transitions. Bulk execution fields remain on the immutable source,
// even when a future version adds another dictionary to the spec.
func ControlSpec(spec contract.Spec) contract.Spec {
	out := contract.Spec{Project: spec.Project, SubmissionKey: spec.SubmissionKey,
		Class: spec.Class, StartBy: spec.StartBy, StartWindow: spec.StartWindow, Resumable: spec.Resumable}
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

type InputMapping struct{ Destination, Source string }

func DeclarationKey(owner uint64, name string) paged.Key {
	k := OutputKey(owner, name)
	k.Space = paged.Declaration
	return k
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

func indexControl(b *paged.Batch, key paged.Key, table string) error {
	if key.Seq < signBit {
		return paged.ErrBase
	}
	d := json.NewDecoder(b.View().Reader(key))
	var compact bytes.Buffer
	write := func(k paged.Key, value any) error {
		data, err := json.Marshal(value)
		if err != nil {
			return err
		}
		return b.Put(k, 0, int64(len(data)), bytes.NewReader(data))
	}
	var object func(string) error
	object = func(section string) error {
		if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
			return paged.ErrCorrupt
		}
		compact.WriteByte('{')
		for first := true; d.More(); first = false {
			tok, err := d.Token()
			if err != nil {
				return err
			}
			field := tok.(string)
			if !first {
				compact.WriteByte(',')
			}
			name, _ := json.Marshal(field)
			compact.Write(name)
			compact.WriteByte(':')
			switch {
			case section == Jobs && (field == "spec" || field == "checkpoint" || field == "dependency" || field == "pause"):
				if err := object(field); err != nil {
					return err
				}
			case section == "spec" && field == "after":
				if err := object("after"); err != nil {
					return err
				}
			case section == "spec" && (field == "outputs" || field == "shared_inputs"), section == "after" && field == "outputs",
				section == Attempts && field == "kept", section == Jobs && field == "outputs", field == "files":
				err := readEntries(d, func(name string, n uint64) error {
					k := paged.Key{Space: paged.Manifest, Owner: key.Seq, Ordinal: n}
					switch {
					case field == "shared_inputs":
						ref, err := readArchive(d)
						if err != nil || ref.SHA256 == "" {
							return err
						}
						k.Seq = 3
						return write(k, ManifestFile{Name: name, Ref: ref})
					case section == "after":
						var source string
						if err := d.Decode(&source); err != nil {
							return err
						}
						k.Space = paged.Mapping
						return write(k, InputMapping{name, source})
					case section == "spec" && field == "outputs":
						if err := skipJSON(d); err != nil {
							return err
						}
						k = DeclarationKey(key.Seq, name)
						k.Ordinal = n
						return write(k, name)
					case section == Attempts:
						k.Space = paged.Attempt
					case section == "checkpoint":
						k.Seq = 1
					case section == "dependency":
						k.Seq = 2
					case section == Jobs:
						k = OutputKey(key.Seq, name)
						k.Ordinal = n
					}
					file := ManifestFile{Name: name}
					if err := d.Decode(&file.Ref); err != nil {
						return err
					}
					return write(k, file)
				})
				if err != nil {
					return err
				}
				compact.WriteString("null")
			case section == "pause" && field == "reason", section == "spec" && !slices.Contains([]string{"project", "submission_key", "class", "resumable", "start_by", "start_window", "fan_out"}, field):
				if err := skipJSON(d); err != nil {
					return err
				}
				compact.WriteString("null")
			default:
				var raw json.RawMessage
				if err := d.Decode(&raw); err != nil {
					return err
				}
				compact.Write(raw)
			}
		}
		compact.WriteByte('}')
		_, err := d.Token()
		return err
	}
	if err := object(table); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return paged.ErrCorrupt
	}
	if table == Attempts {
		var a PagedAttempt
		if err := json.Unmarshal(compact.Bytes(), &a); err != nil {
			return err
		}
		a.KeptRef = key.Seq
		return write(paged.Key{Space: paged.Attempt, Owner: key.Seq}, a)
	}
	var j Job
	if err := json.Unmarshal(compact.Bytes(), &j); err != nil {
		return err
	}
	k := paged.Key{Space: paged.JobSpec, Owner: key.Seq}
	// Keep the exact input available to response/launch readers, even
	// after the first control mutation replaces the source cell.
	if err := b.Link(k, 0, key); err != nil {
		return err
	}
	j.Spec = ControlSpec(j.Spec)
	k.Seq = 1
	return write(k, j)
}

func OutputKey(owner uint64, name string) paged.Key {
	sum := sha256.Sum256([]byte(name))
	return paged.Key{Space: paged.Output, Owner: owner, Seq: binary.BigEndian.Uint64(sum[:8])}
}

// PagedAttempt keeps the retained dictionary immutable across stop orders.
type PagedAttempt struct {
	Attempt
	KeptRef uint64 `json:"kept_ref,omitempty"`
}

// NextLiveAttempt walks the indexed live bit. History for released grants
// can grow independently of the live set and consumes no command steps.
func NextLiveAttempt(v *paged.View, after paged.Key) (paged.Key, paged.Key, error) {
	one := binary.LittleEndian.AppendUint64(nil, 1)
	first := lookupKey(columnKey(Attempts, math.MinInt64, 4), sha256.Sum256(one))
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
	match := matchBytes{want: one}
	if err := v.Copy(r.Key, &match); err != nil {
		return paged.Key{}, paged.Key{}, err
	}
	if match.mismatch || len(match.want) != 0 || r.Attribute != int64(slices.Index(storageClasses, "integer")) {
		return r.Key, paged.Key{}, nil
	}
	key := columnKey(Attempts, int64(r.Ordinal^signBit), 2)
	data, err := v.Seek(key)
	if err != nil || data.Key != key {
		return paged.Key{}, paged.Key{}, errors.Join(err, paged.ErrCorrupt)
	}
	if data.Size > InlineLimit {
		projection := paged.Key{Space: paged.Attempt, Owner: r.Ordinal}
		index, err := v.Seek(projection)
		if err != nil && err != io.EOF {
			return paged.Key{}, paged.Key{}, err
		}
		if index.Key == projection {
			key = projection
		}
	}
	return r.Key, key, nil
}
