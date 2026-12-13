package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The original spool is immutable and verified by begin. Sort only its
// file dictionary on disk, retaining the small typed part of the spec.
// SQLite's empty filename creates a private file removed on close.
type submissionInput struct {
	*admission
	files                    *sql.DB
	count                    uint64
	legacy                   string
	declared, mapped, shared []string
}

func (s *submissionInput) close() {
	if s.files != nil {
		s.files.Close()
		s.files = nil
	}
}

func (s *submissionInput) readFiles(ctx context.Context, d *json.Decoder, source *io.LimitedReader) error {
	tok, err := d.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		s.close()
		return nil
	}
	if tok != json.Delim('{') {
		return command.ErrFormat
	}
	if s.files == nil {
		s.files, err = sql.Open("sqlite", "")
		if err != nil {
			return err
		}
		s.files.SetMaxOpenConns(1)
		if _, err := s.files.ExecContext(ctx, "PRAGMA cache_size=-2048; PRAGMA max_page_count=65536; CREATE TABLE files(name BLOB PRIMARY KEY, ref BLOB NOT NULL) WITHOUT ROWID"); err != nil {
			return err
		}
	}
	tx, err := s.files.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	insert, err := tx.PrepareContext(ctx, "INSERT OR REPLACE INTO files VALUES(?,?)")
	if err != nil {
		return err
	}
	defer insert.Close()
	for d.More() {
		source.N = 2 * paged.PageSize
		name, err := d.Token()
		if err != nil {
			return err
		}
		var ref contract.FileRef
		if err := d.Decode(&ref); err != nil {
			return err
		}
		raw, err := json.Marshal(ref)
		if err != nil {
			return err
		}
		if len(name.(string))+len(raw) > paged.PageSize {
			return paged.ErrBusy
		}
		if _, err := insert.ExecContext(ctx, []byte(name.(string)), raw); err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	return tx.Commit()
}

// Insert the ordered dictionary at the exact encoding/json field position.
// Both identities include all files, even those overridden by a piece.
func splitManifest(value any) ([]byte, []byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, nil, err
	}
	marker, _ := json.Marshal(manifestMarker())
	start := bytes.Index(data, marker)
	if start < 0 {
		return nil, nil, command.ErrFormat
	}
	return data[:start+1], data[start+len(marker)-1:], nil
}

func manifestMarker() contract.FileManifest {
	return contract.FileManifest{"\x00": {SHA256: "manifest"}}
}

func (s *submissionInput) identities(ctx context.Context, r contract.SubmitRequest) ([32]byte, error) {
	if s.files != nil {
		if err := s.files.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM files)").Scan(&s.count); err != nil {
			return [32]byte{}, err
		}
	}
	s.admission = foldSubmission(r)
	if s.count == 0 {
		if r.Spec.SubmissionKey != "" {
			s.legacy = author.LegacyFingerprint(s.submitted)
		}
		s.close()
		raw, err := json.Marshal(r)
		return sha256.Sum256(append([]byte("submit/"), raw...)), err
	}
	r.Spec.Files = manifestMarker()
	left, right, err := splitManifest(r)
	if err != nil {
		return [32]byte{}, err
	}
	folded := s.submitted
	folded.SubmissionKey, folded.AuthoringOrigin, folded.Files = "", "", manifestMarker()
	start, end, err := splitManifest(folded)
	if err != nil {
		return [32]byte{}, err
	}
	semantic, fp := sha256.New(), sha256.New()
	io.WriteString(semantic, "submit/")
	semantic.Write(left)
	fp.Write(start)
	writers := []io.Writer{semantic, fp}
	legacy := sha256.New()
	var suffix []byte
	if r.Spec.SubmissionKey != "" {
		spec := s.submitted
		spec.Files = manifestMarker()
		raw, err := author.LegacySubmissionJSON(spec)
		if err != nil {
			return [32]byte{}, err
		}
		prefix, tail, err := splitManifest(json.RawMessage(raw))
		if err != nil {
			return [32]byte{}, err
		}
		legacy.Write(prefix)
		suffix = tail
		writers = append(writers, legacy)
	}
	both := io.MultiWriter(writers...)
	rows, err := s.files.QueryContext(ctx, "SELECT name,ref FROM files ORDER BY name")
	if err != nil {
		return [32]byte{}, err
	}
	defer rows.Close()
	s.count = 0
	for rows.Next() {
		var name string
		var raw []byte
		if err := rows.Scan(&name, &raw); err != nil {
			return [32]byte{}, err
		}
		if s.count > 0 {
			io.WriteString(both, ",")
		}
		key, _ := json.Marshal(name)
		both.Write(key)
		io.WriteString(both, ":")
		both.Write(raw)
		s.count++
		if s.submitted.After != nil {
			if _, overlap := s.submitted.After.Outputs[name]; overlap {
				s.preflight = fieldErr(contract.CodeRequestInvalid, "after", "after input "+name+" overlaps a job file")
			}
		}
		if rest, ok := strings.CutPrefix(name, piecePrefix); ok && folded.FanOut != nil {
			key, dest, _ := strings.Cut(rest, "/")
			if r.QueueReplicas || dest == "" || pieceNumber(folded.FanOut, key) == 0 {
				s.preflight = fieldErr(contract.CodeRequestInvalid, "files", "invalid stored piece file "+name)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return [32]byte{}, err
	}
	semantic.Write(right)
	fp.Write(end)
	if suffix != nil {
		legacy.Write(suffix)
		s.legacy = hex.EncodeToString(legacy.Sum(nil))
	}
	s.fp = hex.EncodeToString(fp.Sum(nil))
	if r.QueueReplicas {
		s.fp = replicaPrefix + "queue:" + s.fp
	}
	return [32]byte(semantic.Sum(nil)), nil
}

func pieceNumber(f *contract.FanOut, key string) uint64 {
	for i, p := range f.Pieces {
		if p.Key == key {
			return uint64(i + 1)
		}
	}
	return 0
}

func decodeSubmission(ctx context.Context, in command.Input, fields []byte, body io.Reader) (*adminCommand, error) {
	// Check the exact bytes decoded, including padding, even if the
	// underlying ReaderAt changes after the transport pass.
	h := sha256.New()
	h.Write(fields)
	source := &io.LimitedReader{R: io.TeeReader(body, h), N: 32 * paged.PageSize}
	d := json.NewDecoder(source)
	d.DisallowUnknownFields()
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, command.ErrFormat
	}
	s := new(submissionInput)
	keep := false
	defer func() {
		if !keep {
			s.close()
		}
	}()
	var compact bytes.Buffer
	compact.WriteByte('{')
	for d.More() {
		source.N = 32 * paged.PageSize
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		key := token.(string)
		if strings.EqualFold(key, "files") {
			if err := s.readFiles(ctx, d, source); err != nil {
				return nil, err
			}
			continue
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil {
			return nil, err
		}
		if compact.Len()+len(raw)+len(key) > 32*paged.PageSize {
			return nil, paged.ErrBusy
		}
		if compact.Len() > 1 {
			compact.WriteByte(',')
		}
		name, _ := json.Marshal(key)
		compact.Write(name)
		compact.WriteByte(':')
		compact.Write(raw)
	}
	if _, err := d.Token(); err != nil {
		return nil, command.ErrFormat
	}
	// Do not let the JSON decoder grow a buffer for arbitrary trailing
	// whitespace or a second value.
	padding := io.MultiReader(d.Buffered(), source.R)
	buf := make([]byte, paged.PageSize)
	for {
		n, err := padding.Read(buf)
		if len(bytes.Trim(buf[:n], " \r\n\t")) != 0 {
			return nil, command.ErrFormat
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if [32]byte(h.Sum(nil)) != in.Digest {
		return nil, command.ErrIntegrity
	}
	compact.WriteByte('}')
	var req contract.SubmitRequest
	spec := json.NewDecoder(&compact)
	spec.DisallowUnknownFields()
	if err := spec.Decode(&req.Spec); err != nil {
		return nil, err
	}
	req.NotifyTarget = string(fields[:in.Lengths[0]])
	req.QueueReplicas = in.Op == command.QueueReplicas
	if in.Op == command.SubmitNotify && req.NotifyTarget == "" {
		return nil, command.ErrFormat
	}
	digest, err := s.identities(ctx, req)
	if err != nil {
		return nil, err
	}
	// Validate the bounded request once per opening of the verified spool.
	// A bound key still wins over preflight errors in start.
	s.spec, err = prepare(s.submitted)
	s.preflight = contract.ValidationErrors(s.preflight, err)
	s.declared = slices.Sorted(maps.Keys(s.submitted.Outputs))
	s.shared = slices.Sorted(maps.Keys(s.submitted.SharedInputs))
	if s.submitted.After != nil {
		s.mapped = slices.Sorted(maps.Keys(s.submitted.After.Outputs))
	}
	keep = true
	return &adminCommand{op: in.Op, semantic: digest, value: s}, nil
}

// Scan a single ordered entry. A step can always resume by the last
// complete name without walking the prefix or retaining a SQL cursor.
func (s *submissionInput) nextFile(after string, first bool) (string, contract.FileRef, error) {
	var raw []byte
	var name string
	var ref contract.FileRef
	query := "SELECT name,ref FROM files WHERE name>? ORDER BY name LIMIT 1"
	if first {
		query = "SELECT name,ref FROM files WHERE name>=? ORDER BY name LIMIT 1"
	}
	err := s.files.QueryRow(query, []byte(after)).Scan(&name, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ref, io.EOF
	}
	if err != nil {
		return "", ref, err
	}
	return name, ref, json.Unmarshal(raw, &ref)
}

// A job and all its historical versions name one immutable spec. A piece
// adds only its declared ordinal. Its command is derived on projection.
type pagedJob struct {
	store.Job
	PauseRef      uint64 `json:"pause_ref,omitempty"`
	SpecRef       uint64 `json:"spec_ref,omitempty"`
	DependencyRef uint64 `json:"dependency_ref,omitempty"`
	PieceNumber   uint64 `json:"piece_number,omitempty"`
}

// Readers outside the writer can expand immutable values. Command
// transitions only have to decode the small control row.
func loadJob(v *paged.View, id string) (*pagedJob, error) {
	j, err := loadControl(v, id)
	if err != nil {
		return nil, err
	}
	if j.SpecRef != 0 {
		key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
		var spec contract.Spec
		if j.SpecRef >= 1<<63 {
			var source store.Job
			if err := readJSON(v, key, &source); err != nil {
				return nil, err
			}
			spec = source.Spec
			spec.Files = nil
			j.Outputs = source.Outputs
			if source.Pause != nil && j.Pause != nil && source.PauseRevision == j.PauseRevision {
				j.Pause.Reason = source.Pause.Reason
			}
			if source.Checkpoint != nil && j.Checkpoint != nil {
				j.Checkpoint.Files = source.Checkpoint.Files
			}
			if source.Dependency != nil && j.Dependency != nil {
				j.Dependency.Files = source.Dependency.Files
			}
		} else if err := readJSON(v, key, &spec); err != nil {
			return nil, err
		}
		if j.PieceNumber != 0 {
			if spec.FanOut == nil || j.PieceNumber > uint64(len(spec.FanOut.Pieces)) {
				return nil, paged.ErrCorrupt
			}
			p := spec.FanOut.Pieces[j.PieceNumber-1]
			if p.Key != j.Piece {
				return nil, paged.ErrCorrupt
			}
			spec = pieceSpec(spec, p)
		}
		j.Spec = spec
	}
	if j.PauseRef != 0 && j.Pause != nil {
		if err := readJSON(v, paged.Key{Space: paged.Pause, Owner: j.PauseRef}, &j.Pause.Reason); err != nil {
			return nil, err
		}
	}
	if j.DependencyRef != 0 {
		if j.Dependency == nil {
			return nil, paged.ErrCorrupt
		}
		j.Dependency.Files = contract.FileManifest{}
		cursor := fileCursor{key: paged.Key{Space: paged.Dependency, Owner: j.DependencyRef}}
		for {
			if err := cursor.advance(v); err != nil {
				return nil, err
			}
			if !cursor.valid {
				break
			}
			j.Dependency.Files[cursor.file.Name] = cursor.file.Ref
		}
	}
	return j, nil
}

func loadControl(v *paged.View, id string) (*pagedJob, error) {
	var j pagedJob
	k, err := store.PagedData(v, store.Jobs, id)
	if err != nil {
		return nil, err
	}
	record, err := v.Seek(k)
	if err != nil || record.Key != k {
		return nil, errors.Join(err, paged.ErrCorrupt)
	}
	if record.Size > store.InlineLimit {
		index := paged.Key{Space: paged.JobSpec, Owner: k.Seq, Seq: 1}
		projection, err := v.Seek(index)
		if err != nil && err != io.EOF {
			return nil, err
		}
		if projection.Key == index {
			j.SpecRef = k.Seq
			k = index
		}
	}
	if err := readJSON(v, k, &j); err != nil {
		return nil, err
	}
	if j.ID != id {
		return nil, paged.ErrCorrupt
	}
	return &j, nil
}

type fileCursor struct {
	key   paged.Key
	file  store.ManifestFile
	valid bool
}

func (it *fileCursor) advance(v *paged.View) error {
	r, err := v.Next(it.key)
	it.valid = false
	if err == io.EOF || err == nil && (r.Space != it.key.Space || r.Owner != it.key.Owner || r.Seq != it.key.Seq) {
		return nil
	}
	if err != nil {
		return err
	}
	it.key = r.Key
	it.valid = true
	return readJSON(v, it.key, &it.file)
}

// streamFiles merges two already ordered ranges. The parent sees all
// names, including the original qualified names of the piece files.
func (j *pagedJob) streamFiles(v *paged.View, visit func(string, contract.FileRef) error) error {
	if j.SpecRef == 0 {
		for _, name := range slices.Sorted(maps.Keys(j.Spec.Files)) {
			if err := visit(name, j.Spec.Files[name]); err != nil {
				return err
			}
		}
		return nil
	}
	shared := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.SpecRef}}
	if err := shared.advance(v); err != nil {
		return err
	}
	if j.PieceNumber == 0 {
		for shared.valid {
			if err := visit(shared.file.Name, shared.file.Ref); err != nil {
				return err
			}
			if err := shared.advance(v); err != nil {
				return err
			}
		}
		if j.Spec.FanOut != nil && j.SpecRef < 1<<63 {
			for i, p := range j.Spec.FanOut.Pieces {
				it := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.SpecRef, Seq: uint64(i + 1)}}
				for {
					if err := it.advance(v); err != nil {
						return err
					}
					if !it.valid {
						break
					}
					if err := visit(piecePrefix+p.Key+"/"+it.file.Name, it.file.Ref); err != nil {
						return err
					}
				}
			}
		}
		return nil
	}
	overlay := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.SpecRef, Seq: j.PieceNumber}}
	if err := overlay.advance(v); err != nil {
		return err
	}
	for shared.valid || overlay.valid {
		it := &shared
		if overlay.valid && (!shared.valid || overlay.file.Name <= shared.file.Name) {
			it = &overlay
			if shared.valid && overlay.file.Name == shared.file.Name {
				if err := shared.advance(v); err != nil {
					return err
				}
			}
		}
		if err := visit(it.file.Name, it.file.Ref); err != nil {
			return err
		}
		if err := it.advance(v); err != nil {
			return err
		}
	}
	return nil
}

// One selected output can involve two collision buckets. The continuation
// records both positions and never buffers the previously matched files.
type selection struct {
	Ordinal  uint64
	Declared bool
	After    paged.Key
	Missing  string
}

func (s *jobStep) mapping(j *pagedJob, n uint64) (store.InputMapping, bool, error) {
	if j.SpecRef == 0 {
		// Inline specs fit one control page.
		outputs := j.Spec.After.Outputs
		if n >= uint64(len(outputs)) {
			return store.InputMapping{}, false, nil
		}
		name := slices.Sorted(maps.Keys(outputs))[n]
		return store.InputMapping{Destination: name, Source: outputs[name]}, true, nil
	}
	var m store.InputMapping
	err := readJSON(s.v, paged.Key{Space: paged.Mapping, Owner: j.SpecRef, Ordinal: n + 1}, &m)
	if errors.Is(err, paged.ErrMissing) {
		return m, false, nil
	}
	return m, err == nil, err
}

// Probe exactly one entry. Even a collision resumes from the next key.
func (s *jobStep) probe(key paged.Key, name string) (contract.FileRef, bool, bool, error) {
	var file store.ManifestFile
	cursor := s.Selection
	if cursor.After == (paged.Key{}) {
		cursor.After = key
	}
	r, err := s.v.Next(cursor.After)
	if err == io.EOF || err == nil && (r.Space != key.Space || r.Owner != key.Owner || r.Seq != key.Seq) {
		cursor.After = paged.Key{}
		return file.Ref, false, true, nil
	}
	if err != nil {
		return file.Ref, false, false, err
	}
	if key.Space == paged.Declaration {
		err = readJSON(s.v, r.Key, &file.Name)
	} else {
		err = readJSON(s.v, r.Key, &file)
	}
	if err != nil {
		return file.Ref, false, false, err
	}
	if file.Name != name {
		cursor.After = r.Key
		return file.Ref, false, false, nil
	}
	cursor.After = paged.Key{}
	return file.Ref, true, true, nil
}

// Validate the complete mapping even if a result is missing. Selected
// files are private until the existing resolution logic accepts the edge.
func (s *jobStep) selectNext(j, producer, source *pagedJob, validate bool) (bool, error) {
	c := s.Selection
	m, more, err := s.mapping(j, c.Ordinal)
	if err != nil || !more {
		return !more, err
	}
	if validate && !c.Declared {
		name := m.Source
		if producer.Spec.FanOut != nil && j.Spec.After.Piece == "" {
			_, name, _ = strings.Cut(name, "/")
		}
		_, ok := producer.Spec.Outputs[name]
		if producer.SpecRef != 0 {
			var done bool
			_, ok, done, err = s.probe(store.DeclarationKey(producer.SpecRef, name), name)
			if err != nil || !done {
				return false, err
			}
		}
		if !ok {
			return false, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after output %q is not declared by the producer", m.Source))
		}
		c.Declared = true
	}
	if source != nil && source.State == contract.StateSucceeded && c.Missing == "" {
		ref, ok := source.Outputs[m.Source]
		if source.SpecRef >= 1<<63 {
			var done bool
			ref, ok, done, err = s.probe(store.OutputKey(source.SpecRef, m.Source), m.Source)
			if err != nil || !done {
				return false, err
			}
		}
		if !ok {
			c.Missing = m.Source
		} else {
			key := paged.Key{Space: paged.Work, Owner: selectedFiles, Seq: s.DependencyRef, Ordinal: c.Ordinal + 1}
			if err := putJSON(s.tx.Batch(), key, store.ManifestFile{Name: m.Destination, Ref: ref}); err != nil {
				return false, err
			}
		}
	}
	c.Declared = false
	c.Ordinal++
	return false, nil
}

func (s *jobStep) startAttach(ref uint64) {
	s.ResumePhase, s.Phase = s.Phase, jobAttach
	s.After = paged.Key{Space: paged.Work, Owner: selectedFiles, Seq: ref}
}

func (s *jobStep) attach() error {
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != paged.Work || r.Owner != selectedFiles || r.Seq != s.After.Seq) {
		s.Phase = s.ResumePhase
		s.After = paged.Key{}
		return nil
	}
	if err != nil {
		return err
	}
	var file store.ManifestFile
	if err := readJSON(s.v, r.Key, &file); err != nil {
		return err
	}
	if err := s.see(file.Ref); err != nil {
		return err
	}
	s.After = r.Key
	return s.tx.Batch().Link(paged.Key{Space: paged.Dependency, Owner: r.Seq, Ordinal: r.Ordinal}, 0, r.Key)
}
