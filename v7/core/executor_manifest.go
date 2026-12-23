package core

import (
	"bufio"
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
	"slices"
	"strings"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The original spool is immutable and verified by begin. Sort only its
// file dictionary on disk, retaining the small typed part of the spec.
// SQLite's empty filename creates a private file removed on close.
type submissionInput struct {
	*admission
	extension                *contract.Extension
	files                    *sql.DB
	count, pages, groups     uint64
	encoded                  string
	declared, mapped, shared []string
}

// Bind once to the exact base. A replayed submission key takes precedence
// over registration and compilation failures, just as in Queue.Submit.
func (s *submissionInput) bindRegistration(v *paged.View, registered *extensionRows) error {
	ext, err := resolveExtension(&s.spec, func(name, version string) (string, error) {
		if version == "" {
			return store.LatestRegistration(v, name)
		}
		return registered.digest(v, name, version)
	}, func(digest string) (*contract.Extension, error) { return demandExtension(v, digest) })
	if errors.Is(err, paged.ErrMissing) {
		err = unknownExtension(s.spec)
	}
	var api *contract.APIError
	if err != nil && !errors.As(err, &api) {
		return err
	}
	s.extension = ext
	if err == nil && !s.request.Replicas {
		_, err = environment.Variants(s.spec, ext)
	}
	s.preflight = contract.ValidationErrors(s.preflight, err)
	return nil
}

func (s *submissionInput) close() {
	if s.files != nil {
		s.files.Close()
		s.files = nil
	}
}

// Each dictionary gets an independent ordered key space. The main input
// and nested archives use the same decoder and canonical file encoding.
func (s *submissionInput) readFiles(ctx context.Context, d *json.Decoder, source *io.LimitedReader, group uint64) error {
	tok, err := d.Token()
	if err != nil {
		return err
	}
	if err := s.openFiles(ctx); err != nil {
		return err
	}
	if tok == nil {
		_, err = s.files.ExecContext(ctx, "DELETE FROM files WHERE g=?", group)
		return err
	}
	if tok != json.Delim('{') {
		return command.ErrFormat
	}
	tx, err := s.files.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	insert, err := tx.PrepareContext(ctx, "INSERT OR REPLACE INTO files VALUES(?,?,?)")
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
		if len(name.(string))+len(raw) > 2*paged.PageSize {
			return fmt.Errorf("%w: manifest entry exceeds its budget", paged.ErrBusy)
		}
		if _, err := insert.ExecContext(ctx, group, []byte(name.(string)), raw); err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *submissionInput) openFiles(ctx context.Context) (err error) {
	if s.files != nil {
		return nil
	}
	if s.files, err = sql.Open("sqlite", ""); err != nil {
		return err
	}
	s.files.SetMaxOpenConns(1)
	_, err = s.files.ExecContext(ctx, "PRAGMA cache_size=-2048; PRAGMA max_page_count=65536; CREATE TABLE files(g INTEGER, name BLOB, ref BLOB NOT NULL, PRIMARY KEY(g,name)) WITHOUT ROWID")
	return err
}

// readInputs moves the uploaded files in an inputs map beside those of a
// files map. The rest of the map stays in the typed request.
func (s *submissionInput) readInputs(ctx context.Context, d *json.Decoder, source *io.LimitedReader) ([]byte, error) {
	tok, err := d.Token()
	if err != nil || tok == nil {
		return []byte("null"), err
	}
	if tok != json.Delim('{') {
		return nil, command.ErrFormat
	}
	if err := s.openFiles(ctx); err != nil {
		return nil, err
	}
	tx, err := s.files.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rest, size := map[string]contract.Input{}, 0
	for d.More() {
		source.N = 32 * paged.PageSize
		tok, err := d.Token()
		if err != nil {
			return nil, err
		}
		var raw json.RawMessage
		var in contract.Input
		if err := d.Decode(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, err
		}
		name := tok.(string)
		ref, isFile := in.File()
		if !isFile {
			if size += len(name) + len(raw); size > 32*paged.PageSize {
				return nil, fmt.Errorf("%w: compact manifest exceeds its budget", paged.ErrBusy)
			}
			rest[name] = in
			continue
		}
		raw, err = json.Marshal(ref)
		if err != nil {
			return nil, err
		}
		if len(name)+len(raw) > 2*paged.PageSize {
			return nil, fmt.Errorf("%w: manifest entry exceeds its budget", paged.ErrBusy)
		}
		if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO files VALUES(0,?,?)", []byte(name), raw); err != nil {
			return nil, err
		}
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	source.N = 32 * paged.PageSize
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return json.Marshal(rest)
}

func manifestMarker(group uint64) contract.FileManifest {
	return contract.FileManifest{fmt.Sprintf("\x00%d", group): {SHA256: "manifest"}}
}

// Project archive manifests out before decoding the typed request. Only
// the archive's own reference is an input for retention.
func (s *submissionInput) readShared(ctx context.Context, d *json.Decoder, source *io.LimitedReader) ([]byte, error) {
	tok, err := d.Token()
	if err != nil || tok == nil {
		return []byte("null"), err
	}
	if tok != json.Delim('{') {
		return nil, command.ErrFormat
	}
	var compact bytes.Buffer
	compact.WriteByte('{')
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return nil, err
		}
		name, _ := json.Marshal(key)
		if compact.Len() > 1 {
			compact.WriteByte(',')
		}
		compact.Write(name)
		compact.WriteByte(':')
		tok, err := d.Token()
		if err != nil {
			return nil, err
		}
		if tok == nil {
			compact.WriteString("null")
			continue
		}
		if tok != json.Delim('{') {
			return nil, command.ErrFormat
		}
		compact.WriteByte('{')
		for first := true; d.More(); first = false {
			k, err := d.Token()
			if err != nil {
				return nil, err
			}
			if !first {
				compact.WriteByte(',')
			}
			name, _ := json.Marshal(k)
			compact.Write(name)
			compact.WriteByte(':')
			var raw json.RawMessage
			if strings.EqualFold(k.(string), "manifest") {
				s.groups++
				if err := s.readFiles(ctx, d, source, s.groups); err != nil {
					return nil, err
				}
				source.N = 32 * paged.PageSize
				var exists bool
				if err := s.files.QueryRow("SELECT EXISTS(SELECT 1 FROM files WHERE g=?)", s.groups).Scan(&exists); err != nil {
					return nil, err
				}
				raw = json.RawMessage("null")
				if exists {
					raw, _ = json.Marshal(manifestMarker(s.groups))
				}
			} else if err := d.Decode(&raw); err != nil {
				return nil, err
			}
			compact.Write(raw)
			if compact.Len() > 32*paged.PageSize {
				return nil, fmt.Errorf("%w: compact manifest exceeds its budget", paged.ErrBusy)
			}
		}
		if _, err := d.Token(); err != nil {
			return nil, err
		}
		compact.WriteByte('}')
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	compact.WriteByte('}')
	return compact.Bytes(), nil
}

// Compile the canonical dictionaries once. Assign the main dictionary
// dense ordinals for restart, and page nested listings as immutable JSON.
func (s *submissionInput) order(ctx context.Context) error {
	if s.files == nil {
		return nil
	}
	tx, err := s.files.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "CREATE TABLE ordered(n INTEGER PRIMARY KEY,name BLOB UNIQUE,ref BLOB); INSERT INTO ordered(name,ref) SELECT name,ref FROM files WHERE g=0 ORDER BY name; CREATE TABLE archive(n INTEGER PRIMARY KEY,g INTEGER,data BLOB); CREATE INDEX listing ON archive(g,n)"); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT g,name,ref FROM files ORDER BY g,name")
	if err != nil {
		return err
	}
	defer rows.Close()
	var page bytes.Buffer
	var group uint64
	flush := func(final bool) error {
		for page.Len() >= paged.PageSize || final && page.Len() > 0 {
			s.pages++
			if _, err := tx.ExecContext(ctx, "INSERT INTO archive VALUES(?,?,?)", s.pages, group, page.Next(paged.PageSize)); err != nil {
				return err
			}
		}
		return nil
	}
	for rows.Next() {
		var g uint64
		var name string
		var raw []byte
		if err := rows.Scan(&g, &name, &raw); err != nil {
			return err
		}
		if g == 0 {
			s.count++
			s.validateFile(name)
			continue
		}
		if g != group {
			if group != 0 {
				page.WriteByte('}')
				if err := flush(true); err != nil {
					return err
				}
			}
			group = g
			page.WriteByte('{')
		} else {
			page.WriteByte(',')
		}
		key, _ := json.Marshal(name)
		page.Write(key)
		page.WriteByte(':')
		page.Write(raw)
		if err := flush(false); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if group != 0 {
		page.WriteByte('}')
		if err := flush(true); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *submissionInput) validateFile(name string) {
	if s.submitted.After != nil {
		if _, overlap := s.submitted.After.Outputs[name]; overlap {
			s.preflight = fieldErr(contract.CodeRequestInvalid, "after", "after input "+name+" overlaps a job file")
		}
	}
	if rest, ok := strings.CutPrefix(name, piecePrefix); ok && s.submitted.FanOut != nil {
		key, dest, _ := strings.Cut(rest, "/")
		if s.request.Replicas || s.request.QueueReplicas || dest == "" || pieceNumber(s.submitted.FanOut, key) == 0 {
			s.preflight = fieldErr(contract.CodeRequestInvalid, "files", "invalid stored piece file "+name)
		}
	}
}

// Walk only the schema positions that own file dictionaries. Raw JSON in
// other fields (including extension checks) can contain arbitrary objects.
func (s *submissionInput) canonical(ctx context.Context, method string, data []byte) ([32]byte, error) {
	h := sha256.New()
	io.WriteString(h, method)
	var offset int64
	if s.files != nil {
		d := json.NewDecoder(bytes.NewReader(data))
		var walk func(string) error
		walk = func(section string) error {
			if token, err := d.Token(); err != nil || token != json.Delim('{') {
				return command.ErrFormat
			}
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return err
				}
				field := section + "." + key.(string)
				switch {
				case field == "request.Spec":
					err = walk("spec")
				case field == "spec.shared_inputs":
					err = walk("archives")
				case section == "archives":
					err = walk("archive")
				default:
					var raw json.RawMessage
					if err = d.Decode(&raw); err != nil {
						return err
					}
					if field != "spec.files" && field != "archive.manifest" {
						continue
					}
					if !bytes.HasPrefix(raw, []byte(`{"\u0000`)) {
						continue
					}
					var group uint64
					if _, err := fmt.Sscanf(string(raw), `{"\u0000%d"`, &group); err != nil {
						return err
					}
					end := d.InputOffset()
					h.Write(data[offset : end-int64(len(raw))])
					offset = end
					err = s.writeDictionary(ctx, h, group)
				}
				if err != nil {
					return err
				}
			}
			_, err := d.Token()
			return err
		}
		root := "spec"
		if method != "" {
			root = "request"
		}
		if err := walk(root); err != nil {
			return [32]byte{}, err
		}
	}
	h.Write(data[offset:])
	return [32]byte(h.Sum(nil)), nil
}

func (s *submissionInput) writeDictionary(ctx context.Context, dst io.Writer, group uint64) error {
	var rows *sql.Rows
	var err error
	if group == 0 {
		io.WriteString(dst, "{")
		rows, err = s.files.QueryContext(ctx, "SELECT name,ref FROM ordered ORDER BY n")
	} else {
		rows, err = s.files.QueryContext(ctx, "SELECT NULL,data FROM archive WHERE g=? ORDER BY n", group)
	}
	if err != nil {
		return err
	}
	defer rows.Close()
	first := true
	for rows.Next() {
		var name, raw []byte
		if err := rows.Scan(&name, &raw); err != nil {
			return err
		}
		if group == 0 {
			if !first {
				io.WriteString(dst, ",")
			}
			key, _ := json.Marshal(string(name))
			dst.Write(key)
			io.WriteString(dst, ":")
		}
		dst.Write(raw)
		first = false
	}
	if group == 0 {
		io.WriteString(dst, "}")
	}
	return rows.Err()
}

func (s *submissionInput) identities(ctx context.Context, r contract.SubmitRequest) ([32]byte, error) {
	s.admission = foldSubmission(r)
	if err := s.order(ctx); err != nil {
		return [32]byte{}, err
	}
	folded := s.submitted
	if s.count > 0 {
		r.Spec.Files = manifestMarker(0)
		folded.Files = r.Spec.Files
	}
	folded.SubmissionKey, folded.AuthoringOrigin, folded.JobPriority = "", "", ""
	raw, err := json.Marshal(folded)
	if err != nil {
		return [32]byte{}, err
	}
	fp, err := s.canonical(ctx, "", raw)
	if err != nil {
		return [32]byte{}, err
	}
	s.fp = submissionFingerprint(r, hex.EncodeToString(fp[:]))
	raw, err = json.Marshal(r)
	if err != nil {
		return [32]byte{}, err
	}
	return s.canonical(ctx, "submit/", raw)
}

func pieceNumber(f *contract.FanOut, key string) uint64 {
	for i, p := range f.Pieces {
		if p.Key == key {
			return uint64(i + 1)
		}
	}
	return 0
}

// submissionReader collapses runs of formatting whitespace before the
// decoder charges its window. Keep one separator so invalid tokens like
// 1 2 cannot turn into 12. Quoted values pass through byte for byte.
type submissionReader struct {
	src                    io.Reader
	quoted, escaped, space bool
}

func (r *submissionReader) Read(p []byte) (int, error) {
	for {
		n, err := r.src.Read(p)
		kept := 0
		for _, ch := range p[:n] {
			if r.quoted {
				switch {
				case r.escaped:
					r.escaped = false
				case ch == '\\':
					r.escaped = true
				case ch == '"':
					r.quoted = false
				}
			} else {
				space := ch == ' ' || ch == '\n' || ch == '\r' || ch == '\t'
				if space && r.space {
					continue
				}
				r.space = space
				r.quoted = ch == '"'
			}
			p[kept] = ch
			kept++
		}
		if kept > 0 || n == 0 || err != nil {
			return kept, err
		}
	}
}

func decodeSubmission(ctx context.Context, in command.Input, fields []byte, body io.Reader) (*adminCommand, error) {
	// Check the exact bytes decoded, including padding, even if the
	// underlying ReaderAt changes after the transport pass.
	h := sha256.New()
	h.Write(fields)
	formatted := &submissionReader{src: bufio.NewReaderSize(io.TeeReader(body, h), paged.PageSize)}
	source := &io.LimitedReader{R: formatted, N: 32 * paged.PageSize}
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
			if err := s.readFiles(ctx, d, source, 0); err != nil {
				return nil, err
			}
			continue
		}
		var raw json.RawMessage
		if strings.EqualFold(key, "shared_inputs") {
			raw, err = s.readShared(ctx, d, source)
		} else if strings.EqualFold(key, "inputs") {
			raw, err = s.readInputs(ctx, d, source)
		} else {
			err = d.Decode(&raw)
		}
		if err != nil {
			return nil, err
		}
		if compact.Len()+len(raw)+len(key) > 32*paged.PageSize {
			return nil, fmt.Errorf("%w: compact manifest exceeds its budget", paged.ErrBusy)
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
	req.Replicas = in.Op == command.Replicas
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
	s.spec, err = s.submitted.PrepareJob()
	s.preflight = contract.ValidationErrors(s.preflight, err)
	s.declared = slices.Sorted(maps.Keys(s.submitted.Outputs))
	s.shared = slices.Sorted(maps.Keys(s.submitted.SharedInputs))
	if s.submitted.After != nil {
		s.mapped = slices.Sorted(maps.Keys(s.submitted.After.Outputs))
	}
	keep = true
	project, _ := json.Marshal(s.submitted.Project)
	return &adminCommand{op: in.Op, semantic: digest, value: s, projectJSON: string(project)}, nil
}

func (s *submissionInput) file(v *paged.View, ordinal uint64) (string, contract.FileRef, error) {
	var raw []byte
	var name string
	var ref contract.FileRef
	var size int64
	if err := s.files.QueryRow("SELECT length(name)+length(ref) FROM ordered WHERE n=?", ordinal).Scan(&size); err != nil {
		return "", ref, err
	}
	if err := v.ReserveInput(size); err != nil {
		return "", ref, err
	}
	err := s.files.QueryRow("SELECT name,ref FROM ordered WHERE n=?", ordinal).Scan(&name, &raw)
	if err != nil {
		return "", ref, err
	}
	return name, ref, json.Unmarshal(raw, &ref)
}

// A job and all its historical versions name one immutable spec. A piece
// adds only its declared ordinal. Its command is derived on projection.
type pagedJob store.PagedJob

// Readers outside the writer can expand immutable values. Command
// transitions only have to decode the small control row.
func loadJob(v *paged.View, id string) (*pagedJob, error) {
	j, err := loadControl(v, id)
	if err != nil {
		return nil, err
	}
	return expandJob(v, j, true)
}

func loadWorkerJob(v *paged.View, id string) (*pagedJob, error) {
	j, err := loadControl(v, id)
	if err != nil {
		return nil, err
	}
	return expandJob(v, j, false)
}

func expandJob(v *paged.View, j *pagedJob, includeFiles bool) (*pagedJob, error) {
	j, err := expandJobSource(v, j, includeFiles, nil)
	if err != nil {
		return nil, err
	}
	return restoreJobDetails(v, j, includeFiles, nil, nil)
}

func expandJobSource(v *paged.View, j *pagedJob, includeFiles bool, original **store.Job) (*pagedJob, error) {
	if j.ProjectRef != 0 && j.SpecRef == 0 {
		if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &j.Spec.Project); err != nil {
			return nil, err
		}
	}
	if j.SpecRef != 0 {
		read := readJSON
		if !includeFiles {
			read = readWorkerJSON
		}
		key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
		var spec contract.Spec
		if j.SpecRef >= 1<<63 {
			var source store.Job
			if !includeFiles {
				key.Seq = 2
			}
			if err := read(v, key, &source); err != nil {
				return nil, err
			}
			spec = source.Spec
			spec.Files = nil
			(*store.PagedJob)(j).Restore(source)
			if original != nil {
				source.Spec = contract.Spec{}
				*original = &source
			}
			if !includeFiles && j.PauseRef != 0 && j.Pause != nil {
				j.Pause.Reason = ""
			}
		} else {
			if err := read(v, key, &spec); err != nil {
				return nil, err
			}
			for name, shared := range spec.SharedInputs {
				if len(shared.Manifest) == 0 || pipelineResident(&j.Job) {
					continue
				}
				var group uint64
				for k := range shared.Manifest {
					if _, err := fmt.Sscanf(k, "\x00%d", &group); err != nil {
						return nil, paged.ErrCorrupt
					}
				}
				var raw bytes.Buffer
				key := paged.Key{Space: paged.SharedInput, Owner: j.SpecRef, Seq: group}
				for {
					r, err := v.Next(key)
					if err == io.EOF || err == nil && (r.Space != key.Space || r.Owner != key.Owner || r.Seq != key.Seq) {
						break
					}
					if err != nil {
						return nil, err
					}
					if err := v.Copy(r.Key, &raw); err != nil {
						return nil, err
					}
					key = r.Key
				}
				shared.Manifest = nil
				if err := json.Unmarshal(raw.Bytes(), &shared.Manifest); err != nil {
					return nil, err
				}
				spec.SharedInputs[name] = shared
			}
		}
		if j.PieceNumber != 0 && j.SpecRef < 1<<63 {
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
	return j, nil
}

type readManifest func(paged.Key) (contract.FileManifest, error)

func restoreJobDetails(v *paged.View, j *pagedJob, includeFiles bool, prior *pagedJob, manifest readManifest) (*pagedJob, error) {
	if manifest == nil {
		manifest = func(key paged.Key) (contract.FileManifest, error) { return readFileRange(v, key) }
	}
	if includeFiles && j.TargetRef != 0 && j.Notify == "" {
		var target bytes.Buffer
		if err := v.Copy(paged.Key{Space: paged.Target, Owner: j.TargetRef}, &target); err != nil {
			return nil, err
		}
		j.Notify = strings.TrimPrefix(target.String(), j.Spec.Project+"/")
	}
	if includeFiles {
		if err := restoreReport(v, j); err != nil {
			return nil, err
		}
	} else if j.Yielded && j.Pause != nil {
		j.Reason = j.Pause.Reason
	}
	if includeFiles && j.CheckpointRef != 0 && j.Checkpoint != nil && prior != nil && prior.CheckpointRef == j.CheckpointRef && prior.Checkpoint != nil {
		checkpoint := *j.Checkpoint
		checkpoint.Files = prior.Checkpoint.Files
		j.Checkpoint = &checkpoint
	} else if includeFiles && j.CheckpointRef != 0 && j.Checkpoint != nil {
		files, err := manifest(paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef})
		if err != nil {
			return nil, err
		}
		if len(files) != 0 {
			j.Checkpoint.Files = files
		}
	}
	if includeFiles && j.OutputRef != 0 && prior != nil && prior.OutputRef == j.OutputRef {
		j.Outputs = prior.Outputs
	} else if includeFiles && j.OutputRef != 0 {
		files, err := readFileRange(v, paged.Key{Space: paged.Output, Owner: j.OutputRef})
		if err != nil {
			return nil, err
		}
		j.Outputs = files
	}
	if includeFiles && j.DependencyRef != 0 {
		if j.Dependency == nil {
			return nil, paged.ErrCorrupt
		}
		if prior != nil && prior.DependencyRef == j.DependencyRef && prior.Dependency != nil {
			dependency := *j.Dependency
			dependency.Files = prior.Dependency.Files
			j.Dependency = &dependency
			return j, nil
		}
		files, err := manifest(paged.Key{Space: paged.Dependency, Owner: j.DependencyRef})
		if err != nil {
			return nil, err
		}
		j.Dependency.Files = files
	}
	return j, nil
}

func restoreReport(v *paged.View, j *pagedJob) error {
	if j.PauseRef != 0 && j.Pause != nil {
		if err := readJSON(v, paged.Key{Space: paged.Pause, Owner: j.PauseRef}, &j.Pause.Reason); err != nil {
			return err
		}
	}
	if j.Yielded && j.Pause != nil {
		j.Reason = j.Pause.Reason
	}
	if j.Missing != nil {
		reason, err := missingReason(v, *j.Missing)
		if err != nil {
			return err
		}
		j.Reason = reason
	}
	if j.FamilyRef != 0 {
		reason, holds, err := familyReport(v, j.FamilyRef, len(j.Children))
		if err != nil {
			return err
		}
		j.Reason, j.PieceHolds = reason, holds
	}
	return nil
}

func familyReport(v *paged.View, ref uint64, total int) (string, []contract.PieceHold, error) {
	cursor := paged.Key{Space: paged.Family, Owner: ref}
	tally := newAccepted()
	for {
		r, err := v.Next(cursor)
		if err == io.EOF || err == nil && (r.Space != cursor.Space || r.Owner != ref) {
			break
		}
		if err != nil {
			return "", nil, err
		}
		var piece pagedJob
		if err := readJSON(v, r.Key, &piece); err != nil {
			return "", nil, err
		}
		if _, err := expandJob(v, &piece, true); err != nil {
			return "", nil, err
		}
		tally.count(&piece.Job)
		cursor = r.Key
	}
	if len(tally.failed) == 0 {
		return "", nil, paged.ErrCorrupt
	}
	reason, holds := tally.failure(total)
	return reason, holds, nil
}

func controlJobKey(v *paged.View, id string) (paged.Key, error) {
	key, err := store.PagedData(v, store.Jobs, id)
	if err != nil {
		return paged.Key{}, err
	}
	return store.LiveJobData(v, store.RowNumber(key))
}

func loadControl(v *paged.View, id string) (*pagedJob, error) {
	key, err := controlJobKey(v, id)
	if err != nil {
		return nil, err
	}
	var j pagedJob
	if err := readJSON(v, key, &j); err != nil {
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

func readFileRange(v *paged.View, key paged.Key) (contract.FileManifest, error) {
	files := contract.FileManifest{}
	it := fileCursor{key: key}
	for {
		if err := it.advance(v); err != nil {
			return nil, err
		}
		if !it.valid {
			return files, nil
		}
		files[it.file.Name] = it.file.Ref
	}
}

func (it *fileCursor) advance(v *paged.View) error {
	r, err := v.Next(it.key)
	it.valid = false
	if err == io.EOF || err == nil && (r.Space != it.key.Space || r.Owner != it.key.Owner || it.key.Space != paged.Output && r.Seq != it.key.Seq) {
		return nil
	}
	if err != nil {
		return err
	}
	it.key = r.Key
	it.valid = true
	it.file = store.ManifestFile{}
	if err := readJSON(v, it.key, &it.file); err != nil {
		return err
	}
	if it.file.NameRef != nil {
		var name bytes.Buffer
		if err := v.Copy(*it.file.NameRef, &name); err != nil {
			return err
		}
		it.file.Name = name.String()
	}
	return nil
}

func (j *pagedJob) ManifestOwner() uint64 { return (*store.PagedJob)(j).ManifestOwner() }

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
	shared := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.ManifestOwner()}}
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
		if j.Spec.FanOut != nil {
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
	overlay := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.ManifestOwner(), Seq: j.PieceNumber}}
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
	Invalid  bool
	After    paged.Key
	Missing  uint64
	Active   bool
}

// Keep rejected ordinals across checkpoints, not the names. The typed
// submission is at most 32 pages and even "a":"b" takes seven bytes,
// so one bit per mapping fits in one private page, including base64.
var invalidMappingsKey = paged.Key{Space: paged.Work, Owner: invalidMappings}

func (s *jobStep) mappingFailures() ([]byte, error) {
	n := (len(s.req.value.(*submissionInput).mapped) + 7) / 8
	if !s.Selection.Invalid {
		return make([]byte, n), nil
	}
	var bits []byte
	if err := readJSON(s.v, invalidMappingsKey, &bits); err != nil {
		return nil, err
	}
	if len(bits) != n {
		return nil, paged.ErrCorrupt
	}
	return bits, nil
}

// New requests already have a bounded typed spec in ingress. Existing
// mappings use two immutable text keys, never a decoded pair of paths.
type inputMapping struct {
	destination store.ManifestFile
	source      string
	stored      paged.Record
}

func (s *jobStep) mapping(j *pagedJob, n uint64, validate bool) (inputMapping, bool, error) {
	var m inputMapping
	if j.SpecRef == 0 || validate {
		var names []string
		outputs := j.Spec.After.Outputs
		if validate {
			input := s.req.value.(*submissionInput)
			names, outputs = input.mapped, input.submitted.After.Outputs
		} else {
			names = slices.Sorted(maps.Keys(outputs))
		}
		if n >= uint64(len(names)) {
			return m, false, nil
		}
		m.source = outputs[names[n]]
		m.destination.Name = names[n]
	}
	if j.SpecRef != 0 {
		key := paged.Key{Space: paged.Source, Owner: j.SpecRef, Ordinal: n + 1}
		r, err := s.v.Seek(key)
		if err == io.EOF || err == nil && r.Key != key {
			return m, false, nil
		}
		if err != nil {
			return m, false, err
		}
		m.stored = r
		key.Space = paged.Mapping
		m.destination = store.ManifestFile{NameRef: &key}
	}
	return m, true, nil
}

// Compare the actual name even on a digest hit. A collision advances only
// this bucket, and a long shared prefix leaves the candidate in place.
func (s *jobStep) probe(key paged.Key, m inputMapping) (contract.FileRef, bool, bool, error) {
	var file store.ManifestFile
	cursor := &s.Selection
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
	name := r.Key
	if key.Space == paged.Output {
		if err := readJSON(s.v, r.Key, &file); err != nil {
			return file.Ref, false, false, err
		}
		if file.NameRef == nil {
			return file.Ref, false, false, paged.ErrCorrupt
		}
		name = *file.NameRef
	}
	var order int
	var done bool
	if m.stored.Key != (paged.Key{}) && key.Space == paged.Output {
		order, done, err = s.v.Compare(name, m.stored.Key, s.c)
	} else {
		var part bytes.Buffer
		offset := s.c.Scan.Offset
		done, err = s.v.Reduce(name, &part, &s.c.Scan.ValueScan)
		end := offset + int64(part.Len())
		if err == nil && (end > int64(len(m.source)) || !bytes.Equal(part.Bytes(), []byte(m.source[offset:end])) || done && int(end) != len(m.source)) {
			done, order = true, 1
			s.c.Scan = paged.StringScan{}
		}
	}
	if err != nil || !done {
		return file.Ref, false, false, err
	}
	if order != 0 {
		cursor.After = r.Key
		return file.Ref, false, false, nil
	}
	cursor.After = paged.Key{}
	return file.Ref, true, true, nil
}

func (j *pagedJob) outputOwner() uint64 {
	if j.OutputRef == 0 && j.SpecRef >= 1<<63 && !j.WorkerUpdated {
		return j.SpecRef
	}
	return j.OutputRef
}

func (s *jobStep) selectNext(j, producer, source *pagedJob, validate bool) (bool, error) {
	c := &s.Selection
	m, more, err := s.mapping(j, c.Ordinal, validate)
	if err != nil || !more {
		return !more, err
	}
	if validate && !c.Declared {
		declaration := m
		declaration.source = declaredOutput(&producer.Job, j.Spec.After, m.source)
		_, ok := producer.Spec.Outputs[declaration.source]
		if producer.SpecRef != 0 {
			var done bool
			_, ok, done, err = s.probe(store.DeclarationKey(producer.SpecRef, declaration.source), declaration)
			if err != nil || !done {
				return false, err
			}
		}
		if !ok {
			bits, err := s.mappingFailures()
			if err != nil {
				return false, err
			}
			bits[c.Ordinal/8] |= 1 << (c.Ordinal % 8)
			c.Invalid = true
			c.Ordinal++
			return false, putJSON(s.tx.Batch(), invalidMappingsKey, bits)
		}
		c.Declared = true
	}
	if source != nil && source.State == contract.StateSucceeded && c.Missing == 0 {
		ref, ok := source.Outputs[m.source]
		if owner := source.outputOwner(); owner != 0 {
			key := store.OutputKey(owner, m.source)
			if m.stored.Key != (paged.Key{}) {
				key.Seq = binary.BigEndian.Uint64(m.stored.Digest[:])
			}
			var done bool
			ref, ok, done, err = s.probe(key, m)
			if err != nil || !done {
				return false, err
			}
		}
		if !ok {
			c.Missing = c.Ordinal + 1
		} else {
			key := paged.Key{Space: paged.Work, Owner: selectedFiles, Seq: s.DependencyRef, Ordinal: c.Ordinal + 1}
			m.destination.Ref = ref
			if err := putJSON(s.tx.Batch(), key, m.destination); err != nil {
				return false, err
			}
			if s.req.control != nil && s.req.dependencies[s.DependencyRef] != nil {
				name := m.destination.Name
				if m.destination.NameRef != nil {
					var names []string
					if validate {
						names = s.req.value.(*submissionInput).mapped
					} else if job := s.req.control.byID[j.ID]; job != nil {
						names = job.mappings
					}
					if c.Ordinal >= uint64(len(names)) {
						return false, paged.ErrCorrupt
					}
					name = names[c.Ordinal]
				}
				s.req.dependencies[s.DependencyRef][name] = ref
			}
		}
	}
	c.Declared = false
	c.Ordinal++
	return false, nil
}

func missingReason(v *paged.View, k paged.Key) (string, error) {
	var name bytes.Buffer
	if err := v.Copy(k, &name); err != nil {
		return "", err
	}
	return missingOutput + name.String(), nil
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
	key := paged.Key{Space: paged.Dependency, Owner: r.Seq, Ordinal: r.Ordinal}
	if err := store.ExtendLaunchRange(s.tx.Batch(), key, file, 0); err != nil {
		return err
	}
	return s.tx.Batch().Link(key, 0, r.Key)
}

func loadLedger(v *paged.View, data []byte) ([]byte, error) {
	var row store.PagedLedger
	if err := json.Unmarshal(data, &row); err != nil {
		return nil, err
	}
	if row.GrantRef != 0 {
		var a store.Attempt
		if err := readJSON(v, paged.Key{Space: paged.Attempt, Owner: row.GrantRef, Seq: 1}, &a); err != nil {
			return nil, err
		}
		row.Machine, row.Session, row.GrantRef = a.Machine, a.Session, 0
	}
	if row.PauseRef != 0 {
		var reason string
		if err := readJSON(v, paged.Key{Space: paged.Pause, Owner: row.PauseRef}, &reason); err != nil {
			return nil, err
		}
		row.Reason, row.PauseRef = "paused: "+reason, 0
	}
	if row.FamilyRef != 0 {
		reason, _, err := familyReport(v, row.FamilyRef, row.Pieces)
		if err != nil {
			return nil, err
		}
		row.Reason = reason
		row.FamilyRef, row.Pieces = 0, 0
	}
	if row.Missing != nil {
		reason, err := missingReason(v, *row.Missing)
		if err != nil {
			return nil, err
		}
		row.Reason = reason
		row.Missing = nil
	}
	return json.Marshal(row)
}

// Rehydrate the immutable execution fields only for a read or export.
// Slice five can order a stop or settle custody without copying the grant.
func loadAttempt(v *paged.View, data []byte) ([]byte, error) {
	var row store.PagedAttempt
	if err := json.Unmarshal(data, &row); err != nil {
		return nil, err
	}
	if row.KeptRef != 0 {
		if err := restoreAttempt(v, &row, 1); err != nil {
			return nil, err
		}
	} else if row.KeptFiles != 0 {
		files, err := readFileRange(v, paged.Key{Space: paged.Attempt, Owner: row.KeptFiles})
		if err != nil {
			return nil, err
		}
		row.Kept = files
	}
	return json.Marshal(row.Attempt)
}

func restoreAttempt(v *paged.View, row *store.PagedAttempt, slot uint64) error {
	var source store.Attempt
	if err := readWorkerJSON(v, paged.Key{Space: paged.Attempt, Owner: row.KeptRef, Seq: slot}, &source); err != nil {
		return err
	}
	if row.Stop != nil && (source.Stop == nil || source.Stop.At != row.Stop.At || source.Stop.Cause != row.Stop.Cause) {
		source.Stop = row.Stop
	}
	if source.EndedAt == nil && row.EndedAt != nil {
		source.EndedAt, source.Cause, source.Outcome = row.EndedAt, row.Cause, row.Outcome
	}
	source.Released, source.ReleaseBy = row.Released, row.ReleaseBy
	row.Attempt = source
	return nil
}

type pagedObservation struct {
	contract.Observation
	Inventory bool   `json:"inventory,omitempty"`
	GrantRef  uint64 `json:"grant_ref"`
}

// The work recipe depends on the immutable execution spec and selected
// files. Compute it on the observation read path, outside the command.
func loadObservation(v *paged.View, data []byte) ([]byte, error) {
	var row pagedObservation
	if err := json.Unmarshal(data, &row); err != nil {
		return nil, err
	}
	if row.GrantRef != 0 {
		var a store.Attempt
		if err := readWorkerJSON(v, paged.Key{Space: paged.Attempt, Owner: row.GrantRef, Seq: 3}, &a); err != nil {
			return nil, err
		}
		row.Machine, row.Variant = a.Machine, a.VariantKey
		if row.Inventory {
			var m store.Machine
			if err := readJSON(v, paged.Key{Space: paged.Attempt, Owner: row.GrantRef, Seq: 2}, &m); err != nil {
				return nil, err
			}
			row.Platform, row.Fingerprint = m.Inventory.KindFor(a.Target), m.Inventory.Fingerprint
		}
	}
	if !isWorkRecipe(row.Work) || row.MemoryWork == "" && len(row.Peaks) > 0 {
		recipes, err := readObservationRecipes(v, row.Job)
		if err != nil {
			return nil, err
		}
		row.Work = recipes.work
		if len(row.Peaks) > 0 {
			row.MemoryWork = recipes.memory
		}
	}

	return json.Marshal(row.Observation)
}

// Preparation may expand immutable manifests. The result carried into
// the writer is always two recipe keys.
func readObservationRecipes(v *paged.View, job string) (observationRecipes, error) {
	j, err := loadJob(v, job)
	if err != nil {
		return observationRecipes{}, err
	}
	manifests := planManifests{}
	if j.SpecRef != 0 {
		j.Spec.Files, err = manifests.files(v, j)
		if err != nil {
			return observationRecipes{}, err
		}
	}
	if j.Parent == "" {
		return observationRecipes{j.Spec.SiblingRecipe(), memoryWork(&j.Job)}, nil
	}
	memory := memoryWork(&j.Job)
	parent, err := loadJob(v, j.Parent)
	if err != nil {
		return observationRecipes{}, err
	}
	if parent.SpecRef != 0 {
		parent.Spec.Files, err = manifests.files(v, parent)
		if err != nil {
			return observationRecipes{}, err
		}
	}
	return observationRecipes{parent.Spec.SiblingRecipe(), memory}, nil
}

func (e *executor) primeImportedRecipes(v *paged.View) error {
	imported := map[contract.AttemptRef]observationRecipes{}
	byJob := map[string]observationRecipes{}
	var after paged.Key
	for {
		var key paged.Key
		err := v.ReadStep(func(step *paged.View) error {
			var err error
			after, key, err = store.NextLiveAttempt(step, after)
			return err
		})
		if err == io.EOF {
			e.importedRecipes.Store(&imported)
			return nil
		}
		if err != nil {
			return err
		}
		if key == (paged.Key{}) {
			continue
		}
		var a store.PagedAttempt
		if err := readWorkerJSON(v, key, &a); err != nil {
			return err
		}
		if a.WorkRecipe != "" {
			continue
		}
		recipes, ok := byJob[a.Ref.Job]
		if !ok {
			recipes, err = readObservationRecipes(v, a.Ref.Job)
			if errors.Is(err, paged.ErrMissing) {
				continue
			}
			if err != nil {
				return err
			}
			byJob[a.Ref.Job] = recipes
		}
		imported[a.Ref] = recipes
	}
}

func importedRecipesPending() error {
	return apiErr(503, "queue_initializing", "the queue is restoring the recipe for this imported attempt; retry the report")
}
