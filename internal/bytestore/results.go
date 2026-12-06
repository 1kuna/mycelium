package bytestore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"iter"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

type Attempt struct {
	Recovery bool   `json:"recovery,omitempty"`
	Progress int64  `json:"progress,omitempty"`
	ID       string `json:"id"`
	Attempt  int    `json:"attempt"`
	Machine  string `json:"machine"`
	Session  string `json:"session"`
}

// ResultRecord is outputs.json: the fixed result of one attempt, saved before
// any of it is sent, with identity stamps of each file and its directories.
type ResultRecord struct {
	Owner    Attempt           `json:"owner"`
	Queue    string            `json:"queue"`
	Workdir  string            `json:"workdir"`
	Outputs  map[string]string `json:"outputs"`
	Files    Manifest          `json:"files"`
	Metadata map[string]string `json:"metadata"`
	Frozen   bool              `json:"frozen,omitempty"`
}

// ResultManifestError is an absent or invalid command output: the result can
// settle with it. A transport or storage failure keeps the attempt for retry.
type ResultManifestError struct {
	Step, Name string
	Cause      error
}

func (e *ResultManifestError) Error() string { return e.Cause.Error() }
func (e *ResultManifestError) Unwrap() error { return e.Cause }

// ResultTransferError names the declared file whose delivery needs retry.
type ResultTransferError struct {
	Name  string
	Cause error
}

func (e *ResultTransferError) Error() string { return e.Cause.Error() }
func (e *ResultTransferError) Unwrap() error { return e.Cause }

// An output declaration is a file, a folder ending in "/", or a glob.
func outputDecl(declaration string) (base string, folder, pattern bool, err error) {
	base, folder = strings.CutSuffix(declaration, "/")
	if !validName(base) {
		return "", false, false, errors.New("invalid output declaration")
	}
	if pattern = !folder && strings.ContainsAny(base, "*?["); pattern {
		_, err = path.Match(base, "")
	}
	return base, folder, pattern, err
}

func ValidOutputDeclaration(declaration string) bool {
	_, _, _, err := outputDecl(declaration)
	return err == nil
}

func CoversOutput(declaration, name string) bool {
	if base, folder := strings.CutSuffix(declaration, "/"); folder {
		return strings.HasPrefix(name, base+"/")
	}
	if !strings.ContainsAny(declaration, "*?[") {
		return declaration == name
	}
	for current := name; current != "." && current != "/"; current = path.Dir(current) {
		if matched, _ := path.Match(declaration, current); matched {
			return true
		}
	}
	return false
}

func ValidateOutputs(outputs map[string]string, files Manifest) error {
	if err := files.Validate(); err != nil {
		return err
	}
	return MatchOutputNames(outputs, maps.Keys(files))
}

// MatchOutputNames requires every name to be declared and every declaration
// to cover a name.
func MatchOutputNames(outputs map[string]string, names iter.Seq[string]) error {
	covered := map[string]bool{}
	for name := range names {
		found := false
		for declaration := range outputs {
			if CoversOutput(declaration, name) {
				covered[declaration], found = true, true
			}
		}
		if !found {
			return errors.New("complete output manifest required")
		}
	}
	if len(covered) != len(outputs) {
		return errors.New("missing output")
	}
	return nil
}

// ListOutputs expands declarations to regular files in root. A folder or glob
// that matches nothing, or reaches a symlink, is refused; inputs and worker
// files are not outputs.
func ListOutputs(root *os.Root, outputs map[string]string, inputs Manifest) ([]string, error) {
	names := map[string]bool{}
	for _, declaration := range slices.Sorted(maps.Keys(outputs)) {
		failed := func(step string, err error) ([]string, error) {
			return nil, &ResultManifestError{Step: step, Name: declaration, Cause: err}
		}
		base, folder, pattern, err := outputDecl(declaration)
		if err != nil {
			return failed("output_path", err)
		}
		if !folder && !pattern {
			names[base] = true
			continue
		}
		matches := []string{base}
		if pattern {
			if matches, err = fs.Glob(root.FS(), base); err != nil {
				return failed("output_path", err)
			}
		}
		found := false
		for _, match := range matches {
			if workerOwned(match) {
				continue
			}
			if folder {
				if info, err := root.Lstat(match); err != nil {
					return failed("output_path", err)
				} else if !info.IsDir() {
					return failed("output_validation", errors.New("output folder must be a directory"))
				}
			}
			if err := fs.WalkDir(root.FS(), match, func(name string, entry fs.DirEntry, err error) error {
				switch _, input := inputs[name]; {
				case err != nil || entry.IsDir():
					return err
				case !entry.Type().IsRegular():
					return ErrNotRegular
				case !input && !workerOwned(name):
					names[name], found = true, true
				}
				return nil
			}); err != nil {
				return failed("output_validation", err)
			}
		}
		if !found {
			return failed("output_path", errors.New("output folder or glob matched no files"))
		}
	}
	return slices.Sorted(maps.Keys(names)), nil
}

func workerOwned(name string) bool {
	first, _, _ := strings.Cut(name, "/")
	return strings.HasPrefix(first, ".myce-") || strings.HasPrefix(first, ".result-spool-")
}

// ResultTransfer publishes an exited attempt's outputs from Directory, the
// attempt's existing publication folder: outputs.json, blobs/ and the
// append-only "confirmed" journal of digests the queue accepted.
type ResultTransfer struct {
	Directory          string
	Parent             string // The managed root whose path to Directory must survive restart.
	Exited             bool
	FreezeBeforeUpload bool
	RetainStage        bool
	Record             ResultRecord
	Inputs             Manifest
	Reserve            func(context.Context, string, int64) (func(), error)
	Fence              func(context.Context, Attempt) error
	Prepare            func(ctx context.Context, files, pending Manifest) error // Reservation and preflight.
	Upload             func(context.Context, Ref, *os.File) error
	Now                func() time.Time
}

// Publish fixes the set of result files before transferring any of them, and
// only the queue's accepted uploads extend the journal.
func (r ResultTransfer) Publish(ctx context.Context) (Manifest, error) {
	if !r.Exited {
		return nil, errors.New("result publication requires a released process")
	}
	if err := r.Fence(ctx, r.Record.Owner); err != nil {
		return nil, err
	}
	if len(r.Record.Outputs) == 0 {
		return nil, nil // Inline attempts may have no work directory.
	}
	if err := os.MkdirAll(filepath.Join(r.Directory, "blobs"), 0700); err != nil {
		return nil, err
	}
	if r.Parent != "" {
		if err := syncAncestors(r.Parent, r.Directory); err != nil {
			return nil, err
		}
	}
	root, err := os.OpenRoot(r.Directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	record, err := r.load(ctx, root)
	if err != nil {
		return nil, err
	}
	confirmed, journal, err := openJournal(root, record.Files)
	if err != nil {
		return nil, err
	}
	defer journal.Close()
	stage := Blobs{filepath.Join(r.Directory, "blobs")}
	pending := Manifest{}
	for _, name := range slices.Sorted(maps.Keys(record.Files)) {
		if ref := record.Files[name]; !confirmed[ref.SHA256] {
			pending[name], confirmed[ref.SHA256] = ref, true
		}
	}
	if !record.Frozen && r.FreezeBeforeUpload {
		for name, ref := range pending {
			if err := r.freeze(ctx, stage, record.Workdir, name, ref); err != nil {
				return nil, &ResultTransferError{Name: name, Cause: err}
			}
		}
		if err := r.unchanged(ctx, record); err != nil {
			return nil, err
		}
		record.Frozen = true
		if err := saveResult(root, record); err != nil {
			return nil, err
		}
	}
	if err := r.Prepare(ctx, record.Files, pending); err != nil {
		return nil, err
	}
	if err := r.send(ctx, root, journal, stage, record, pending); err != nil {
		return nil, err
	}
	if !record.Frozen {
		if err := r.unchanged(ctx, record); err != nil {
			return nil, err
		}
	}
	return record.Files, nil
}

// send uploads pending files through a window that grows while the queue
// keeps up, and journals each accepted digest.
func (r ResultTransfer) send(ctx context.Context, root *os.Root, journal *os.File, stage Blobs, record ResultRecord, pending Manifest) error {
	now := r.Now
	if now == nil {
		now = time.Now // Transfer service time, independent of queue time.
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type sent struct {
		name    string
		ref     Ref
		service time.Duration
		err     error
	}
	done := make(chan sent)
	names := slices.Sorted(maps.Keys(pending))
	window := uploadWindow{limit: 1, started: now()}
	var first error
	for next, active := 0, 0; next < len(names) || active > 0; {
		for ; first == nil && next < len(names) && active < window.limit; next, active = next+1, active+1 {
			name := names[next]
			go func() {
				start := now()
				err := r.sendOne(ctx, stage, record, name, pending[name])
				done <- sent{name, pending[name], now().Sub(start), err}
			}()
		}
		if active == 0 {
			break
		}
		result := <-done
		active--
		err := result.err
		if err == nil {
			if _, err = journal.WriteString(result.ref.SHA256 + "\n"); err == nil {
				err = journal.Sync()
			}
		}
		if err == nil {
			if !r.RetainStage {
				_ = root.Remove(filepath.Join("blobs", result.ref.SHA256))
			}
			window.observe(now(), result.service)
		} else if first == nil {
			first = &ResultTransferError{Name: result.name, Cause: err}
			cancel()
		}
	}
	return first
}

func (r ResultTransfer) sendOne(ctx context.Context, stage Blobs, record ResultRecord, name string, ref Ref) error {
	if err := r.Fence(ctx, record.Owner); err != nil {
		return err
	}
	if !record.Frozen {
		if err := r.freeze(ctx, stage, record.Workdir, name, ref); err != nil {
			return err
		}
	}
	f, err := stage.Open(ctx, ref)
	if err != nil {
		return err
	}
	return errors.Join(r.Upload(ctx, ref, f), f.Close())
}

// uploadWindow doubles while service time shows no queueing. Once requests
// queue, it holds the measured bandwidth-delay product plus one probe.
type uploadWindow struct {
	limit, samples    int
	baseline, service time.Duration
	started           time.Time
	congested         bool
}

func (w *uploadWindow) observe(now time.Time, service time.Duration) {
	if service <= 0 {
		return
	}
	if w.baseline == 0 || service < w.baseline {
		w.baseline = service
	}
	w.samples++
	w.service += service
	if w.samples < w.limit {
		return
	}
	if elapsed := now.Sub(w.started); elapsed > 0 {
		rate := float64(w.samples) / float64(elapsed)
		w.congested = w.congested || rate*float64(w.service/time.Duration(w.samples)-w.baseline) >= 1
		if w.congested {
			w.limit = max(1, int(math.Ceil(rate*float64(w.baseline)))+1)
		} else {
			w.limit *= 2
		}
	}
	w.samples, w.service, w.started = 0, 0, now
}

// syncAncestors makes the path from parent down to directory durable.
func syncAncestors(parent, directory string) error {
	rel, err := filepath.Rel(parent, directory)
	if err != nil {
		return err
	}
	if rel != "." && !validName(rel) {
		return errors.New("result publication is outside its managed root")
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	return syncParents(root, rel, syncDir)
}

// load reads the saved record, or lists, identifies and saves the outputs.
func (r ResultTransfer) load(ctx context.Context, root *os.Root) (ResultRecord, error) {
	record := r.Record
	if data, err := root.ReadFile("outputs.json"); err == nil {
		var saved ResultRecord
		if json.Unmarshal(data, &saved) != nil || saved.Owner != record.Owner || saved.Queue != record.Queue ||
			saved.Workdir != record.Workdir || !maps.Equal(saved.Outputs, record.Outputs) {
			return ResultRecord{}, errors.New("conflicting output publication snapshot")
		}
		return saved, ValidateOutputs(saved.Outputs, saved.Files)
	} else if !errors.Is(err, os.ErrNotExist) {
		return ResultRecord{}, err
	}
	work, err := os.OpenRoot(record.Workdir)
	if err != nil {
		return ResultRecord{}, &ResultManifestError{Step: "output_path", Cause: err}
	}
	defer work.Close()
	names, err := ListOutputs(work, record.Outputs, r.Inputs)
	if err != nil {
		return ResultRecord{}, err
	}
	record.Files, record.Metadata = Manifest{}, map[string]string{}
	for _, name := range names {
		invalid := func(err error) (ResultRecord, error) {
			return ResultRecord{}, &ResultManifestError{Step: "output_validation", Name: name, Cause: err}
		}
		f, err := OpenRegular(work, name)
		if err != nil {
			return invalid(err)
		}
		ref, err := Identify(ctx, f)
		if err := errors.Join(err, f.Close()); err != nil {
			return invalid(err)
		}
		record.Files[name] = ref
		for p := name; record.Metadata[p] == ""; p = path.Dir(p) {
			if record.Metadata[p], err = stamp(work, p); err != nil {
				return invalid(err)
			}
			if p == "." {
				break
			}
		}
	}
	if err := ValidateOutputs(record.Outputs, record.Files); err != nil {
		return ResultRecord{}, err
	}
	return record, saveResult(root, record)
}

// unchanged checks that no output or folder changed since its stamp.
func (r ResultTransfer) unchanged(ctx context.Context, record ResultRecord) error {
	changed := func(name, what string) error {
		return &ResultManifestError{Step: "output_validation", Name: name, Cause: errors.New(what + " changed after publication began")}
	}
	work, err := os.OpenRoot(record.Workdir)
	if err != nil {
		return err
	}
	defer work.Close()
	for name, expected := range record.Metadata {
		if err := ctx.Err(); err != nil {
			return err
		}
		if now, err := stamp(work, name); err != nil || now != expected {
			return changed(name, "output")
		}
	}
	names, err := ListOutputs(work, record.Outputs, r.Inputs)
	if err != nil || len(names) != len(record.Files) {
		return changed("", "output set")
	}
	for _, name := range names {
		if _, ok := record.Files[name]; !ok {
			return changed(name, "output set")
		}
	}
	return nil
}

// stamp identifies a file or directory without reading it, in the format
// earlier releases saved in outputs.json.
func stamp(work *os.Root, name string) (string, error) {
	info, err := work.Lstat(name)
	if err != nil {
		return "", err
	}
	st, change, ok := stat(info)
	if !ok || !info.Mode().IsRegular() && !info.IsDir() {
		return "", errors.New("output identity unavailable")
	}
	data, err := json.Marshal([]any{info.Size(), info.Mode(), info.ModTime().UnixNano(), st.Dev, st.Ino, change})
	return RefOf(data).SHA256, err
}

func saveResult(root *os.Root, record ResultRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return writeRecord(root, "outputs.json", data, 0600, true)
}

// freeze copies an output into the stage unless a verified copy is there.
func (r ResultTransfer) freeze(ctx context.Context, stage Blobs, workdir, name string, ref Ref) error {
	blob, err := stage.Open(ctx, ref)
	if err == nil {
		return blob.Close()
	}
	if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrIntegrity) {
		return err
	}
	work, err := os.OpenRoot(workdir)
	if err != nil {
		return err
	}
	defer work.Close()
	source, err := OpenRegular(work, name)
	if err != nil {
		return err
	}
	defer source.Close()
	return stage.Import(ctx, ref, source, func() (func(), error) { return r.Reserve(ctx, stage.Dir, ref.SizeBytes) })
}

// openJournal reads the confirmed digests, dropping a torn last line.
func openJournal(root *os.Root, files Manifest) (map[string]bool, *os.File, error) {
	f, err := root.OpenFile("confirmed", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, nil, err
	}
	confirmed, err := readJournal(f, files)
	if err == nil {
		err = syncDir(root, ".")
	}
	if err != nil {
		return nil, nil, errors.Join(err, f.Close())
	}
	return confirmed, f, nil
}

func readJournal(f *os.File, files Manifest) (map[string]bool, error) {
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, errors.Join(errors.New("result journal must be a regular file"), err)
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	known, confirmed := map[string]bool{}, map[string]bool{}
	for _, ref := range files {
		known[ref.SHA256] = true
	}
	end := bytes.LastIndexByte(data, '\n') + 1
	for _, hash := range strings.Fields(string(data[:end])) {
		if !known[hash] {
			return nil, errors.New("conflicting output publication acknowledgement")
		}
		confirmed[hash] = true
	}
	if err := f.Truncate(int64(end)); err != nil {
		return nil, err
	}
	if _, err := f.Seek(int64(end), io.SeekStart); err != nil {
		return nil, err
	}
	return confirmed, f.Sync()
}
