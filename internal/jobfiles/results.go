package jobfiles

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
	"reflect"
	"slices"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/filestore"
)

type Attempt struct {
	Recovery bool   `json:"recovery,omitempty"`
	Progress int64  `json:"progress,omitempty"`
	ID       string `json:"id"`
	Attempt  int    `json:"attempt"`
	Machine  string `json:"machine"`
	Session  string `json:"session"`
}

type ResultRecord struct {
	Owner    Attempt           `json:"owner"`
	Queue    string            `json:"queue"`
	Workdir  string            `json:"workdir"`
	Outputs  map[string]string `json:"outputs"`
	Files    Manifest          `json:"files"`
	Metadata map[string]string `json:"metadata"`
	Frozen   bool              `json:"frozen,omitempty"`
}

// ResultManifestError describes an absent or invalid command-produced output.
// The result can settle with this diagnostic. A transport or persistence
// failure keeps the attempt in custody for retry.
type ResultManifestError struct {
	Step, Name string
	Cause      error
}

func (e *ResultManifestError) Error() string { return e.Cause.Error() }
func (e *ResultManifestError) Unwrap() error { return e.Cause }

// ResultTransferError identifies the declared file whose delivery needs retry.
type ResultTransferError struct {
	Name  string
	Cause error
}

func (e *ResultTransferError) Error() string { return e.Cause.Error() }
func (e *ResultTransferError) Unwrap() error { return e.Cause }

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

func outputDecl(declaration string) (base string, folder, pattern bool, err error) {
	base, folder = strings.CutSuffix(declaration, "/")
	if !relativeName(base) {
		return "", false, false, errors.New("invalid output declaration")
	}
	pattern = !folder && strings.ContainsAny(base, "*?[")
	if pattern {
		_, err = path.Match(base, "")
	}
	return base, folder, pattern, err
}

func ValidOutputDeclaration(declaration string) bool {
	_, _, _, err := outputDecl(declaration)
	return err == nil
}

func ValidateOutputs(outputs map[string]string, files Manifest) error {
	if _, err := ValidateManifest(files); err != nil {
		return err
	}
	return MatchOutputNames(outputs, maps.Keys(files))
}

func MatchOutputNames(outputs map[string]string, names iter.Seq[string]) error {
	covered := make(map[string]bool, len(outputs))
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
			matches, err = fs.Glob(root.FS(), base)
			if err != nil {
				return failed("output_path", err)
			}
		}
		found := false
		for _, match := range matches {
			if workerOwned(match) {
				continue
			}
			if folder {
				info, err := root.Lstat(match)
				if err != nil {
					return failed("output_path", err)
				}
				if !info.IsDir() {
					return failed("output_validation", errors.New("output folder must be a directory"))
				}
			}
			err = fs.WalkDir(root.FS(), match, func(name string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if entry.IsDir() {
					return nil
				}
				if !entry.Type().IsRegular() {
					return errors.New("file must be regular")
				}
				if _, input := inputs[name]; !input && !workerOwned(name) {
					names[name], found = true, true
				}
				return nil
			})
			if err != nil {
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

type ResultTransfer struct {
	Directory          string // Existing exact-attempt publication directory.
	Parent             string // Managed root whose path to Directory must survive restart.
	LegacySpool        string // Optional predecessor output spool, opened only for recovery.
	Exited             bool
	FreezeBeforeUpload bool
	RetainStage        bool
	Record             ResultRecord
	Inputs             Manifest
	Reserve            func(context.Context, string, int64) (func(), error)
	Fence              func(context.Context, Attempt) error
	Prepare            func(context.Context, Manifest, Manifest) error // Existing result reservation and preflight.
	Upload             func(context.Context, Ref, *os.File) error
	Now                func() time.Time
}

// Publish closes local custody over a fixed set of result files before it
// transfers any of them. The append-only confirmed journal is compatible with
// a restarted predecessor. Only the queue's accepted upload may extend it.
func (r ResultTransfer) Publish(ctx context.Context) (Manifest, error) {
	if !r.Exited {
		return nil, errors.New("result publication requires a released process")
	}
	if err := r.Fence(ctx, r.Record.Owner); err != nil {
		return nil, err
	}
	if len(r.Record.Outputs) == 0 {
		return nil, nil // Inline attempts may not have a work directory.
	}
	if err := os.MkdirAll(filepath.Join(r.Directory, "blobs"), 0700); err != nil {
		return nil, err
	}
	if r.Parent != "" {
		if err := syncResultAncestors(r.Parent, r.Directory); err != nil {
			return nil, err
		}
	}
	root, err := os.OpenRoot(r.Directory)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	record, err := r.loadResult(ctx, root)
	if err != nil {
		return nil, err
	}
	confirmed, journal, err := openResultJournal(root, record.Files)
	if err != nil {
		return nil, err
	}
	defer journal.Close()
	local := filestore.Store{Dir: filepath.Join(r.Directory, "blobs")}
	sourceDir := record.Workdir
	fromLegacy := false
	if !record.Frozen && r.LegacySpool != "" {
		legacy, err := r.readLegacyResult()
		if err == nil && maps.Equal(legacy, record.Files) {
			sourceDir = filepath.Join(r.LegacySpool, "data")
			fromLegacy = true
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	remaining := Manifest{}
	seen := map[string]bool{}
	for _, name := range slices.Sorted(maps.Keys(record.Files)) {
		ref := record.Files[name]
		if confirmed[ref.SHA256] || seen[ref.SHA256] {
			continue
		}
		remaining[name] = ref
		seen[ref.SHA256] = true
	}
	if !record.Frozen && (r.FreezeBeforeUpload || fromLegacy) {
		for name, ref := range remaining {
			if err := r.freeze(ctx, local, false, sourceDir, name, ref); err != nil {
				return nil, &ResultTransferError{Name: name, Cause: err}
			}
		}
		if !fromLegacy {
			if err := r.checkResult(ctx, record); err != nil {
				return nil, err
			}
		}
		record.Frozen = true
		if err := saveResultRecord(root, record); err != nil {
			return nil, err
		}
	}
	if err := r.Prepare(ctx, record.Files, remaining); err != nil {
		return nil, err
	}
	if err := r.sendRemaining(ctx, root, journal, local, sourceDir, record, remaining); err != nil {
		return nil, err
	}
	if !record.Frozen {
		if err := r.checkResult(ctx, record); err != nil {
			return nil, err
		}
	}
	return record.Files, nil
}

func (r ResultTransfer) sendRemaining(ctx context.Context, root *os.Root, journal *os.File, local filestore.Store, sourceDir string, record ResultRecord, pending Manifest) error {
	if r.Now == nil {
		r.Now = time.Now // Measures transfer service, independent of queue time.
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type completed struct {
		name    string
		ref     Ref
		service time.Duration
		err     error
	}
	done := make(chan completed)
	names := slices.Sorted(maps.Keys(pending))
	window := uploadWindow{limit: 1, started: r.Now()}
	var first error
	next, active := 0, 0
	for next < len(names) || active > 0 {
		for first == nil && next < len(names) && active < window.limit {
			name := names[next]
			ref := pending[name]
			next++
			active++
			go func() {
				start := r.Now()
				err := r.sendOutput(ctx, local, sourceDir, name, record, ref)
				done <- completed{name, ref, r.Now().Sub(start), err}
			}()
		}
		if active == 0 {
			break
		}
		accepted := <-done
		active--
		err := accepted.err
		if err == nil {
			_, err = journal.WriteString(accepted.ref.SHA256 + "\n")
			if err == nil {
				err = journal.Sync()
			}
			if err == nil && !r.RetainStage {
				_ = root.Remove(filepath.Join("blobs", accepted.ref.SHA256))
			}
			window.observe(r.Now(), accepted.service)
		}
		if err != nil && first == nil {
			first = &ResultTransferError{Name: accepted.name, Cause: err}
			cancel()
		}
	}
	return first
}

func (r ResultTransfer) sendOutput(ctx context.Context, local filestore.Store, sourceDir, name string, record ResultRecord, ref Ref) error {
	if err := r.Fence(ctx, record.Owner); err != nil {
		return err
	}
	if !record.Frozen {
		if err := r.freeze(ctx, local, false, sourceDir, name, ref); err != nil {
			return err
		}
	}
	f, err := local.Open(ctx, ref)
	if err != nil {
		return err
	}
	return errors.Join(r.Upload(ctx, ref, f), f.Close())
}

// Increase the window while transfer service has less than one request queued.
// Once work queues up, keep the measured bandwidth-delay product plus a probe.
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

func syncResultAncestors(parent, directory string) error {
	path, err := filepath.Rel(parent, directory)
	if err != nil {
		return err
	}
	if path != "." && !relativeName(path) {
		return errors.New("result publication is outside its managed root")
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	for name := path; ; name = filepath.Dir(name) {
		if err := syncDir(root, name); err != nil {
			return err
		}
		if name == "." {
			return nil
		}
	}
}
func (r ResultTransfer) loadResult(ctx context.Context, root *os.Root) (ResultRecord, error) {
	record := r.Record
	data, err := root.ReadFile("outputs.json")
	if err == nil {
		var saved ResultRecord
		if json.Unmarshal(data, &saved) != nil || saved.Owner != record.Owner || saved.Queue != record.Queue ||
			saved.Workdir != record.Workdir || !maps.Equal(saved.Outputs, record.Outputs) {
			return ResultRecord{}, errors.New("conflicting output publication snapshot")
		}
		return saved, ValidateOutputs(saved.Outputs, saved.Files)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ResultRecord{}, err
	}
	if r.LegacySpool != "" {
		files, err := r.readLegacyResult()
		if err == nil {
			record.Files = files
			return record, saveResultRecord(root, record)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return ResultRecord{}, err
		}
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
	record.Files = make(Manifest, len(names))
	record.Metadata = make(map[string]string, len(names))
	for _, name := range names {
		f, err := filestore.OpenRegular(work, name)
		if err != nil {
			return ResultRecord{}, &ResultManifestError{Step: "output_validation", Name: name, Cause: err}
		}
		ref, err := filestore.IdentifyOpen(ctx, f)
		if err := errors.Join(err, f.Close()); err != nil {
			return ResultRecord{}, &ResultManifestError{Step: "output_validation", Name: name, Cause: err}
		}
		record.Files[name] = ref
		for p := name; ; p = path.Dir(p) {
			if _, exists := record.Metadata[p]; exists {
				break
			}
			stamp, err := resultMetadata(work, p)
			if err != nil {
				return ResultRecord{}, &ResultManifestError{Step: "output_validation", Name: name, Cause: err}
			}
			record.Metadata[p] = stamp
			if p == "." {
				break
			}
		}
	}
	if err := ValidateOutputs(record.Outputs, record.Files); err != nil {
		return ResultRecord{}, err
	}
	return record, saveResultRecord(root, record)
}

func (r ResultTransfer) checkResult(ctx context.Context, record ResultRecord) error {
	work, err := os.OpenRoot(record.Workdir)
	if err != nil {
		return err
	}
	defer work.Close()
	for name, expected := range record.Metadata {
		if err := ctx.Err(); err != nil {
			return err
		}
		stamp, err := resultMetadata(work, name)
		if err != nil || stamp != expected {
			return &ResultManifestError{Step: "output_validation", Name: name, Cause: errors.New("output changed after publication began")}
		}
	}
	names, err := ListOutputs(work, record.Outputs, r.Inputs)
	if err != nil || len(names) != len(record.Files) {
		return &ResultManifestError{Step: "output_validation", Cause: errors.New("output set changed after publication began")}
	}
	for _, name := range names {
		if _, ok := record.Files[name]; !ok {
			return &ResultManifestError{Step: "output_validation", Name: name, Cause: errors.New("output set changed after publication began")}
		}
	}
	return nil
}

func resultMetadata(work *os.Root, name string) (string, error) {
	info, err := work.Lstat(name)
	if err != nil {
		return "", err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() && !info.IsDir() {
		return "", errors.New("output identity unavailable")
	}
	fields := reflect.ValueOf(st).Elem()
	change := fields.FieldByName("Ctim")
	if !change.IsValid() {
		change = fields.FieldByName("Ctimespec")
	}
	if !change.IsValid() {
		return "", errors.New("output change time unavailable")
	}
	data, err := json.Marshal([]any{info.Size(), info.Mode(), info.ModTime().UnixNano(), st.Dev, st.Ino, change.Interface()})
	return refForBytes(data).SHA256, err
}
func saveResultRecord(root *os.Root, record ResultRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return writeRecord(root, "outputs.json", data)
}

func (r ResultTransfer) readLegacyResult() (Manifest, error) {
	root, err := os.OpenRoot(r.LegacySpool)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := filestore.OpenRegular(root, "manifest.json")
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var saved struct {
		Attempt
		Policy string   `json:"policy"`
		Files  Manifest `json:"files"`
	}
	if err := json.NewDecoder(f).Decode(&saved); err != nil || saved.Policy != "local-spool/1" || saved.Attempt != r.Record.Owner {
		return nil, errors.New("conflicting legacy output manifest")
	}
	return saved.Files, ValidateOutputs(r.Record.Outputs, saved.Files)
}

func (r ResultTransfer) freeze(ctx context.Context, store filestore.Store, frozen bool, sourceDir, name string, ref Ref) error {
	blob, err := store.Open(ctx, ref)
	if err == nil {
		return blob.Close()
	}
	if frozen || !errors.Is(err, os.ErrNotExist) && !errors.Is(err, filestore.ErrIntegrity) {
		return err
	}
	work, err := os.OpenRoot(sourceDir)
	if err != nil {
		return err
	}
	defer work.Close()
	source, err := filestore.OpenRegular(work, name)
	if err != nil {
		return err
	}
	defer source.Close()
	blob, err = store.Import(ctx, ref, source, func() (func(), error) {
		return r.Reserve(ctx, store.Dir, ref.SizeBytes)
	})
	if err != nil {
		return err
	}
	return blob.Close()
}

func openResultJournal(root *os.Root, files Manifest) (map[string]bool, *os.File, error) {
	journal, err := root.OpenFile("confirmed", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, nil, err
	}
	confirmed, err := readResultJournal(journal, files)
	if err == nil {
		err = syncDir(root, ".")
	}
	if err != nil {
		return nil, nil, errors.Join(err, journal.Close())
	}
	return confirmed, journal, nil
}

func readResultJournal(f *os.File, files Manifest) (map[string]bool, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("result journal must be a regular file")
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
	for _, hash := range strings.Split(string(data[:end]), "\n") {
		if hash == "" {
			continue
		}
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
