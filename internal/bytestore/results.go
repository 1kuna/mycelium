package bytestore

import (
	"bufio"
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

// declaration is one parsed output: a file, a folder written "name/", or a
// glob matched against a file or any of its parent directories.
type declaration struct {
	base         string
	folder, glob bool
}

func parseDeclaration(text string) declaration {
	base, folder := strings.CutSuffix(text, "/")
	return declaration{base, folder, !folder && strings.ContainsAny(text, "*?[")}
}

func (d declaration) valid() bool {
	if !validName(d.base) {
		return false
	}
	_, err := path.Match(d.base, "")
	return !d.glob || err == nil
}

func (d declaration) covers(name string) bool {
	switch {
	case d.folder:
		return strings.HasPrefix(name, d.base+"/")
	case !d.glob:
		return name == d.base
	}
	for ; name != "." && name != "/"; name = path.Dir(name) {
		if ok, _ := path.Match(d.base, name); ok {
			return true
		}
	}
	return false
}

func ValidOutputDeclaration(text string) bool { return parseDeclaration(text).valid() }

func CoversOutput(text, name string) bool { return parseDeclaration(text).covers(name) }

// MatchOutputNames requires every name to be declared and every declaration
// to cover some name.
func MatchOutputNames(outputs map[string]string, names iter.Seq[string]) error {
	uncovered := map[string]declaration{}
	for text := range outputs {
		uncovered[text] = parseDeclaration(text)
	}
	all := maps.Clone(uncovered)
	for name := range names {
		declared := false
		for text, d := range all {
			if d.covers(name) {
				declared = true
				delete(uncovered, text)
			}
		}
		if !declared {
			return errors.New("complete output manifest required")
		}
	}
	if len(uncovered) > 0 {
		return errors.New("missing output")
	}
	return nil
}

// ListOutputs expands declarations to regular files in root. A folder or glob
// matching nothing, or reaching a link or special file, is refused. Inputs
// and worker-owned files are never outputs.
func ListOutputs(root *os.Root, outputs map[string]string, inputs Manifest) ([]string, error) {
	found := map[string]bool{}
	for _, text := range slices.Sorted(maps.Keys(outputs)) {
		refuse := func(step string, err error) ([]string, error) {
			return nil, &ResultManifestError{Step: step, Name: text, Cause: err}
		}
		d := parseDeclaration(text)
		if !d.valid() {
			return refuse("output_path", errors.New("invalid output declaration"))
		}
		if !d.folder && !d.glob {
			found[d.base] = true
			continue
		}
		roots := []string{d.base}
		if d.glob {
			var err error
			if roots, err = fs.Glob(root.FS(), d.base); err != nil {
				return refuse("output_path", err)
			}
		}
		matched := false
		for _, top := range slices.DeleteFunc(roots, workerOwned) {
			if d.folder {
				info, err := root.Lstat(top)
				if err != nil {
					return refuse("output_path", err)
				}
				if !info.IsDir() {
					return refuse("output_validation", errors.New("output folder must be a directory"))
				}
			}
			err := fs.WalkDir(root.FS(), top, func(name string, entry fs.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				if !entry.Type().IsRegular() {
					return ErrNotRegular
				}
				if _, input := inputs[name]; !input && !workerOwned(name) {
					found[name], matched = true, true
				}
				return nil
			})
			if err != nil {
				return refuse("output_validation", err)
			}
		}
		if !matched {
			return refuse("output_path", errors.New("output folder or glob matched no files"))
		}
	}
	return slices.Sorted(maps.Keys(found)), nil
}

// workerOwned names files the worker keeps in the workdir for itself.
func workerOwned(name string) bool {
	top := strings.SplitN(name, "/", 2)[0]
	return strings.HasPrefix(top, ".myce-") || strings.HasPrefix(top, ".result-spool-")
}

// ResultTransfer publishes an exited attempt's outputs from Directory, its
// existing publication folder: outputs.json, blobs/ and "confirmed", the
// append-only journal of digests the queue accepted.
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
	if err := r.Fence(ctx, r.Record.Owner); err != nil || len(r.Record.Outputs) == 0 {
		return nil, err // Inline attempts may have no work directory.
	}
	if err := os.MkdirAll(filepath.Join(r.Directory, "blobs"), 0700); err != nil {
		return nil, err
	}
	if r.Parent != "" {
		if err := syncPath(r.Parent, r.Directory); err != nil {
			return nil, err
		}
	}
	dir, err := os.OpenRoot(r.Directory)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	result, err := r.load(ctx, dir)
	if err != nil {
		return nil, err
	}
	accepted, err := openJournal(dir, result.Files)
	if err != nil {
		return nil, err
	}
	defer accepted.Close()
	pending, queued := Manifest{}, maps.Clone(accepted.has)
	for _, name := range slices.Sorted(maps.Keys(result.Files)) {
		if ref := result.Files[name]; !queued[ref.SHA256] {
			pending[name], queued[ref.SHA256] = ref, true
		}
	}
	stage := Blobs{filepath.Join(r.Directory, "blobs")}
	if !result.Frozen && r.FreezeBeforeUpload {
		for name, ref := range pending {
			if err := r.freeze(ctx, stage, result.Workdir, name, ref); err != nil {
				return nil, &ResultTransferError{Name: name, Cause: err}
			}
		}
		if err := r.unchanged(ctx, result); err != nil {
			return nil, err
		}
		result.Frozen = true
		if err := saveResult(dir, result); err != nil {
			return nil, err
		}
	}
	if err := r.Prepare(ctx, result.Files, pending); err != nil {
		return nil, err
	}
	if err := r.send(ctx, dir, accepted, stage, result, pending); err != nil {
		return nil, err
	}
	if !result.Frozen {
		if err := r.unchanged(ctx, result); err != nil {
			return nil, err
		}
	}
	return result.Files, nil
}

// send uploads pending files a window at a time, journaling each accepted
// digest; the first failure cancels the rest.
func (r ResultTransfer) send(ctx context.Context, dir *os.Root, accepted *journal, stage Blobs, result ResultRecord, pending Manifest) error {
	clock := r.Now
	if clock == nil {
		clock = time.Now // Transfer service time, independent of queue time.
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type outcome struct {
		name    string
		took    time.Duration
		failure error
	}
	results := make(chan outcome)
	queue := slices.Sorted(maps.Keys(pending))
	window := &uploadWindow{limit: 1, since: clock()}
	var failed error
	running := 0
	for {
		for failed == nil && len(queue) > 0 && running < window.limit {
			name := queue[0]
			queue, running = queue[1:], running+1
			go func() {
				began := clock()
				err := r.sendOne(ctx, stage, result, name, pending[name])
				results <- outcome{name, clock().Sub(began), err}
			}()
		}
		if running == 0 {
			return failed
		}
		done := <-results
		running--
		err := done.failure
		if err == nil {
			err = accepted.add(pending[done.name].SHA256)
		}
		if err != nil {
			if failed == nil {
				failed = &ResultTransferError{Name: done.name, Cause: err}
				cancel()
			}
			continue
		}
		if !r.RetainStage {
			dir.Remove(filepath.Join("blobs", pending[done.name].SHA256))
		}
		window.observe(clock(), done.took)
	}
}

func (r ResultTransfer) sendOne(ctx context.Context, stage Blobs, result ResultRecord, name string, ref Ref) error {
	if err := r.Fence(ctx, result.Owner); err != nil {
		return err
	}
	if !result.Frozen {
		if err := r.freeze(ctx, stage, result.Workdir, name, ref); err != nil {
			return err
		}
	}
	blob, err := stage.Open(ctx, ref)
	if err != nil {
		return err
	}
	defer blob.Close()
	return r.Upload(ctx, ref, blob)
}

// uploadWindow grows by doubling while each round's mean service time shows
// no queueing. Once requests queue, it holds the measured completions per
// unit time times the fastest service time, plus one request to probe.
type uploadWindow struct {
	limit, done   int
	fastest, busy time.Duration
	since         time.Time
	queued        bool
}

func (w *uploadWindow) observe(now time.Time, took time.Duration) {
	if took <= 0 {
		return
	}
	if w.fastest == 0 {
		w.fastest = took
	}
	w.fastest = min(w.fastest, took)
	w.done++
	w.busy += took
	if w.done < w.limit {
		return
	}
	if span := float64(now.Sub(w.since)); span > 0 {
		perNanosecond := float64(w.done) / span
		waiting := float64(w.busy/time.Duration(w.done) - w.fastest)
		w.queued = w.queued || perNanosecond*waiting >= 1
		if !w.queued {
			w.limit *= 2
		} else {
			w.limit = max(1, int(math.Ceil(perNanosecond*float64(w.fastest)))+1)
		}
	}
	w.done, w.busy, w.since = 0, 0, now
}

// syncPath makes the path from parent down to dir durable.
func syncPath(parent, dir string) error {
	rel, err := filepath.Rel(parent, dir)
	if err != nil {
		return err
	}
	if rel != "." && !validName(filepath.ToSlash(rel)) {
		return errors.New("result publication is outside its managed root")
	}
	top, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer top.Close()
	return syncUp(top, rel, syncDir)
}

// load returns the saved record for this attempt, or lists, identifies,
// stamps and saves its outputs.
func (r ResultTransfer) load(ctx context.Context, dir *os.Root) (ResultRecord, error) {
	data, err := dir.ReadFile("outputs.json")
	if err == nil {
		var saved ResultRecord
		if json.Unmarshal(data, &saved) != nil || !r.sameAttempt(saved) {
			return ResultRecord{}, errors.New("conflicting output publication snapshot")
		}
		return saved, saved.check()
	}
	if !errors.Is(err, os.ErrNotExist) {
		return ResultRecord{}, err
	}
	result := r.Record
	work, err := os.OpenRoot(result.Workdir)
	if err != nil {
		return ResultRecord{}, &ResultManifestError{Step: "output_path", Cause: err}
	}
	defer work.Close()
	names, err := ListOutputs(work, result.Outputs, r.Inputs)
	if err != nil {
		return ResultRecord{}, err
	}
	result.Files, result.Metadata = make(Manifest, len(names)), map[string]string{}
	for _, name := range names {
		if err := r.identify(ctx, work, name, &result); err != nil {
			return ResultRecord{}, &ResultManifestError{Step: "output_validation", Name: name, Cause: err}
		}
	}
	if err := result.check(); err != nil {
		return ResultRecord{}, err
	}
	return result, saveResult(dir, result)
}

// check requires a valid manifest that the declarations cover exactly.
func (r ResultRecord) check() error {
	if err := r.Files.Validate(); err != nil {
		return err
	}
	return MatchOutputNames(r.Outputs, maps.Keys(r.Files))
}

func (r ResultTransfer) sameAttempt(saved ResultRecord) bool {
	return saved.Owner == r.Record.Owner && saved.Queue == r.Record.Queue &&
		saved.Workdir == r.Record.Workdir && maps.Equal(saved.Outputs, r.Record.Outputs)
}

// identify hashes one output and stamps it and each unstamped directory
// above it.
func (r ResultTransfer) identify(ctx context.Context, work *os.Root, name string, result *ResultRecord) error {
	f, err := OpenRegular(work, name)
	if err != nil {
		return err
	}
	ref, err := Identify(ctx, f)
	f.Close()
	if err != nil {
		return err
	}
	result.Files[name] = ref
	for p := name; ; p = path.Dir(p) {
		if _, stamped := result.Metadata[p]; stamped {
			return nil
		}
		if result.Metadata[p], err = stamp(work, p); err != nil {
			return err
		}
		if p == "." {
			return nil
		}
	}
}

// unchanged checks that no output or folder changed since it was stamped,
// and that the declarations still list exactly the same files.
func (r ResultTransfer) unchanged(ctx context.Context, result ResultRecord) error {
	work, err := os.OpenRoot(result.Workdir)
	if err != nil {
		return err
	}
	defer work.Close()
	for _, name := range slices.Sorted(maps.Keys(result.Metadata)) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if now, err := stamp(work, name); err != nil || now != result.Metadata[name] {
			return &ResultManifestError{Step: "output_validation", Name: name, Cause: errors.New("output changed after publication began")}
		}
	}
	setChanged := func(name string) error {
		return &ResultManifestError{Step: "output_validation", Name: name, Cause: errors.New("output set changed after publication began")}
	}
	names, err := ListOutputs(work, result.Outputs, r.Inputs)
	if err != nil || len(names) != len(result.Files) {
		return setChanged("")
	}
	for _, name := range names {
		if _, listed := result.Files[name]; !listed {
			return setChanged(name)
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
	st, change, ok := statOf(info)
	if !ok || !info.IsDir() && !info.Mode().IsRegular() {
		return "", errors.New("output identity unavailable")
	}
	fields := []any{info.Size(), info.Mode(), info.ModTime().UnixNano(), st.Dev, st.Ino, change}
	encoded, err := json.Marshal(fields)
	return RefOf(encoded).SHA256, err
}

func saveResult(dir *os.Root, result ResultRecord) error {
	encoded, err := json.Marshal(result)
	if err == nil {
		err = writeRecord(dir, "outputs.json", encoded, 0600, true)
	}
	return err
}

// freeze copies an output into the stage unless a verified copy is there.
func (r ResultTransfer) freeze(ctx context.Context, stage Blobs, workdir, name string, ref Ref) error {
	switch staged, err := stage.Open(ctx, ref); {
	case err == nil:
		return staged.Close()
	case !errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrIntegrity):
		return err
	}
	work, err := os.OpenRoot(workdir)
	if err != nil {
		return err
	}
	defer work.Close()
	src, err := OpenRegular(work, name)
	if err != nil {
		return err
	}
	defer src.Close()
	reserve := func() (func(), error) { return r.Reserve(ctx, stage.Dir, ref.SizeBytes) }
	return stage.Import(ctx, ref, src, reserve)
}

// journal is the "confirmed" file: one accepted digest per line. A torn
// last line from a crash is dropped when it opens.
type journal struct {
	*os.File
	has map[string]bool
}

func openJournal(dir *os.Root, files Manifest) (*journal, error) {
	f, err := dir.OpenFile("confirmed", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	j := &journal{f, map[string]bool{}}
	if err = j.load(files); err == nil {
		err = syncDir(dir, ".")
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return j, nil
}

func (j *journal) load(files Manifest) error {
	if info, err := j.Stat(); err != nil || !info.Mode().IsRegular() {
		return errors.Join(errors.New("result journal must be a regular file"), err)
	}
	content, err := io.ReadAll(j.File)
	if err != nil {
		return err
	}
	whole := int64(bytes.LastIndexByte(content, '\n') + 1)
	known := map[string]bool{}
	for _, ref := range files {
		known[ref.SHA256] = true
	}
	lines := bufio.NewScanner(bytes.NewReader(content[:whole]))
	for lines.Scan() {
		if digest := lines.Text(); digest != "" {
			if !known[digest] {
				return errors.New("conflicting output publication acknowledgement")
			}
			j.has[digest] = true
		}
	}
	if err := j.Truncate(whole); err != nil {
		return err
	}
	if _, err := j.Seek(whole, io.SeekStart); err != nil {
		return err
	}
	return j.Sync()
}

func (j *journal) add(digest string) error {
	if _, err := j.WriteString(digest + "\n"); err != nil {
		return err
	}
	return j.Sync()
}
