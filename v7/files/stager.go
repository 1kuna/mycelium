package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/semaphore"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/internal/launch"
	"mycelium/v7/localfs"
)

// Stager copies an attempt's inputs to this machine's disk first,
// through a cache shared by every attempt on the machine. Layout under the
// cache root:
//
//	files/SHA256   one verified file: an upload, a dependency output, a stored
//	               or NAS shared input, a source bundle
//	trees/ID       a verified tree: an unpacked archive, a manifest tree, a
//	               model snapshot (ID is its content identity, see the keys)
//	uses/KEY/...   one record per attempt folder reading the entry
//	tmp/partial/ID     unpublished snapshot bytes, evictable under the tree lock
//	tmp/           entries being built; they appear whole or not at all
//
// Every entry is keyed by content identity, so the same bytes are fetched
// once whatever source or job names them. An entry is in use while an
// attempt folder that recorded it still exists: the sweep never takes it,
// and nothing has to remember to release it.
type Stager struct {
	private bool
	public  *Stager // the machine's cache, where a private stager keeps public models
	keeper  *Keeper
	root    string
	nas     string
	giveWay *giveWay
	t       contract.Transfer
	sweep   contract.Sweeper
	hub     hub
	moved   *meter
	chunks  *chunkIndex // parts of cached files a download can reuse
	link    func(string, string) error

	evictions atomic.Uint64
	staging   sync.RWMutex
	mu        sync.Mutex
	locks     map[string]*entry
}

// StagerOption configures NewStager.
type StagerOption func(*Stager)

// WithHub sets the model hub endpoint (HTTPS, or HTTP on loopback) and the
// worker-local secret file holding hf_token. The token is read when used,
// sent only to that endpoint, and never logged.
func WithHub(endpoint, tokenFile string, hc *http.Client) StagerOption {
	return func(s *Stager) {
		if endpoint != "" {
			s.hub.endpoint = strings.TrimRight(endpoint, "/")
		}
		s.hub.tokenFile = tokenFile
		if hc != nil {
			s.hub.hc = hc
		}
	}
}

// NewStager returns the machine's stager over cacheRoot, reading shared
// inputs under nasRoot ("" = no NAS). It registers its cache with the sweep.
func NewStager(cacheRoot, nasRoot string, t contract.Transfer, s contract.Sweeper, opts ...StagerOption) *Stager {
	moved := meterOf(t)
	st := &Stager{root: cacheRoot, nas: nasRoot, giveWay: newGiveWay(t), t: t, sweep: s, locks: map[string]*entry{}, moved: moved, link: os.Link, chunks: newChunkIndex(cacheRoot),
		hub: hub{idle: maxRetransmit, endpoint: defaultHub, hc: http.DefaultClient, moved: moved}}
	for _, o := range opts {
		o(st)
	}
	for _, d := range []string{"files", "trees", "uses", "tmp", "chunks"} {
		os.MkdirAll(filepath.Join(cacheRoot, d), 0o755)
	}
	if s != nil {
		s.Register(st)
	}
	return st
}

// privateInputs is where an ephemeral attempt with this work folder caches.
func privateInputs(dir string) string { return filepath.Join(filepath.Dir(dir), "scratch", "inputs") }

// Stage stages l into the work folder dir: the source bundle unpacked,
// each uploaded and dependency input copied to its destination (the job may
// change its copy), and each shared input and model snapshot verified in the
// cache and named in Env.
func (s *Stager) Stage(ctx context.Context, l contract.Launch, dir string) (contract.Staged, error) {
	s.staging.RLock()
	defer s.staging.RUnlock()
	ctx = context.WithValue(ctx, startingKey{}, true)
	if l.WorkerData != contract.WorkerDataEphemeral {
		Ran(s.sweep)
	}
	if l.WorkerData == contract.WorkerDataEphemeral {
		// Nothing fetched for this attempt enters the shared cache. The work
		// folder and this cache are siblings under the same custody root.
		private := &Stager{private: true, root: privateInputs(dir),
			nas: s.nas, giveWay: s.giveWay, t: s.t, sweep: s.sweep, hub: s.hub, moved: s.moved, chunks: s.chunks, locks: map[string]*entry{}}
		for _, sub := range []string{"files", "trees", "uses", "tmp"} {
			if err := os.MkdirAll(filepath.Join(private.root, sub), 0700); err != nil {
				return contract.Staged{}, err
			}
		}
		if !l.NoRetainedData {
			private.public = s
		}
		s = private
	}
	out := contract.Staged{Env: map[string]string{}}
	ctx = context.WithValue(ctx, inputTimingKey{}, &stageTimings{slowest: &out.SlowestInput})
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return out, err
	}
	var findings []error
	if l.Class == "eval" && len(l.Sidecars) == 1 && l.Source != nil && len(l.Inputs) != 0 {
		files := maps.Clone(l.Inputs)
		maps.DeleteFunc(files, func(name string, _ contract.FileRef) bool { return contract.SourcePart(name) })
		out.Eval = &contract.EvalInputs{Source: *l.Source, Files: files}
	}
	names, err := namesFor(l.Variant.Target, filepath.Dir(dir))
	if err != nil {
		return out, err
	}
	defer names.Close()
	if l.Pin != nil {
		n, err := s.stagePin(ctx, dir, l, names, &out)
		out.Bytes += n
		if err != nil {
			return out, err
		}
	}
	// Inputs overlay the source, so all of it is unpacked first.
	var source []contract.FileRef
	if l.Source != nil {
		source = append(source, *l.Source)
	}
	inputs := slices.Sorted(maps.Keys(l.Inputs))
	inputs = slices.DeleteFunc(inputs, func(dest string) bool {
		part := contract.SourcePart(dest)
		if part {
			source = append(source, l.Inputs[dest])
		}
		return part
	})
	n, err := s.stageSource(ctx, source, dir, names)
	out.Bytes += n
	if err != nil {
		findings = append(findings, err)
	}
	for _, dest := range inputs {
		ref := l.Inputs[dest]
		n, err := s.stageFile(ctx, ref, dir, dest, names)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("input %q (%s)", dest, ref.SHA256), err))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(l.SharedInputs)) {
		in := l.SharedInputs[name]
		path, n, err := s.shared(ctx, in, dir, names != nil)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("shared input %q (%s)", name, in.SHA256), err))
			continue
		}
		out.Env[contract.EnvInputPrefix+strings.ToUpper(name)] = path
	}
	for _, name := range slices.Sorted(maps.Keys(l.Models)) {
		model := l.Models[name]
		path, n, err := s.model(ctx, model, dir, names != nil)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("model snapshot %q (%s@%s)", name, model.Repo, model.Revision), err))
			continue
		}
		out.Env[contract.EnvModelPrefix+strings.ToUpper(name)] = path
		if s.private && !strings.HasPrefix(path, s.root) {
			out.SharedModels = append(out.SharedModels, model.Repo+"@"+model.Revision)
		}
	}
	return out, errors.Join(findings...)
}

// Owes is what Stage will at least write for l on dir's volume, so that nothing
// is evicted for a launch it would then refuse: written on the disk in all, and
// held of the storage reservation at once, which work folders don't count
// against. It leaves out what only a download tells, and what another launch is
// fetching.
func (s *Stager) Owes(ctx context.Context, l contract.Launch, dir string) (written, held uint64, err error) {
	root := s.root
	private := l.WorkerData == contract.WorkerDataEphemeral
	if private {
		root = privateInputs(dir)
	}
	dir = existing(dir)
	here, err := device(dir)
	if err != nil {
		return 0, 0, err
	}
	cache, err := device(s.root)
	if err != nil {
		return 0, 0, err
	}
	clones := s.clones(dir)
	var fetched, largest uint64
	seen := map[string]bool{}
	// fetch counts an entry that is not cached, and returns the path of one that is.
	fetch := func(key string, bytes uint64) string {
		if seen[key] {
			return ""
		}
		seen[key] = true
		lock := s.keyLock(key)
		if !lock.TryAcquire(1) {
			return ""
		}
		defer lock.Release(1)
		for _, path := range []string{filepath.Join(root, key), keptPath(root, path.Base(key))} {
			if _, err := os.Stat(path); err == nil {
				return path
			}
		}
		if private {
			largest = max(largest, bytes)
		} else if cache == here {
			fetched = contract.AddBytes(fetched, bytes)
		}
		if private || cache == here {
			written = contract.AddBytes(written, bytes)
		}
		return ""
	}
	file := func(dest string, ref contract.FileRef) error {
		size := uint64(max(ref.SizeBytes, 0))
		cached := fetch(contract.FileKey(ref), size)
		if !contract.SourcePart(dest) {
			bytes, err := fileDiskBytes(dir, dest, size)
			if largest = max(largest, bytes); !clones {
				written = contract.AddBytes(written, size)
			}
			return err
		}
		if cached == "" {
			return nil
		}
		bytes, content, err := archiveDiskBytes(ctx, cached, dir, false, ref.SizeBytes)
		if err != nil {
			return ctx.Err() // staging says what is wrong with it
		}
		written, largest = contract.AddBytes(written, content), max(largest, bytes)
		return nil
	}
	if l.Source != nil {
		err = file(contract.SourceBundle, *l.Source)
	}
	err = errors.Join(err, launch.Inputs(l, file))
	for _, in := range l.SharedInputs {
		bytes := uint64(max(in.SizeBytes, 0))
		if len(in.Manifest) > 0 {
			bytes = manifestBytes(in.Manifest)
		}
		fetch(contract.SharedInputKey(in), bytes)
	}
	return max(written, largest), max(fetched, largest), err
}

// clones reports whether copies of cached files take no room in dir.
func (s *Stager) clones(dir string) bool {
	from, err := os.CreateTemp(filepath.Join(s.root, "tmp"), "clone-")
	if err != nil {
		return false
	}
	defer os.Remove(from.Name())
	from.Close()
	to := filepath.Join(dir, "."+filepath.Base(from.Name()))
	defer os.Remove(to)
	return localfs.Clone(from.Name(), to) == nil
}

// Verify the entire launch and locate the optional source before writing
// any work file. Only a frozen eval sidecar needs a dictionary for its
// launcher receipt. Keep that exception within one submission's metadata
// budget. Larger merged jobs still stream and run without a receipt.
func (s *Stager) stagePin(ctx context.Context, dir string, l contract.Launch, names *apart, out *contract.Staged) (uint64, error) {
	if l.Pin.Ref != l.Ref || len(l.Inputs) != 0 || l.Source != nil {
		return 0, launch.ErrInvalid
	}
	pin, err := os.Open(l.InputFile)
	if err != nil {
		return 0, err
	}
	defer pin.Close()
	var source *contract.FileRef
	var parts []contract.FileRef
	var inputs contract.FileManifest
	if l.Class == "eval" && len(l.Sidecars) == 1 && l.Pin.Bytes <= contract.CommandRecordLimit {
		inputs = make(contract.FileManifest)
	}
	_, err = launch.Read(pin, *l.Pin, func(name string, ref contract.FileRef) error {
		if name == contract.SourceBundle {
			source = &ref
		}
		if contract.SourcePart(name) {
			parts = append(parts, ref)
		} else if inputs != nil {
			inputs[name] = ref
		}
		return ctx.Err()
	})
	if err != nil {
		return 0, err
	}
	total, err := s.stageSource(ctx, parts, dir, names)
	if err != nil {
		return total, err
	}
	if source != nil && len(inputs) != 0 {
		out.Eval = &contract.EvalInputs{LaunchSHA256: l.Pin.Digest, Source: *source, Files: inputs}
	}
	_, err = launch.Read(pin, *l.Pin, func(dest string, ref contract.FileRef) error {
		if contract.SourcePart(dest) {
			return nil
		}
		n, err := s.stageFile(ctx, ref, dir, dest, names)
		total += n
		if err != nil {
			return nameInput(fmt.Sprintf("input %q (%s)", dest, ref.SHA256), err)
		}
		return nil
	})
	return total, err
}

// stageSource unpacks one source, sent as one or more archives. It fetches them
// all before choosing the time their files share: another job's build output,
// written meanwhile, must still count as older.
func (s *Stager) stageSource(ctx context.Context, parts []contract.FileRef, dir string, names *apart) (total uint64, err error) {
	var ref contract.FileRef
	defer func() {
		if err != nil {
			err = nameInput(fmt.Sprintf("source bundle %s", ref.SHA256), err)
		}
	}()
	timings, _ := ctx.Value(inputTimingKey{}).(*stageTimings)
	type archive struct {
		path   string
		timing contract.InputSetup
	}
	archives := make([]archive, len(parts))
	for i := range parts {
		var n uint64
		ref = parts[i]
		if timings != nil {
			timings.current = &archives[i].timing
		}
		archives[i].path, n, err = s.file(ctx, ref, dir, s.fromQueue(ref))
		if timings != nil {
			timings.current = nil
		}
		if total += n; err != nil {
			return total, err
		}
	}
	unpacked := unpackTime()
	for i := range parts {
		ref = parts[i]
		a := &archives[i]
		began := time.Now()
		err := s.unpackSource(ctx, a.path, ref, dir, names, unpacked)
		if timings != nil {
			a.timing.Total += time.Since(began)
			timings.observe(a.timing)
		}
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (s *Stager) unpackSource(ctx context.Context, path string, ref contract.FileRef, dir string, names *apart, unpacked time.Time) error {
	bytes, _, err := archiveDiskBytes(ctx, path, dir, false, ref.SizeBytes)
	if err != nil {
		return fail("input_staging", "invalid", "", err)
	}
	if err := names.archive(ctx, path, false); err != nil {
		return err
	}
	release, err := s.reserve(ctx, dir, bytes)
	if err != nil {
		return err
	}
	defer release()
	if err := untarFile(ctx, path, dir, false, ref.SizeBytes, unpacked); err != nil {
		var disk *os.PathError
		if errors.As(err, &disk) {
			return err
		}
		return fail("input_staging", "invalid", "", err)
	}
	return nil
}

func (s *Stager) stageFile(ctx context.Context, ref contract.FileRef, dir, dest string, names *apart) (uint64, error) {
	if workerOwned(dest) {
		return 0, &contract.CauseError{Cause: contract.Cause{Operation: "input_staging", Class: "invalid",
			Reason: "top-level .myce-* names are reserved; use an ordinary input name such as inputs.json"}}
	}
	if !cleanName(dest) || !validRef(ref) {
		return 0, fail("input_staging", "invalid", "", errors.New("input names are clean relative paths and need a valid file reference"))
	}
	if err := names.add(dest); err != nil {
		return 0, err
	}
	if timings, _ := ctx.Value(inputTimingKey{}).(*stageTimings); timings != nil {
		var timing contract.InputSetup
		timings.current = &timing
		began := time.Now()
		defer func() {
			timings.current = nil
			timing.Total = time.Since(began)
			timings.observe(timing)
		}()
	}
	path, n, err := s.file(ctx, ref, dir, s.fromQueue(ref))
	if err != nil {
		return n, err
	}
	release, err := s.reserveFile(ctx, dir, dest, uint64(ref.SizeBytes))
	if err != nil {
		return n, err
	}
	defer release()
	mode := os.FileMode(0o644)
	if ref.Executable {
		mode = 0o755
	}
	return n, placeCopy(ctx, path, filepath.Join(dir, filepath.FromSlash(dest)), mode)
}

// nameInput attaches only submitted identifiers. The underlying error can
// contain absolute worker paths and stays in the worker log.
func nameInput(subject string, err error) error {
	if group, ok := err.(interface{ Unwrap() []error }); ok {
		findings := group.Unwrap()
		named := make([]error, 0, len(findings))
		for _, finding := range findings {
			named = append(named, nameInput(subject, finding))
		}
		return errors.Join(named...)
	}
	cause, ok := CauseOf(err)
	if !ok {
		return err
	}
	if cause.Reason != "" {
		subject += ", " + cause.Reason
	}
	cause.Reason = subject
	return &contract.CauseError{Cause: cause, Err: err}
}

// ---- Shared inputs ----------------------------------------------------------

// shared stages one shared input and records dir as its reader. Forms: one
// file (stored in the queue, or on the NAS), an archive unpacked to a tree,
// a tree named by an inline manifest, or a tree named by a manifest file.
func (s *Stager) shared(ctx context.Context, in contract.SharedInput, dir string, guest bool) (string, uint64, error) {
	ref := contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}
	if in.NAS != "" && !cleanName(in.NAS) || in.ManifestFile != "" && !cleanName(in.ManifestFile) {
		return "", 0, fail("input_staging", "invalid", "", errors.New("shared input paths are relative to the NAS root"))
	}
	if in.UsesNAS() && s.nas == "" {
		return "", 0, nameInput(contract.NASRootRequired,
			fail("input_staging", "storage_unconfigured", "", errors.New("this machine has no NAS root")))
	}
	key := contract.SharedInputKey(in)
	var build func(context.Context, string, func(uint64) error) (uint64, error)
	var names func(*apart) error // names every file of the tree
	var bytes uint64
	var size uint64
	var err error
	switch {
	case len(in.Manifest) > 0:
		bytes, err = manifestDiskBytes(s.root, in.Manifest)
		names = func(a *apart) error { return a.manifest(in.Manifest) }
		build = func(ctx context.Context, tmp string, _ func(uint64) error) (uint64, error) {
			if err := s.apart(guest, tmp, names); err != nil {
				return 0, err
			}
			return s.copyTree(ctx, in.NAS, in.Manifest, tmp)
		}
	case in.ManifestFile != "":
		bytes, err = fileDiskBytes(s.root, "tmp/manifest", uint64(max(ref.SizeBytes, 0)))
		names = func(a *apart) error {
			m, err := s.readManifest(ctx, in.ManifestFile, ref, in.UnpackedBytes)
			if err != nil {
				return err
			}
			return a.manifest(m)
		}
		build = func(ctx context.Context, tmp string, reserve func(uint64) error) (uint64, error) {
			m, err := s.readManifest(ctx, in.ManifestFile, ref, in.UnpackedBytes)
			if err != nil {
				return 0, err
			}
			if err := s.apart(guest, tmp, func(a *apart) error { return a.manifest(m) }); err != nil {
				return 0, err
			}
			bytes, err := manifestDiskBytes(tmp, m)
			if err != nil {
				return 0, err
			}
			if err := reserve(bytes); err != nil {
				return 0, err
			}
			n, err := s.copyTree(ctx, in.NAS, m, tmp)
			return n + uint64(ref.SizeBytes), err
		}
	case in.Archive != "":
		if in.Archive != "tar" && in.Archive != "tar.gz" || in.UnpackedBytes <= 0 {
			return "", 0, fail("input_staging", "invalid", "", errors.New("a shared archive is tar or tar.gz with unpacked_bytes"))
		}
		size = uint64(max(ref.SizeBytes, 0))
		names = func(a *apart) error {
			at := a.at + ".archive"
			defer os.Remove(at)
			release, err := s.reserve(s.content(ctx, key), s.root, uint64(max(ref.SizeBytes, 0)))
			if err != nil {
				return err
			}
			defer release()
			if err := s.fetchInput(in.NAS, ref)(ctx, at); err != nil {
				return err
			}
			return a.archive(ctx, at, in.Archive == "tar.gz")
		}
		build = func(ctx context.Context, tmp string, reserve func(uint64) error) (uint64, error) {
			archive := tmp + ".archive"
			bytes, err := fileDiskBytes(tmp, "archive", uint64(max(ref.SizeBytes, 0)))
			if err != nil {
				return 0, err
			}
			hold, err := s.need(s.content(ctx, key), tmp, bytes)
			if err != nil {
				return 0, err
			}
			if hold != nil {
				defer hold.Release()
			}
			defer os.Remove(archive)
			if err := s.fetchInput(in.NAS, ref)(withLanding(ctx, hold, bytes), archive); err != nil {
				return 0, err
			}
			// The verified archive needs no further writes. Free space already
			// reflects its blocks, so only the unpacked tree needs a hold now.
			if hold != nil {
				hold.Finish()
			}
			gz := in.Archive == "tar.gz"
			if err := s.apart(guest, tmp, func(a *apart) error { return a.archive(ctx, archive, gz) }); err != nil {
				return 0, err
			}
			bytes, _, err = archiveDiskBytes(ctx, archive, tmp, gz, in.UnpackedBytes)
			if err != nil {
				return 0, fail("input_staging", "invalid", "", err)
			}
			if err := reserve(bytes); err != nil {
				return 0, err
			}
			if err := UntarFile(ctx, archive, tmp, gz, in.UnpackedBytes); err != nil {
				return 0, fail("input_staging", "invalid", "", err)
			}
			return uint64(ref.SizeBytes), nil
		}
	default:
		if !validRef(ref) {
			return "", 0, fail("input_staging", "invalid", "", ErrIntegrity)
		}
		return s.file(ctx, ref, dir, s.fetchInput(in.NAS, ref))
	}
	if err != nil {
		return "", 0, err
	}
	timing := contract.InputSetup{Bytes: size, Tree: true}
	began := time.Now()
	defer recordInputTiming(ctx, began, &timing)
	if runtime.GOOS == "linux" {
		return s.tree(ctx, key, dir, bytes, &timing, build)
	}
	// A tree from a release that didn't look may have lost a file already. Jobs
	// of this machine's own go on using it as they did.
	looked := filepath.Join(s.root, "names", filepath.Base(key))
	note := func() error {
		return errors.Join(os.MkdirAll(filepath.Dir(looked), 0o755), os.WriteFile(looked, nil, 0o644))
	}
	if _, err := os.Stat(looked); guest && err != nil {
		if _, err := os.Stat(filepath.Join(s.root, key)); err == nil {
			err := s.apart(guest, filepath.Join(s.root, "tmp", "x"), names)
			if err == nil {
				err = note()
			}
			if err != nil {
				if c, ok := CauseOf(err); ok && c.Code == contract.CauseGuestUnsuited {
					return "", 0, err
				}
				return "", 0, &contract.CauseError{Err: err, Cause: contract.GuestUnsuited("input_staging",
					"this machine can't tell whether a shared folder it has kept every name")}
			}
		}
	}
	return s.tree(ctx, key, dir, bytes, &timing, func(ctx context.Context, tmp string, reserve func(uint64) error) (uint64, error) {
		n, err := build(ctx, tmp, reserve)
		if err == nil {
			err = note()
		}
		return n, err
	})
}

// apart has names name every file of a tree that is to be placed at at.
func (s *Stager) apart(guest bool, at string, names func(*apart) error) error {
	a, err := sharedNames(guest, filepath.Dir(at))
	if a == nil || err != nil {
		return err
	}
	defer a.Close()
	return names(a)
}

// fetchInput writes one verified file from the NAS, or from the queue
// store when the input names no NAS path.
func (s *Stager) fetchInput(nasPath string, ref contract.FileRef) func(context.Context, string) error {
	if nasPath == "" {
		return s.fromQueue(ref)
	}
	return func(ctx context.Context, dest string) error { return s.fromNAS(ctx, nasPath, ref, dest) }
}

func (s *Stager) fromNAS(ctx context.Context, rel string, ref contract.FileRef, dest string) error {
	f, err := openNAS(s.nas, rel)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := copyVerified(landingReader{ctx, s.giveWay.reader(ctx, f, ref.SizeBytes)}, dest, ref); ctx.Err() != nil {
		return ctx.Err()
	} else if errors.Is(err, ErrIntegrity) {
		return nameInput(fmt.Sprintf("NAS path %q", rel), fail("input_staging", "integrity", "", err))
	} else if err != nil {
		return fail("input_staging", "io_error", "", err)
	}
	s.moved.nas.Add(ref.SizeBytes)
	return nil
}

// openNAS distinguishes a bad input from an unavailable NAS root.
func openNAS(root, rel string) (*os.File, error) {
	f, err := confine.Open(root, rel)
	if err == nil {
		return f, nil
	}
	class := "storage_unavailable"
	var p *os.PathError
	if errors.As(err, &p) && p.Path != root {
		switch {
		case errors.Is(err, os.ErrNotExist):
			class = "not_found"
		case errors.Is(err, os.ErrPermission):
			class = "permission_denied"
		case errors.Is(err, confine.ErrNotRegular), errors.Is(err, os.ErrInvalid):
			class = "invalid"
		}
	}
	return nil, nameInput(fmt.Sprintf("NAS path %q", rel), fail("input_staging", class, "", err))
}

func (s *Stager) fromQueue(ref contract.FileRef) func(context.Context, string) error {
	return func(ctx context.Context, dest string) error {
		var err error
		if t, ok := s.t.(*transfer); ok {
			err = t.get(ctx, blobsPath+ref.SHA256, ref, dest, true, s.chunks, !s.private)
		} else {
			err = s.t.Get(ctx, ref, dest)
		}
		var api *contract.APIError
		switch {
		case errors.As(err, &api) && api.Status == http.StatusGone:
			return fail("input_staging", "not_found", contract.CodeResultExpired, err)
		case errors.As(err, &api) && api.Status == http.StatusNotFound:
			return fail("input_staging", "not_found", "", err)
		case errors.Is(err, ErrIntegrity):
			return fail("input_staging", "integrity", "", err)
		}
		return err
	}
}

// readManifest reads a tree's manifest file from the NAS, verified by its
// identity and bounded by the declared unpacked size.
func (s *Stager) readManifest(ctx context.Context, rel string, ref contract.FileRef, unpacked int64) (contract.FileManifest, error) {
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if !validRef(ref) {
		return nil, fail("input_staging", "invalid", "", ErrIntegrity)
	}
	if err := s.fromNAS(ctx, rel, ref, tmp); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(tmp)
	if err != nil {
		return nil, err
	}
	var m contract.FileManifest
	if err := json.Unmarshal(data, &m); err != nil || len(m) == 0 || int64(manifestBytes(m)) > unpacked {
		return nil, fail("input_staging", "invalid", "", errors.New("a manifest file lists files within unpacked_bytes"))
	}
	return m, nil
}

// copyTree copies every file a manifest names from NAS/root/NAME to dest/NAME.
func (s *Stager) copyTree(ctx context.Context, rel string, m contract.FileManifest, dest string) (uint64, error) {
	var n uint64
	var findings []error
	for _, name := range slices.Sorted(maps.Keys(m)) {
		ref := m[name]
		if !cleanName(name) || !validRef(ref) {
			findings = append(findings, nameInput(fmt.Sprintf("manifest member %q", name),
				fail("input_staging", "invalid", "", errors.New("manifest names need a clean relative path and a valid file reference"))))
			continue
		}
		if err := s.fromNAS(ctx, path.Join(rel, name), ref, filepath.Join(dest, filepath.FromSlash(name))); ctx.Err() != nil {
			return n, ctx.Err()
		} else if err != nil {
			findings = append(findings, err)
			continue
		}
		n += uint64(ref.SizeBytes)
	}
	return n, errors.Join(findings...)
}

func manifestBytes(m contract.FileManifest) uint64 {
	var n uint64
	for _, ref := range m {
		n += uint64(max(ref.SizeBytes, 0))
	}
	return n
}

// ---- Entries ----------------------------------------------------------------

// A reader can abandon its wait without cancelling another job's transfer.
func (s *Stager) keyLock(key string) *entry {
	s.mu.Lock()
	l := s.locks[key]
	if l == nil {
		l = &entry{Weighted: semaphore.NewWeighted(1)}
		s.locks[key] = l
	}
	s.mu.Unlock()
	return l
}

// enter takes key's lock to stage it for a job, or ahead of one.
func (s *Stager) enter(ctx context.Context, key string) (func(), error) {
	e := s.keyLock(key)
	done := s.giveWay.needs(ctx, e)
	if err := e.Acquire(ctx, 1); err != nil {
		done()
		return nil, err
	}
	if a, _ := ctx.Value(aheadKey{}).(*ahead); a != nil {
		a.entry = e
	}
	return func() {
		e.Release(1)
		done()
	}, nil
}

func fileDiskBytes(volume, name string, size uint64) (uint64, error) {
	budget, err := localfs.NewWriteBudget(volume)
	if err != nil {
		return 0, err
	}
	err = budget.Add(name, size)
	return budget.Bytes, err
}

func manifestDiskBytes(volume string, manifest contract.FileManifest) (uint64, error) {
	budget, err := localfs.NewWriteBudget(volume)
	if err != nil {
		return 0, err
	}
	for name, ref := range manifest {
		if err := budget.Add(name, uint64(max(ref.SizeBytes, 0))); err != nil {
			return 0, err
		}
	}
	return budget.Bytes, nil
}

func (s *Stager) content(ctx context.Context, key string) context.Context {
	if s.private {
		return ctx
	}
	return WithWriteContent(ctx, key)
}

func (s *Stager) reserveFile(ctx context.Context, volume, name string, size uint64) (func(), error) {
	bytes, err := fileDiskBytes(volume, name, size)
	if err != nil {
		return nil, err
	}
	return s.reserve(ctx, volume, bytes)
}

// reserve holds room on path's volume until the writer and cleanup finish.
func (s *Stager) reserve(ctx context.Context, path string, bytes uint64) (func(), error) {
	hold, err := s.need(ctx, path, bytes)
	if hold == nil {
		return func() {}, err
	}
	return hold.Release, nil
}

// need is reserve's hold, or nil without a sweep to ask.
func (s *Stager) need(ctx context.Context, path string, bytes uint64) (contract.DiskReservation, error) {
	if s.sweep == nil {
		return nil, nil
	}
	hold, err := s.sweep.Need(ctx, path, bytes)
	if err != nil {
		return nil, fail("input_staging", "storage_full", "", err)
	}
	return hold, nil
}

// verifiedFile runs under the file key lock. An unreadable file or a
// conflicting size in a request is not proof of corruption. Only withdraw
// a name after reading the entire file and finding a different digest.
func (s *Stager) verifiedFile(ctx context.Context, name string, ref contract.FileRef) (bool, error) {
	info, err := os.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, ErrIntegrity
	}
	f, err := os.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil // the queue released the kept name
	}
	if err != nil {
		return false, err
	}
	got, err := hashContent(contextReader{ctx, f})
	if err = errors.Join(err, f.Close()); err != nil {
		return false, err
	}
	if got.SHA256 != ref.SHA256 {
		if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
		s.evictions.Add(1)
		if s.keeper != nil {
			s.keeper.changed.Store(true)
		}
		return false, nil
	}
	if got.SizeBytes != ref.SizeBytes {
		return false, ErrIntegrity
	}
	return true, nil
}

// A kept copy can outlive eviction of the cache link. Use the ordinary
// cache name to pin it for the reader even if the queue drops its copy.
func (s *Stager) cachedFile(ctx context.Context, path string, ref contract.FileRef) (bool, error) {
	if ok, err := s.verifiedFile(ctx, path, ref); s.private || ok || err != nil {
		return ok, err
	}
	kept := keptPath(s.root, ref.SHA256)
	if ok, err := s.verifiedFile(ctx, kept, ref); !ok || err != nil {
		return false, err
	}
	if s.link(kept, path) == nil {
		return true, nil
	}
	// A volume without hard links needs room for a separate cache
	// entry. Pin the source before admission in case a drop follows.
	f, err := os.Open(kept)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	err = s.installFile(ctx, ref, path, func(ctx context.Context, dest string) error {
		return copyVerifiedFile(landingReader{ctx, f}, dest, ref)
	})
	return err == nil, err
}

// file returns the cached file for ref, fetching it on a miss.
func (s *Stager) file(ctx context.Context, ref contract.FileRef, dir string, fetch func(context.Context, string) error) (string, uint64, error) {
	if !validRef(ref) {
		return "", 0, fail("input_staging", "invalid", "", ErrIntegrity)
	}
	key := contract.FileKey(ref)
	timing := contract.InputSetup{Bytes: uint64(ref.SizeBytes)}
	began := time.Now()
	defer recordInputTiming(ctx, began, &timing)
	release, err := s.enter(ctx, key)
	timing.Wait = time.Since(began)
	if err != nil {
		return "", 0, err
	}
	defer release()
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	path := filepath.Join(s.root, key)
	verify := time.Now()
	ok, err := s.cachedFile(ctx, path, ref)
	timing.Fetch = time.Since(verify)
	if err != nil {
		if errors.Is(err, ErrIntegrity) {
			return "", 0, fail("input_staging", "integrity", "", err)
		}
		if ctx.Err() != nil {
			return "", 0, ctx.Err()
		}
		if _, typed := CauseOf(err); typed {
			return "", 0, err
		}
		return "", 0, fail("input_staging", "io_error", "", err)
	} else if ok {
		touch(path)
		s.moved.hits.Add(1)
		s.read(ctx, key, 0, uint64(ref.SizeBytes))
		return path, 0, nil
	}
	s.moved.misses.Add(1)
	start := time.Now()
	err = s.installFile(ctx, ref, path, func(ctx context.Context, dest string) error {
		start := time.Now()
		err := fetch(ctx, dest)
		timing.Fetch += time.Since(start)
		return err
	})
	if err != nil {
		return "", 0, err
	}
	s.read(ctx, key, time.Since(start), uint64(ref.SizeBytes))
	return path, uint64(ref.SizeBytes), nil
}

type inputTimingKey struct{}

// Stage handles inputs in order. A source part or copied file is not finished
// when its cache entry is ready, so its caller supplies the total time.
type stageTimings struct {
	slowest *contract.InputSetup
	current *contract.InputSetup
}

func (s *stageTimings) observe(timing contract.InputSetup) {
	if timing.Total > s.slowest.Total {
		*s.slowest = timing
	}
}

func recordInputTiming(ctx context.Context, started time.Time, timing *contract.InputSetup) {
	if stats, _ := ctx.Value(inputTimingKey{}).(*stageTimings); stats != nil {
		timing.Total = time.Since(started)
		if stats.current != nil {
			*stats.current = *timing
		} else {
			stats.observe(*timing)
		}
	}
}

// installFile publishes one verified copy under the caller's file key lock.
func (s *Stager) installFile(ctx context.Context, ref contract.FileRef, path string, fetch func(context.Context, string) error) error {
	bytes, err := fileDiskBytes(s.root, "tmp/file/data", uint64(ref.SizeBytes))
	if err != nil {
		return err
	}
	hold, err := s.need(s.content(ctx, contract.FileKey(ref)), s.root, bytes)
	if err != nil {
		return err
	}
	if hold != nil {
		defer hold.Release()
	}
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "file-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	if err := fetch(withLanding(ctx, hold, bytes), tmp); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// read teaches the sweep what a shared cache entry is worth. A fetch ahead
// of need is not a read.
func (s *Stager) read(ctx context.Context, key string, produced time.Duration, bytes uint64) {
	switch {
	case s.private:
	case background(ctx):
		Produced(s.sweep, key, produced, bytes)
	default:
		Read(s.sweep, key, produced, bytes)
	}
}

// Prefetch fetches a waiting job's cached inputs into the shared cache
// ahead of its start, at the lowest I/O priority and inside the storage
// reservation, evicting only entries nobody reads (#3378). Staging the job
// later finds them cached. Once next ends, another job is fetched for first:
// an input on its way from the NAS still arrives, since who is next can change
// every few seconds and a large one would never end. ctx ends that too, and so
// does a job that lacks the room it holds.
func (s *Stager) Prefetch(ctx, next context.Context, l contract.Launch) error {
	if s.private || l.WorkerData == contract.WorkerDataEphemeral {
		return nil
	}
	s.staging.RLock()
	defer s.staging.RUnlock()
	// A reader folder that goes with the fetch leaves the entries idle.
	dir, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "prefetch-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	var errs []error
	fetch := func(ctx context.Context, one func(context.Context) (string, uint64, error)) {
		if err := next.Err(); err != nil {
			errs = append(errs, err)
			return
		}
		restore := sync.OnceFunc(localfs.BackgroundIO())
		defer restore()
		ctx, end := context.WithCancel(ctx)
		defer end()
		a := &ahead{hurry: restore, end: end, gone: make(chan struct{})}
		defer close(a.gone)
		a.replaced = func() bool {
			wanted, _, _ := s.giveWay.state(a.entry)
			return next.Err() != nil && !wanted
		}
		_, _, err := one(context.WithValue(WithBackground(ctx), aheadKey{}, a))
		errs = append(errs, err)
	}
	if l.Source != nil {
		fetch(next, func(ctx context.Context) (string, uint64, error) {
			return s.file(ctx, *l.Source, dir, s.fromQueue(*l.Source))
		})
	}
	for _, dest := range slices.Sorted(maps.Keys(l.Inputs)) {
		ref := l.Inputs[dest]
		if !validRef(ref) {
			continue
		}
		fetch(next, func(ctx context.Context) (string, uint64, error) {
			return s.file(ctx, ref, dir, s.fromQueue(ref))
		})
	}
	for _, name := range slices.Sorted(maps.Keys(l.SharedInputs)) {
		in, until := l.SharedInputs[name], next
		if in.NAS != "" {
			until = ctx
		}
		fetch(until, func(ctx context.Context) (string, uint64, error) { return s.shared(ctx, in, dir, false) })
	}
	for _, name := range slices.Sorted(maps.Keys(l.Models)) {
		fetch(next, func(ctx context.Context) (string, uint64, error) { return s.model(ctx, l.Models[name], dir, false) })
	}
	return errors.Join(errs...)
}

// WithCache is the stager's transfer for saves: one a machine fetched ahead, or
// for an earlier try, is not fetched again.
func (s *Stager) WithCache() contract.Transfer { return cachedTransfer{s.t, s} }

type cachedTransfer struct {
	contract.Transfer
	s *Stager
}

// retainCheckpoint admits the accepted file as ordinary cache content.
// Move into private staging before hashing so the attempt no longer names
// the file. Failed verification or a crash can only lose a local copy.
func (s *Stager) retainCheckpoint(ctx context.Context, dir, name string, ref contract.FileRef, uid int) {
	src, err := confine.Open(dir, name)
	if err != nil {
		return
	}
	defer src.Close()
	before, err := src.Stat()
	// Renaming into the cache cannot apply the destination directory's
	// inherited ACL. In particular, never retain a pooled job UID's file.
	if err != nil || !localfs.OwnedBy(before, uid) || localfs.LinkedInode(before) != nil {
		return
	}
	s.staging.RLock()
	defer s.staging.RUnlock()
	key := contract.FileKey(ref)
	lock := s.keyLock(key)
	if !lock.TryAcquire(1) {
		return
	}
	defer lock.Release(1)
	dest := filepath.Join(s.root, key)
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		return // leave an existing entry to normal cache verification
	}
	_ = s.installFile(WithBackground(ctx), ref, dest, func(ctx context.Context, tmp string) error {
		if err := confine.Move(dir, name, tmp); err != nil {
			return err
		}
		f, err := confine.Open(filepath.Dir(tmp), filepath.Base(tmp))
		if err != nil {
			return err
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			return err
		}
		if !os.SameFile(before, info) || !localfs.OwnedBy(info, uid) ||
			info.Size() != ref.SizeBytes || localfs.LinkedInode(info) != nil {
			return ErrIntegrity
		}
		got, err := hashContent(contextReader{ctx, f})
		if err != nil {
			return err
		}
		if got.SHA256 != ref.SHA256 {
			return ErrIntegrity
		}
		touch(tmp)
		return nil
	})
}

// place gives dest its own copy of ref: from the cache if that has it, otherwise
// straight from the queue. What isn't there yet doesn't go in, as the job has
// room for its own copy only.
func (c cachedTransfer) place(ctx context.Context, ref contract.FileRef, dest string) error {
	if c.s.copyCached(ctx, ref, dest) {
		return nil
	}
	return c.Get(ctx, ref, dest)
}

func (s *Stager) copyCached(ctx context.Context, ref contract.FileRef, dest string) bool {
	s.staging.RLock()
	defer s.staging.RUnlock()
	key := contract.FileKey(ref)
	path := filepath.Join(s.root, key)
	lock := s.keyLock(key)
	if lock.Acquire(ctx, 1) != nil { // held while it is being fetched ahead
		return false
	}
	defer lock.Release(1)
	reader, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "restore-")
	if err != nil {
		return false
	}
	defer os.RemoveAll(reader)
	shared := s.inUse(key)
	if s.use(key, reader) != nil {
		return false
	}
	if ok, err := s.cachedFile(ctx, path, ref); err != nil || !ok {
		return false
	}
	if !shared && runtime.GOOS != "windows" && moveCached(path, dest) {
		s.chunks.remove(ref.SHA256)
		s.evictions.Add(1)
		if os.Chmod(dest, 0o600) != nil {
			_ = os.Remove(dest)
			return false
		}
	} else if placeCopy(ctx, path, dest, 0o600) == nil {
		touch(path)
	} else {
		return false
	}
	s.moved.hits.Add(1)
	s.read(ctx, key, 0, uint64(ref.SizeBytes))
	return true
}

// moveCached consumes a cache entry nobody is using. Kept or otherwise
// linked files must leave the cache and the attempt with independent data.
func moveCached(path, dest string) bool {
	info, err := os.Stat(path)
	if err != nil || localfs.LinkedInode(info) != nil {
		return false
	}
	return os.MkdirAll(filepath.Dir(dest), 0o755) == nil && os.Rename(path, dest) == nil
}

// tree returns the cached tree for key, building it on a miss. bytes is
// the room asked of the sweep first; a build that learns its size later asks
// itself.
func (s *Stager) tree(ctx context.Context, key, dir string, bytes uint64, timing *contract.InputSetup, build func(context.Context, string, func(uint64) error) (uint64, error)) (string, uint64, error) {
	began := time.Now()
	release, err := s.enter(ctx, key)
	timing.Wait = time.Since(began)
	if err != nil {
		return "", 0, err
	}
	defer release()
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	path := filepath.Join(s.root, key)
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		touch(path)
		s.moved.hits.Add(1)
		s.read(ctx, key, 0, bytes)
		return path, 0, nil
	}
	s.moved.misses.Add(1)
	start := time.Now()
	var holds []contract.DiskReservation
	defer func() {
		for _, hold := range holds {
			hold.Release()
		}
	}()
	writing := withLanding(ctx, nil, 0)
	reserve := func(bytes uint64) error {
		hold, err := s.need(s.content(ctx, key), s.root, bytes)
		if hold != nil {
			holds = append(holds, hold)
			landingOf(writing).move(hold, bytes)
		}
		return err
	}
	overhead, err := fileDiskBytes(s.root, "tmp/tree/data", 0)
	if err != nil {
		return "", 0, err
	}
	if bytes > ^uint64(0)-overhead {
		return "", 0, errors.New("input tree budget exceeds the accounting limit")
	}
	bytes += overhead
	if err := reserve(bytes); err != nil {
		return "", 0, err
	}
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "tree-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return "", 0, err
	}
	fetch := time.Now()
	n, err := build(writing, tmp, reserve)
	timing.Fetch += time.Since(fetch)
	if timing.Bytes == 0 {
		timing.Bytes = n
	}
	if err != nil {
		return "", 0, err
	}
	_ = filepath.Walk(tmp, func(p string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			os.Chmod(p, info.Mode().Perm()&^0o222)
		}
		return nil
	})
	if err := os.Rename(tmp, path); err != nil {
		return "", 0, err
	}
	if !s.private {
		os.RemoveAll(filepath.Join(s.root, "tmp", "partial", filepath.Base(key)))
	}
	s.read(ctx, key, time.Since(start), n)
	return path, n, nil
}

// PruneStaging retries cleanup after a failed removal or a previous worker
// exit. Cache readers only see published entries outside tmp.
func (s *Stager) PruneStaging() error {
	if !s.staging.TryLock() {
		return nil
	}
	defer s.staging.Unlock()
	root := filepath.Join(s.root, "tmp")
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		// The partial directory is shared with adjacent releases.
		if entry.IsDir() && entry.Name() == "partial" {
			continue
		}
		err = errors.Join(err, os.RemoveAll(filepath.Join(root, entry.Name())))
	}
	return err
}

func touch(path string) {
	now := time.Now()
	os.Chtimes(path, now, now)
}

func (s *Stager) usesDir(key string) string {
	return filepath.Join(s.root, "uses", strings.ReplaceAll(key, "/", "-"))
}

// use records that the attempt folder dir reads key.
func (s *Stager) use(key, dir string) error {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.usesDir(key), 0o755); err != nil {
		return err
	}
	return writeAtomic(filepath.Join(s.usesDir(key), sha256Hex([]byte(abs))[:16]), []byte(abs))
}

// inUse reports whether an attempt folder that read key still exists,
// dropping the records of folders that are gone.
func (s *Stager) inUse(key string) bool {
	records, err := os.ReadDir(s.usesDir(key))
	if err != nil {
		return !errors.Is(err, os.ErrNotExist)
	}
	used := false
	for _, r := range records {
		p := filepath.Join(s.usesDir(key), r.Name())
		if strings.HasPrefix(r.Name(), ".myce-") && strings.HasSuffix(r.Name(), ".tmp") {
			_ = os.Remove(p) // atomic use record interrupted before publication
			continue
		}
		dir, err := os.ReadFile(p)
		if err != nil || !filepath.IsAbs(string(dir)) {
			used = true
			continue
		}
		if _, err := os.Stat(string(dir)); !errors.Is(err, os.ErrNotExist) {
			used = true
			continue
		}
		os.Remove(p)
	}
	return used
}

// Entries lists the cache for the sweep.
func (s *Stager) Entries() []contract.CacheEntry {
	var out []contract.CacheEntry
	for _, kind := range []string{"files", "trees", "tmp/partial"} {
		items, _ := os.ReadDir(filepath.Join(s.root, kind))
		for _, item := range items {
			key := kind + "/" + item.Name()
			info, err := item.Info()
			if err != nil {
				continue
			}
			if kept, err := os.Lstat(keptPath(s.root, item.Name())); kind == "files" && err == nil && os.SameFile(kept, info) {
				continue // the kept name counts these bytes
			}
			bytes := uint64(info.Size())
			if item.IsDir() {
				bytes = treeBytes(filepath.Join(s.root, key))
			}
			lockKey, protection := key, ""
			if kind == "tmp/partial" {
				lockKey = "trees/" + item.Name()
				protection = lockKey
			}
			lock := s.keyLock(lockKey)
			inUse := true
			if lock.TryAcquire(1) {
				inUse = kind != "tmp/partial" && s.inUse(key)
				lock.Release(1)
			}
			out = append(out, contract.CacheEntry{Key: key, ProtectionKey: protection, Volume: s.root, Bytes: bytes, InUse: inUse, LastUsed: info.ModTime()})
		}
	}
	return out
}

// Remove evicts one entry nobody is using.
func (s *Stager) Remove(ctx context.Context, key string) error {
	_, err := s.removeIdle(ctx, key, nil)
	return err
}

func (s *Stager) RemoveIfUnchanged(ctx context.Context, entry contract.CacheEntry) (bool, error) {
	return s.removeIdle(ctx, entry.Key, &entry)
}

func (s *Stager) removeIdle(ctx context.Context, key string, entry *contract.CacheEntry) (bool, error) {
	kind, name := path.Split(key)
	kind = strings.TrimSuffix(kind, "/")
	if kind != "files" && kind != "trees" && kind != "tmp/partial" || !validSHA(name) {
		return false, errors.New("not a cache entry")
	}
	lockKey, protection := key, ""
	if kind == "tmp/partial" {
		lockKey = "trees/" + name
		protection = lockKey
	}
	lock := s.keyLock(lockKey)
	if !lock.TryAcquire(1) {
		return false, errors.New("cache entry is in use")
	}
	defer lock.Release(1)
	if kind != "tmp/partial" && s.inUse(key) {
		return false, errors.New("cache entry is in use")
	}
	if entry != nil {
		info, err := os.Stat(filepath.Join(s.root, key))
		if err != nil {
			return false, err
		}
		if entry.Volume != s.root || entry.ProtectionKey != protection || entry.InUse || !entry.LastUsed.Equal(info.ModTime()) || !info.IsDir() && entry.Bytes != uint64(info.Size()) {
			return false, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	if err := os.RemoveAll(filepath.Join(s.root, key)); err != nil {
		return false, err
	}
	if kind == "files" && !s.private {
		s.chunks.remove(name)
	}
	s.evictions.Add(1)
	return true, os.RemoveAll(s.usesDir(key))
}

// Evictions invalidates completed prefetch hints even if the queue never
// saw the entry between publication and removal.
func (s *Stager) Evictions() uint64 { return s.evictions.Load() }

// Cached lists the entry keys this machine holds (contract.Checkin.Cached).
func (s *Stager) Cached() []string {
	var keys []string
	for _, kind := range []string{"files", "trees"} {
		items, _ := os.ReadDir(filepath.Join(s.root, kind))
		for _, item := range items {
			if validSHA(item.Name()) {
				keys = append(keys, kind+"/"+item.Name())
			}
		}
	}
	return keys
}
