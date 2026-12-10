package files

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Stager copies an attempt's inputs to this machine's disk first (MY-36),
// through a cache shared by every attempt on the machine. Layout under the
// cache root:
//
//	files/SHA256   one verified file: an upload, a dependency output, a stored
//	               or NAS shared input, a source bundle
//	trees/ID       a verified tree: an unpacked archive, a manifest tree, a
//	               model snapshot (ID is its content identity, see the keys)
//	uses/KEY/...   one record per attempt folder reading the entry
//	tmp/           entries being built; they appear whole or not at all
//
// Every entry is keyed by content identity, so the same bytes are fetched
// once whatever source or job names them. An entry is in use while an
// attempt folder that recorded it still exists: the sweep never takes it,
// and nothing has to remember to release it.
type Stager struct {
	root  string
	nas   string
	t     contract.Transfer
	sweep contract.Sweeper
	hub   hub

	staging sync.RWMutex
	mu      sync.Mutex
	locks   map[string]*sync.Mutex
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
	st := &Stager{root: cacheRoot, nas: nasRoot, t: t, sweep: s, locks: map[string]*sync.Mutex{},
		hub: hub{endpoint: defaultHub, hc: http.DefaultClient}}
	for _, o := range opts {
		o(st)
	}
	for _, d := range []string{"files", "trees", "uses", "tmp"} {
		os.MkdirAll(filepath.Join(cacheRoot, d), 0o755)
	}
	if s != nil {
		s.Register(st)
	}
	return st
}

// Stage stages l into the work folder dir: the source bundle unpacked,
// each uploaded and dependency input copied to its destination (the job may
// change its copy), and each shared input and model snapshot verified in the
// cache and named in Env.
func (s *Stager) Stage(ctx context.Context, l contract.Launch, dir string) (contract.Staged, error) {
	s.staging.RLock()
	defer s.staging.RUnlock()
	if l.WorkerData == contract.WorkerDataEphemeral {
		// Nothing fetched for this attempt enters the shared cache. The work
		// folder and this cache are siblings under the same custody root.
		private := &Stager{root: filepath.Join(filepath.Dir(dir), "scratch", "inputs"),
			nas: s.nas, t: s.t, sweep: s.sweep, hub: s.hub, locks: map[string]*sync.Mutex{}}
		for _, sub := range []string{"files", "trees", "uses", "tmp"} {
			if err := os.MkdirAll(filepath.Join(private.root, sub), 0700); err != nil {
				return contract.Staged{}, err
			}
		}
		s = private
	}
	out := contract.Staged{Env: map[string]string{}}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return out, err
	}
	var findings []error
	if l.Source != nil {
		n, err := s.stageSource(ctx, *l.Source, dir)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("source bundle %s", l.Source.SHA256), err))
		}
	}
	var names []string
	for _, dest := range sortedKeys(l.Inputs) {
		ref := l.Inputs[dest]
		n, err := s.stageFile(ctx, ref, dir, dest)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("input %q (%s)", dest, ref.SHA256), err))
			continue
		}
		names = append(names, dest)
	}
	if len(names) > 0 && len(findings) == 0 {
		data, _ := json.Marshal(names)
		if err := writeAtomic(filepath.Join(dir, inputsRecord), data); err != nil {
			findings = append(findings, err)
		}
	}
	for _, name := range sortedKeys(l.SharedInputs) {
		in := l.SharedInputs[name]
		path, n, err := s.shared(ctx, in, dir)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("shared input %q (%s)", name, in.SHA256), err))
			continue
		}
		out.Env[contract.EnvInputPrefix+strings.ToUpper(name)] = path
	}
	for _, name := range sortedKeys(l.Models) {
		model := l.Models[name]
		path, n, err := s.model(ctx, model, dir)
		out.Bytes += n
		if err != nil {
			findings = append(findings, nameInput(fmt.Sprintf("model snapshot %q (%s@%s)", name, model.Repo, model.Revision), err))
			continue
		}
		out.Env[contract.EnvModelPrefix+strings.ToUpper(name)] = path
	}
	return out, errors.Join(findings...)
}

func (s *Stager) stageSource(ctx context.Context, ref contract.FileRef, dir string) (uint64, error) {
	path, n, err := s.file(ctx, ref, dir, s.fromQueue(ctx, ref))
	if err != nil {
		return n, err
	}
	if err := s.untarFile(ctx, path, dir, false, ref.SizeBytes); err != nil {
		var disk *os.PathError
		if _, typed := CauseOf(err); typed || errors.As(err, &disk) {
			return n, err
		}
		return n, fail("input_staging", "invalid", "", err)
	}
	return n, nil
}

func (s *Stager) stageFile(ctx context.Context, ref contract.FileRef, dir, dest string) (uint64, error) {
	if !cleanName(dest) || workerOwned(dest) || !validRef(ref) {
		return 0, fail("input_staging", "invalid", "", errors.New("input names are clean relative paths and need a valid file reference"))
	}
	path, n, err := s.file(ctx, ref, dir, s.fromQueue(ctx, ref))
	if err != nil {
		return n, err
	}
	release, err := s.reserveFile(ctx, dir, dest, uint64(ref.SizeBytes))
	if err != nil {
		return n, err
	}
	defer release()
	return n, placeCopy(path, filepath.Join(dir, filepath.FromSlash(dest)))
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

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---- Shared inputs ----------------------------------------------------------

// shared stages one shared input and records dir as its reader. Forms: one
// file (stored in the queue, or on the NAS), an archive unpacked to a tree,
// a tree named by an inline manifest, or a tree named by a manifest file.
func (s *Stager) shared(ctx context.Context, in contract.SharedInput, dir string) (string, uint64, error) {
	ref := contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}
	if in.NAS != "" && !cleanName(in.NAS) || in.ManifestFile != "" && !cleanName(in.ManifestFile) {
		return "", 0, fail("input_staging", "invalid", "", errors.New("shared input paths are relative to the NAS root"))
	}
	if in.NAS != "" && s.nas == "" {
		return "", 0, fail("input_staging", "storage_unavailable", "", errors.New("this machine has no NAS root"))
	}
	key := contract.SharedInputKey(in)
	switch {
	case len(in.Manifest) > 0 || in.ManifestFile != "":
		return s.tree(ctx, key, dir, func(tmp string, reserve func(uint64) error) (uint64, error) {
			m := in.Manifest
			manifestBytes := uint64(0)
			if in.ManifestFile != "" && len(m) == 0 {
				var err error
				m, err = s.readManifest(ctx, in.ManifestFile, ref, in.UnpackedBytes)
				if err != nil {
					return 0, err
				}
				manifestBytes = uint64(ref.SizeBytes)
			}
			block, err := localfs.AllocationUnit(tmp)
			if err != nil {
				return 0, err
			}
			var bytes uint64
			for name, ref := range m {
				bytes += min(fileBudget(name, uint64(max(ref.SizeBytes, 0)), block), math.MaxUint64-bytes)
			}
			if err := reserve(bytes); err != nil {
				return 0, err
			}
			n, err := s.copyTree(in.NAS, m, tmp)
			return n + min(manifestBytes, math.MaxUint64-n), err
		})
	case in.Archive != "":
		if in.Archive != "tar" && in.Archive != "tar.gz" || in.UnpackedBytes <= 0 || !validRef(ref) {
			return "", 0, fail("input_staging", "invalid", "", errors.New("a shared archive is tar or tar.gz with a verified file and unpacked_bytes"))
		}
		return s.tree(ctx, key, dir, func(tmp string, _ func(uint64) error) (uint64, error) {
			archive := tmp + ".archive"
			defer os.Remove(archive)
			release, err := s.reserveFile(ctx, tmp, "", uint64(ref.SizeBytes))
			if err != nil {
				return 0, err
			}
			err = s.fetchInput(ctx, in.NAS, ref)(archive)
			if err != nil {
				// The transfer can also leave a partial beside the archive.
				_ = os.Remove(archive + ".myce-part")
			}
			release()
			if err != nil {
				return 0, err
			}
			if err := s.untarFile(ctx, archive, tmp, in.Archive == "tar.gz", in.UnpackedBytes); err != nil {
				if _, typed := CauseOf(err); typed {
					return 0, err
				}
				return 0, fail("input_staging", "invalid", "", err)
			}
			return uint64(ref.SizeBytes), nil
		})
	default:
		if !validRef(ref) {
			return "", 0, fail("input_staging", "invalid", "", ErrIntegrity)
		}
		return s.file(ctx, ref, dir, s.fetchInput(ctx, in.NAS, ref))
	}
}

// fetchInput writes one verified file from the NAS, or from the queue
// store when the input names no NAS path.
func (s *Stager) fetchInput(ctx context.Context, nasPath string, ref contract.FileRef) func(string) error {
	if nasPath == "" {
		return s.fromQueue(ctx, ref)
	}
	return func(dest string) error { return s.fromNAS(nasPath, ref, dest) }
}

func (s *Stager) fromNAS(rel string, ref contract.FileRef, dest string) error {
	f, err := openNAS(s.nas, rel)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := copyVerified(f, dest, ref); errors.Is(err, ErrIntegrity) {
		return nameInput(fmt.Sprintf("NAS path %q", rel), fail("input_staging", "integrity", "", err))
	} else if err != nil {
		return fail("input_staging", "io_error", "", err)
	}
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

func (s *Stager) fromQueue(ctx context.Context, ref contract.FileRef) func(string) error {
	return func(dest string) error {
		err := s.t.Get(ctx, ref, dest)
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
	if !validRef(ref) {
		return nil, fail("input_staging", "invalid", "", ErrIntegrity)
	}
	release, err := s.reserveFile(ctx, s.root, "", uint64(ref.SizeBytes))
	if err != nil {
		return nil, err
	}
	defer release()
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := s.fromNAS(rel, ref, tmp); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(tmp)
	if err != nil {
		return nil, err
	}
	var m contract.FileManifest
	if err := json.Unmarshal(data, &m); err != nil || len(m) == 0 || unpacked < 0 || manifestBytes(m) > uint64(unpacked) {
		return nil, fail("input_staging", "invalid", "", errors.New("a manifest file lists files within unpacked_bytes"))
	}
	return m, nil
}

// copyTree copies every file a manifest names from NAS/root/NAME to dest/NAME.
func (s *Stager) copyTree(rel string, m contract.FileManifest, dest string) (uint64, error) {
	var n uint64
	var findings []error
	for _, name := range sortedKeys(m) {
		ref := m[name]
		if !cleanName(name) || !validRef(ref) {
			findings = append(findings, nameInput(fmt.Sprintf("manifest member %q", name),
				fail("input_staging", "invalid", "", errors.New("manifest names need a clean relative path and a valid file reference"))))
			continue
		}
		if err := s.fromNAS(path.Join(rel, name), ref, filepath.Join(dest, filepath.FromSlash(name))); err != nil {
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
		n += min(uint64(max(ref.SizeBytes, 0)), math.MaxUint64-n)
	}
	return n
}

// ---- Entries ----------------------------------------------------------------

func (s *Stager) keyLock(key string) *sync.Mutex {
	s.mu.Lock()
	l := s.locks[key]
	if l == nil {
		l = &sync.Mutex{}
		s.locks[key] = l
	}
	s.mu.Unlock()
	return l
}

func fileBudget(name string, bytes, block uint64) uint64 {
	budget := localfs.WriteBudget(bytes, block)
	return budget + min(block*uint64(strings.Count(name, "/")), math.MaxUint64-budget)
}

func (s *Stager) reserveFile(ctx context.Context, dir, name string, bytes uint64) (func(), error) {
	block, err := localfs.AllocationUnit(existing(dir))
	if err != nil {
		return nil, err
	}
	return s.reserve(ctx, dir, fileBudget(name, bytes, block))
}

func (s *Stager) reserve(ctx context.Context, path string, bytes uint64) (func(), error) {
	if s.sweep == nil {
		return func() {}, nil
	}
	reservation, err := s.sweep.Reserve(ctx, path, bytes)
	if err != nil {
		return nil, fail("input_staging", "storage_full", "", err)
	}
	return reservation.Release, nil
}

// file returns the cached file for ref, fetching it on a miss.
func (s *Stager) file(ctx context.Context, ref contract.FileRef, dir string, fetch func(string) error) (string, uint64, error) {
	key := contract.FileKey(ref)
	lock := s.keyLock(key)
	lock.Lock()
	defer lock.Unlock()
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	path := filepath.Join(s.root, key)
	if info, err := os.Stat(path); err == nil && info.Size() == ref.SizeBytes {
		touch(path)
		return path, 0, nil
	}
	release, err := s.reserveFile(ctx, s.root, "", uint64(ref.SizeBytes))
	if err != nil {
		return "", 0, err
	}
	defer release()
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "file-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(work) // includes the transfer's .myce-part on error
	tmp := filepath.Join(work, "data")
	if err := fetch(tmp); err != nil {
		return "", 0, err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		return "", 0, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", 0, err
	}
	return path, uint64(ref.SizeBytes), nil
}

// tree retains the builder's reservation through publication or cleanup.
func (s *Stager) tree(ctx context.Context, key, dir string, build func(string, func(uint64) error) (uint64, error)) (string, uint64, error) {
	lock := s.keyLock(key)
	lock.Lock()
	defer lock.Unlock()
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	path := filepath.Join(s.root, key)
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		touch(path)
		return path, 0, nil
	}
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	work, err := os.MkdirTemp(filepath.Join(s.root, "tmp"), "tree-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(work)
	tmp := filepath.Join(work, "data")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return "", 0, err
	}
	n, err := build(tmp, func(bytes uint64) error {
		var err error
		release, err = s.reserve(ctx, s.root, bytes)
		return err
	})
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
	for _, kind := range []string{"files", "trees"} {
		items, _ := os.ReadDir(filepath.Join(s.root, kind))
		for _, item := range items {
			key := kind + "/" + item.Name()
			info, err := item.Info()
			if err != nil {
				continue
			}
			bytes := uint64(info.Size())
			if item.IsDir() {
				bytes = treeBytes(filepath.Join(s.root, key))
			}
			lock := s.keyLock(key)
			inUse := true
			if lock.TryLock() {
				inUse = s.inUse(key)
				lock.Unlock()
			}
			out = append(out, contract.CacheEntry{Key: key, Volume: s.root, Bytes: bytes, InUse: inUse, LastUsed: info.ModTime()})
		}
	}
	return out
}

// Remove evicts one entry nobody is using.
func (s *Stager) Remove(_ context.Context, key string) error {
	kind, name, _ := strings.Cut(key, "/")
	if kind != "files" && kind != "trees" || !validSHA(name) {
		return errors.New("not a cache entry")
	}
	lock := s.keyLock(key)
	if !lock.TryLock() {
		return errors.New("cache entry is in use")
	}
	defer lock.Unlock()
	if s.inUse(key) {
		return errors.New("cache entry is in use")
	}
	if err := os.RemoveAll(filepath.Join(s.root, key)); err != nil {
		return err
	}
	return os.RemoveAll(s.usesDir(key))
}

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
