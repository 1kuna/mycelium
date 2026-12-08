package files

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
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

	mu     sync.Mutex
	locks  map[string]*sync.Mutex
	needed map[string]string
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
	os.RemoveAll(filepath.Join(cacheRoot, "tmp")) // half-built entries of a previous process
	for _, d := range []string{"files", "trees", "uses", "tmp"} {
		os.MkdirAll(filepath.Join(cacheRoot, d), 0o755)
	}
	if s != nil {
		s.Register(st)
	}
	return st
}

// Staged is what staging gave one attempt.
type Staged struct {
	Bytes uint64            // bytes fetched to this machine for it (cache misses)
	Env   map[string]string // MYCE_INPUT_NAME and MYCE_MODEL_NAME -> local read-only paths
}

// Stage satisfies contract.Stager.
func (s *Stager) Stage(ctx context.Context, l contract.Launch, dir string) (uint64, error) {
	st, err := s.Inputs(ctx, l, dir)
	return st.Bytes, err
}

// Inputs stages l into the work folder dir: the source bundle unpacked,
// each uploaded and dependency input copied to its destination (the job may
// change its copy), and each shared input and model snapshot verified in the
// cache and named in Env.
func (s *Stager) Inputs(ctx context.Context, l contract.Launch, dir string) (Staged, error) {
	out := Staged{Env: map[string]string{}}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return out, err
	}
	if l.Source != nil {
		path, n, err := s.file(ctx, *l.Source, s.fromQueue(ctx, *l.Source))
		out.Bytes += n
		if err != nil {
			return out, err
		}
		if err := s.need(ctx, dir, uint64(l.Source.SizeBytes)); err != nil {
			return out, err
		}
		if err := untarFile(path, dir, false, l.Source.SizeBytes); err != nil {
			return out, fail("input_staging", "invalid", "", err)
		}
	}
	var names []string
	for _, dest := range sortedKeys(l.Inputs) {
		ref := l.Inputs[dest]
		if !cleanName(dest) || workerOwned(dest) || !validRef(ref) {
			return out, fail("input_staging", "invalid", "", errors.New("input names are clean relative paths"))
		}
		path, n, err := s.file(ctx, ref, s.fromQueue(ctx, ref))
		out.Bytes += n
		if err != nil {
			return out, err
		}
		if err := s.need(ctx, dir, uint64(ref.SizeBytes)); err != nil {
			return out, err
		}
		if err := placeCopy(path, filepath.Join(dir, filepath.FromSlash(dest))); err != nil {
			return out, err
		}
		names = append(names, dest)
	}
	if len(names) > 0 {
		data, _ := json.Marshal(names)
		if err := writeAtomic(filepath.Join(dir, inputsRecord), data); err != nil {
			return out, err
		}
	}
	for _, name := range sortedKeys(l.SharedInputs) {
		path, n, err := s.shared(ctx, l.SharedInputs[name], dir)
		out.Bytes += n
		if err != nil {
			return out, err
		}
		out.Env[contract.EnvInputPrefix+strings.ToUpper(name)] = path
	}
	for _, name := range sortedKeys(l.Models) {
		path, n, err := s.model(ctx, l.Models[name], dir)
		out.Bytes += n
		if err != nil {
			return out, err
		}
		out.Env[contract.EnvModelPrefix+strings.ToUpper(name)] = path
	}
	return out, nil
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
	var key string
	var build func(string) (uint64, error)
	var bytes uint64
	switch {
	case len(in.Manifest) > 0:
		key, bytes = "trees/"+manifestID(in.Manifest), manifestBytes(in.Manifest)
		build = func(tmp string) (uint64, error) { return s.copyTree(in.NAS, in.Manifest, tmp) }
	case in.ManifestFile != "":
		key, bytes = "trees/"+identity("manifest", in.SHA256), uint64(in.UnpackedBytes)
		build = func(tmp string) (uint64, error) {
			m, err := s.readManifest(in.ManifestFile, ref, in.UnpackedBytes)
			if err != nil {
				return 0, err
			}
			n, err := s.copyTree(in.NAS, m, tmp)
			return n + uint64(ref.SizeBytes), err
		}
	case in.Archive != "":
		if in.Archive != "tar" && in.Archive != "tar.gz" || in.UnpackedBytes <= 0 {
			return "", 0, fail("input_staging", "invalid", "", errors.New("a shared archive is tar or tar.gz with unpacked_bytes"))
		}
		key, bytes = "trees/"+identity("archive", in.Archive, in.SHA256), uint64(in.UnpackedBytes+in.SizeBytes)
		build = func(tmp string) (uint64, error) {
			archive := tmp + ".archive"
			defer os.Remove(archive)
			if err := s.fetchInput(ctx, in.NAS, ref)(archive); err != nil {
				return 0, err
			}
			if err := untarFile(archive, tmp, in.Archive == "tar.gz", in.UnpackedBytes); err != nil {
				return 0, fail("input_staging", "invalid", "", err)
			}
			return uint64(ref.SizeBytes), nil
		}
	default:
		if !validRef(ref) {
			return "", 0, fail("input_staging", "invalid", "", ErrIntegrity)
		}
		key = "files/" + ref.SHA256
		if err := s.use(key, dir); err != nil {
			return "", 0, err
		}
		return s.file(ctx, ref, s.fetchInput(ctx, in.NAS, ref))
	}
	if err := s.use(key, dir); err != nil {
		return "", 0, err
	}
	return s.tree(ctx, key, bytes, build)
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
	f, err := os.Open(filepath.Join(s.nas, filepath.FromSlash(rel)))
	if errors.Is(err, os.ErrNotExist) {
		return fail("input_staging", "not_found", "", err)
	}
	if err != nil {
		return fail("input_staging", "storage_unavailable", "", err)
	}
	defer f.Close()
	if err := copyVerified(f, dest, ref); errors.Is(err, ErrIntegrity) {
		return fail("input_staging", "integrity", "", err)
	} else if err != nil {
		return fail("input_staging", "io_error", "", err)
	}
	return nil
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
func (s *Stager) readManifest(rel string, ref contract.FileRef, unpacked int64) (contract.FileManifest, error) {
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
	if err := json.Unmarshal(data, &m); err != nil || len(m) == 0 || int64(manifestBytes(m)) > unpacked {
		return nil, fail("input_staging", "invalid", "", errors.New("a manifest file lists files within unpacked_bytes"))
	}
	return m, nil
}

// copyTree copies every file a manifest names from NAS/root/NAME to dest/NAME.
func (s *Stager) copyTree(rel string, m contract.FileManifest, dest string) (uint64, error) {
	var n uint64
	for _, name := range sortedKeys(m) {
		ref := m[name]
		if !cleanName(name) || !validRef(ref) {
			return n, fail("input_staging", "invalid", "", errors.New("manifest names are clean relative paths"))
		}
		if err := s.fromNAS(rel+"/"+name, ref, filepath.Join(dest, filepath.FromSlash(name))); err != nil {
			return n, err
		}
		n += uint64(ref.SizeBytes)
	}
	return n, nil
}

func manifestBytes(m contract.FileManifest) uint64 {
	var n uint64
	for _, ref := range m {
		n += uint64(max(ref.SizeBytes, 0))
	}
	return n
}

// manifestID is a tree's content identity: its sorted names and refs.
func manifestID(m contract.FileManifest) string {
	parts := []string{"tree"}
	for _, name := range sortedKeys(m) {
		parts = append(parts, name+" "+m[name].SHA256+" "+strconv.FormatInt(m[name].SizeBytes, 10))
	}
	return identity(parts...)
}

// identity names content from its defining parts.
func identity(parts ...string) string { return sha256Hex([]byte(strings.Join(parts, "\n"))) }

// ---- Entries ----------------------------------------------------------------

func (s *Stager) lock(key string) func() {
	s.mu.Lock()
	l := s.locks[key]
	if l == nil {
		l = &sync.Mutex{}
		s.locks[key] = l
	}
	s.mu.Unlock()
	l.Lock()
	return l.Unlock
}

// need asks the sweep for room on path's volume.
func (s *Stager) need(ctx context.Context, path string, bytes uint64) error {
	if s.sweep == nil {
		return nil
	}
	if err := s.sweep.Need(ctx, path, bytes); err != nil {
		return fail("input_staging", "storage_full", "", err)
	}
	return nil
}

// file returns the cached file for ref, fetching it on a miss.
func (s *Stager) file(ctx context.Context, ref contract.FileRef, fetch func(string) error) (string, uint64, error) {
	key := "files/" + ref.SHA256
	defer s.lock(key)()
	path := filepath.Join(s.root, key)
	if info, err := os.Stat(path); err == nil && info.Size() == ref.SizeBytes {
		touch(path)
		return path, 0, nil
	}
	if err := s.need(ctx, s.root, uint64(ref.SizeBytes)); err != nil {
		return "", 0, err
	}
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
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

// tree returns the cached tree for key, building it on a miss. bytes is
// the room asked of the sweep first; a build that learns its size later asks
// itself.
func (s *Stager) tree(ctx context.Context, key string, bytes uint64, build func(string) (uint64, error)) (string, uint64, error) {
	defer s.lock(key)()
	path := filepath.Join(s.root, key)
	if info, err := os.Stat(path); err == nil && info.IsDir() {
		touch(path)
		return path, 0, nil
	}
	if err := s.need(ctx, s.root, bytes); err != nil {
		return "", 0, err
	}
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.RemoveAll(tmp)
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		return "", 0, err
	}
	n, err := build(tmp)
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
	return os.WriteFile(filepath.Join(s.usesDir(key), identity(abs)[:16]), []byte(abs), 0o644)
}

// inUse reports whether an attempt folder that read key still exists,
// dropping the records of folders that are gone.
func (s *Stager) inUse(key string) bool {
	records, _ := os.ReadDir(s.usesDir(key))
	used := false
	for _, r := range records {
		p := filepath.Join(s.usesDir(key), r.Name())
		dir, err := os.ReadFile(p)
		if err == nil {
			if _, err := os.Stat(string(dir)); err == nil {
				used = true
				continue
			}
		}
		os.Remove(p)
	}
	return used
}

// Entries lists the cache for the sweep.
func (s *Stager) Entries() []contract.CacheEntry {
	s.mu.Lock()
	needed := s.needed
	s.mu.Unlock()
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
			out = append(out, contract.CacheEntry{Key: key, Volume: s.root, Bytes: bytes, InUse: s.inUse(key),
				NeededBy: needed[key], LastUsed: info.ModTime()})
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
	defer s.lock(key)()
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
	for _, e := range s.Entries() {
		keys = append(keys, e.Key)
	}
	return keys
}

// SetNeeded records, per entry key, the highest class of queued work that
// needs it, so the sweep frees production's entries last.
func (s *Stager) SetNeeded(needed map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.needed = needed
}
