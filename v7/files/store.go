package files

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Store is the queue's content-addressed file store. Layout under its root:
//
//	blobs/AB/SHA256          verified bytes, immutable
//	blobs/AB/SHA256.expired  the bytes were removed by retention (answers 410)
//	uploads/SHA256           a tus upload's accepted prefix
//	uploads/SHA256.state     its size, accepted offset and hash state
//	tmp/                     in-process writes before they verify
//
// The store has no size of its own: the disk floor is its only limit.
type Store struct {
	root         string
	legacy       string
	mount        string
	parentDevice uint64
	deviceAt     func(string) (uint64, error)
	volume       atomic.Pointer[string]
	placements   [256]sync.Mutex
	floor        uint64 // 0 = the volume's measured Floor
	stored       func(contract.FileRef)
	refused      func(stage, remedy string, bytes uint64)
	reused       func(context.Context, contract.FileRef) (bool, error)
	disk         func(string) (free, total uint64, err error)
	need         atomic.Uint64 // most recent attainable admission demand
	pressure     chan struct{}

	mu       sync.Mutex // the upload writer table
	writers  map[string]*writer
	admitMu  sync.Mutex // one admission at a time, so reservations add up
	inflight uint64     // temporary writes reserved during admission
}

// StoreOption configures OpenStore.
type StoreOption func(*Store)

// OnStored is called after new bytes are placed (never for bytes already
// present), outside every lock, so the queue's file index can record the
// upload time and later condemn an upload no job ever named.
func OnStored(fn func(contract.FileRef)) StoreOption { return func(st *Store) { st.stored = fn } }

// OnCapacityRefused records requests rejected at the file-store floor.
func OnCapacityRefused(fn func(stage, remedy string, bytes uint64)) StoreOption {
	return func(st *Store) { st.refused = fn }
}

// OnReused is asked when a sender confirms bytes are stored instead of
// uploading them (HEAD on the blob): the queue starts their retention age
// again under its condemnation fence, reports false when they are not
// stored, and refuses as retryable bytes retention is removing.
func OnReused(fn func(context.Context, contract.FileRef) (bool, error)) StoreOption {
	return func(st *Store) { st.reused = fn }
}

// OpenStore opens (creating) the store at root. floor is the free space the
// volume keeps; 0 uses the volume's measured Floor.
func OpenStore(root string, floor uint64, opts ...StoreOption) (*Store, error) {
	s := &Store{root: root, floor: floor, disk: usage, deviceAt: localfs.Device, writers: map[string]*writer{}, pressure: make(chan struct{}, 1)}
	for _, o := range opts {
		o(s)
	}
	if s.mount != "" {
		// A share may be offline at startup. Never create its store layout
		// through an unmounted path or make the local queue wait for it.
		var err error
		s.parentDevice, err = localfs.Device(filepath.Dir(s.mount))
		if err != nil {
			return nil, err
		}
		return s, nil
	}
	for _, dir := range []string{"blobs", "uploads", "tmp"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o700); err != nil {
			return nil, err
		}
	}
	// In-process writes that never verified are garbage after a restart.
	if entries, err := os.ReadDir(filepath.Join(root, "tmp")); err == nil {
		for _, e := range entries {
			os.Remove(filepath.Join(root, "tmp", e.Name()))
		}
	}
	return s, nil
}

func blobPath(root, sha string) string        { return filepath.Join(root, "blobs", sha[:2], sha) }
func uploadPath(root, sha string) string      { return filepath.Join(root, "uploads", sha) }
func (s *Store) blobPath(sha string) string   { return blobPath(s.root, sha) }
func (s *Store) gonePath(sha string) string   { return s.blobPath(sha) + ".expired" }
func (s *Store) uploadPath(sha string) string { return uploadPath(s.root, sha) }
func (s *Store) statePath(sha string) string  { return s.uploadPath(sha) + ".state" }

func (s *Store) placement(sha string) *sync.Mutex {
	var shard [1]byte
	_, _ = hex.Decode(shard[:], []byte(sha[:2]))
	return &s.placements[shard[0]]
}

func unavailable() error {
	return &contract.APIError{Status: http.StatusServiceUnavailable, Code: contract.CodeFileStoreUnavailable,
		Message: "the file store is temporarily unavailable"}
}

func (s *Store) ready() error {
	if s.mount == "" {
		return nil
	}
	mount, err := s.deviceAt(s.mount)
	if err != nil || mount == s.parentDevice {
		return unavailable()
	}
	root, err := s.deviceAt(s.root)
	if err != nil || root != mount {
		return unavailable()
	}
	return nil
}

func missing(err error) bool { return errors.Is(err, os.ErrNotExist) }

func exists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if missing(err) {
		return false, nil
	}
	return err == nil, err
}

// openBlob checks expiry and opens the same file that will serve the
// bytes. An opened local descriptor stays valid through migration.
func openBlob(root, sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	path := blobPath(root, sha)
	gone, err := exists(path + ".expired")
	if gone || err != nil {
		return nil, nil, gone, err
	}
	f, err := os.Open(path)
	if missing(err) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || size >= 0 && info.Size() != size {
		f.Close()
		return nil, nil, false, err
	}
	return f, info, false, nil
}

func (s *Store) find(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	var legacyExpired bool
	if s.legacy != "" {
		// Prefer an existing local copy so reads of unmoved files don't
		// wait on an unresponsive share. Expiry fences both copies.
		f, info, gone, err := openBlob(s.legacy, sha, size)
		if f != nil || err != nil {
			return f, info, false, err
		}
		legacyExpired = gone
	}
	if err := s.ready(); err != nil {
		if legacyExpired {
			return nil, nil, true, nil
		}
		return nil, nil, false, err
	}
	f, info, gone, err := openBlob(s.root, sha, size)
	if s.mount != "" {
		switch {
		case err != nil:
			err = unavailable()
		case f == nil && !gone:
			err = s.ready()
		}
	}
	if f == nil && legacyExpired {
		return nil, nil, true, nil
	}
	return f, info, gone, err
}

func (s *Store) Stat(_ context.Context, ref contract.FileRef) (bool, error) {
	if !validRef(ref) {
		return false, ErrIntegrity
	}
	f, _, _, err := s.find(ref.SHA256, ref.SizeBytes)
	if f != nil {
		return true, f.Close()
	}
	return false, err
}

func (s *Store) Expired(_ context.Context, ref contract.FileRef) (bool, error) {
	if !validSHA(ref.SHA256) {
		return false, ErrIntegrity
	}
	f, _, gone, err := s.find(ref.SHA256, -1)
	if f != nil {
		f.Close()
	}
	return gone, err
}

func (s *Store) present(sha string, size int64) (bool, error) {
	f, _, _, err := s.find(sha, size)
	if f != nil {
		return true, f.Close()
	}
	return false, err
}

// Open reads stored bytes.
func (s *Store) Open(_ context.Context, ref contract.FileRef) (io.ReadCloser, error) {
	if !validRef(ref) {
		return nil, ErrIntegrity
	}
	f, _, _, err := s.find(ref.SHA256, ref.SizeBytes)
	if f == nil && err == nil {
		err = os.ErrNotExist
	}
	if err != nil {
		return nil, err
	}
	return f, nil
}

func (s *Store) makeShard(sha string) error {
	err := os.Mkdir(filepath.Dir(s.blobPath(sha)), 0o700)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return localfs.SyncParent(filepath.Dir(s.blobPath(sha)))
}

func unlink(path string) error {
	err := os.Remove(path)
	if missing(err) {
		return nil
	}
	return err
}

// Put stores bytes from r, verifying size and SHA-256 before they become
// visible. Bytes already stored are not written again.
func (s *Store) Put(_ context.Context, r io.Reader, ref contract.FileRef) error {
	if !validRef(ref) {
		return ErrIntegrity
	}
	if ok, err := s.present(ref.SHA256, ref.SizeBytes); err != nil || ok {
		return err
	}
	release, err := s.reserve(uint64(ref.SizeBytes), "upload")
	if err != nil {
		return err
	}
	defer release()
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := copyVerifiedFile(r, tmp, ref); err != nil {
		return err
	}
	return s.place(ref, tmp)
}

// Remove removes bytes for the retention sweep. The tombstone is written
// first, so the bytes are gone to every reader even if the unlink fails, and a
// later upload of the same digest places fresh bytes.
func (s *Store) Remove(_ context.Context, ref contract.FileRef) error {
	if !validSHA(ref.SHA256) {
		return ErrIntegrity
	}
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if err := s.ready(); err != nil {
		return err
	}
	if err := s.makeShard(ref.SHA256); err != nil {
		return err
	}
	if s.legacy != "" {
		old := blobPath(s.legacy, ref.SHA256)
		if present, err := exists(old); err != nil {
			return err
		} else if present {
			if err := writeAtomic(old+".expired", nil); err != nil {
				return err
			}
		}
	}
	if err := writeAtomic(s.gonePath(ref.SHA256), nil); err != nil {
		return err
	}
	if err := unlink(s.blobPath(ref.SHA256)); err != nil {
		return err
	}
	if s.legacy != "" {
		old := blobPath(s.legacy, ref.SHA256)
		if err := unlink(old); err != nil {
			return err
		}
		return unlink(old + ".expired")
	}
	return nil
}

// place moves verified bytes at path into the store. It reports the bytes
// to the file index only when they are new.
func (s *Store) place(ref contract.FileRef, path string) error {
	fresh, err := s.placeLocked(ref, path)
	if err == nil && fresh && s.stored != nil {
		s.stored(ref)
	}
	return err
}

func (s *Store) placeLocked(ref contract.FileRef, path string) (bool, error) {
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if err := s.ready(); err != nil {
		return false, err
	}
	f, _, _, err := openBlob(s.root, ref.SHA256, ref.SizeBytes)
	if f != nil {
		f.Close()
		return false, unlink(path)
	}
	if err != nil {
		return false, err
	}
	if err := s.publish(ref.SHA256, path); err != nil {
		return false, err
	}
	return true, unlink(s.gonePath(ref.SHA256))
}

func (s *Store) publish(sha, path string) error {
	if err := s.makeShard(sha); err != nil {
		return err
	}
	return localfs.RenameDurable(path, s.blobPath(sha))
}

// ---- Capacity -------------------------------------------------------------

// admit refuses a write that would take the volume below its floor.
// Open uploads count for the bytes they have yet to write.
func (s *Store) admit(size uint64) (string, uint64, error) {
	s.admitMu.Lock()
	defer s.admitMu.Unlock()
	return s.admitLocked(size)
}

func (s *Store) admitLocked(size uint64) (string, uint64, error) {
	if err := s.ready(); err != nil {
		return "", 0, err
	}
	reserved := s.reserved() + s.inflight
	need := reserved + min(size, ^uint64(0)-reserved)
	free, total, err := s.disk(s.root)
	if err != nil {
		return "", 0, err
	}
	floor := s.floor
	if s.mount != "" {
		if id, err := localfs.Volume(s.root); err == nil {
			s.volume.Store(&id)
		}
	}
	if floor == 0 {
		floor = Floor(total)
	}
	above := free - min(free, floor)
	if free >= floor && above >= need {
		if want := s.need.Load(); want <= above {
			s.need.Store(0)
		}
		return "", 0, nil
	}
	ceiling := total - min(floor, total)
	refusal := &contract.APIError{Status: http.StatusInsufficientStorage, Code: contract.CodeFileStoreCapacity,
		Message: "the file store needs " + sizeText(need) + " and has " + sizeText(above) + " above the disk floor"}
	switch {
	case size > ceiling:
		return "Reduce the input or output size to fit above the file-store floor", 0, refusal
	case need > ceiling:
		return "Wait for active uploads to release their reservations", 0, refusal
	}
	if need > s.need.Load() {
		s.need.Store(need)
		select {
		case s.pressure <- struct{}{}:
		default:
		}
	}
	return "free", floor + need - free, refusal
}

func (s *Store) admitRequest(size uint64, stage string) error {
	remedy, bytes, err := s.admit(size)
	if s.refused != nil && remedy != "" {
		s.refused(stage, remedy, bytes)
	}
	return err
}

// reserve counts unpublished writes against the same volume as tus.
func (s *Store) reserve(size uint64, stage string) (func(), error) {
	s.admitMu.Lock()
	remedy, bytes, err := s.admitLocked(size)
	if err == nil {
		s.inflight += size
	}
	s.admitMu.Unlock()
	if s.refused != nil && remedy != "" && stage != "migration" {
		s.refused(stage, remedy, bytes)
	}
	if err != nil {
		return nil, err
	}
	return func() {
		s.admitMu.Lock()
		s.inflight -= size
		s.admitMu.Unlock()
	}, nil
}

// Volume returns the last measured share identity without filesystem I/O.
func (s *Store) Volume() string {
	if id := s.volume.Load(); id != nil {
		return *id
	}
	return ""
}

// Demand is the space an upload recently needed above the store's floor.
func (s *Store) Demand() uint64 { return s.need.Load() }

// Pressure wakes the queue's expiration sweep on a new storage demand.
func (s *Store) Pressure() <-chan struct{} { return s.pressure }

// reserved is what open uploads have yet to write.
func (s *Store) reserved() uint64 {
	var n uint64
	for _, st := range s.uploads() {
		n += uint64(st.Size - st.Offset)
	}
	return n
}

// ---- Uploads --------------------------------------------------------------

// uploadState is one tus session's durable progress. Offset bytes of the
// data file are synced and Sum is the SHA-256 state over exactly them, so a
// resumed upload never hashes its prefix again.
type uploadState struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
	Offset int64  `json:"offset"`
	Sum    []byte `json:"sum,omitempty"`
}

func (s *Store) readUpload(sha string) (uploadState, error) {
	return readUpload(s.root, sha)
}

func readUpload(root, sha string) (uploadState, error) {
	data, err := os.ReadFile(uploadPath(root, sha) + ".state")
	if err != nil {
		return uploadState{}, err
	}
	var st uploadState
	if err := json.Unmarshal(data, &st); err != nil || st.SHA256 != sha || st.Offset < 0 || st.Offset > st.Size {
		return uploadState{}, errors.New("upload state is unreadable")
	}
	return st, nil
}

func (s *Store) writeUpload(st uploadState) error {
	data, _ := json.Marshal(st)
	return writeAtomic(s.statePath(st.SHA256), data)
}

func (s *Store) uploads() []uploadState {
	return uploads(s.root)
}

func uploads(root string) []uploadState {
	entries, _ := os.ReadDir(filepath.Join(root, "uploads"))
	var out []uploadState
	for _, e := range entries {
		if sha, ok := strings.CutSuffix(e.Name(), ".state"); ok && validSHA(sha) {
			if st, err := readUpload(root, sha); err == nil {
				out = append(out, st)
			}
		}
	}
	return out
}

func (s *Store) clearUpload(sha string) {
	os.Remove(s.statePath(sha))
	os.Remove(s.uploadPath(sha))
}

// createUpload opens a session, or keeps the one already open for the same
// bytes (a client resuming after a lost reply).
func (s *Store) createUpload(ref contract.FileRef) error {
	if err := s.moveUpload(ref.SHA256); err != nil {
		return err
	}
	if st, err := s.readUpload(ref.SHA256); err == nil {
		if st.Size != ref.SizeBytes {
			return errUploadConflict
		}
		return nil
	} else if !missing(err) {
		return err
	}
	release, err := s.reserve(uint64(ref.SizeBytes), "upload")
	if err != nil {
		return err
	}
	defer release()
	f, err := os.OpenFile(s.uploadPath(ref.SHA256), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return s.writeUpload(uploadState{SHA256: ref.SHA256, Size: ref.SizeBytes})
}

var (
	errUploadConflict    = errors.New("upload conflicts with an open session")
	errUploadInterrupted = errors.New("upload request interrupted")
)

// saveEvery bounds the bytes a cut connection costs: progress is synced and
// recorded each time this much has arrived.
const saveEvery = 64 * mib

// appendUpload writes body at the session's offset and returns the new
// state. Bytes past the recorded offset (written before a crash, never
// recorded) are cut first, so the data file always matches the hash state.
func (s *Store) appendUpload(st uploadState, body io.Reader) (uploadState, error) {
	f, err := os.OpenFile(s.uploadPath(st.SHA256), os.O_WRONLY, 0)
	if err != nil {
		return st, err
	}
	defer f.Close()
	if err := f.Truncate(st.Offset); err != nil {
		return st, err
	}
	if _, err := f.Seek(st.Offset, io.SeekStart); err != nil {
		return st, err
	}
	h := sha256.New()
	if len(st.Sum) > 0 {
		if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(st.Sum); err != nil {
			return st, err
		}
	}
	save := func(offset int64) error {
		if err := f.Sync(); err != nil {
			return err
		}
		sum, _ := h.(encoding.BinaryMarshaler).MarshalBinary()
		next := st
		next.Offset, next.Sum = offset, sum
		if err := s.writeUpload(next); err != nil {
			return err
		}
		st = next
		return nil
	}
	buf := make([]byte, mib)
	offset, unsaved := st.Offset, int64(0)
	for offset < st.Size {
		n, rerr := body.Read(buf[:min(int64(len(buf)), st.Size-offset)])
		if n > 0 {
			if _, err := f.Write(buf[:n]); err != nil {
				return st, err
			}
			h.Write(buf[:n])
			offset += int64(n)
			if unsaved += int64(n); unsaved >= saveEvery {
				if err := save(offset); err != nil {
					return st, err
				}
				unsaved = 0
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			if err := save(offset); err != nil {
				return st, err
			}
			return st, errors.Join(errUploadInterrupted, rerr)
		}
	}
	return st, save(offset)
}

// finishUpload verifies a complete session and places its bytes. A digest
// mismatch discards the session: those bytes can never become the blob.
func (s *Store) finishUpload(st uploadState) error {
	h := sha256.New()
	if len(st.Sum) > 0 {
		if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(st.Sum); err != nil {
			return err
		}
	}
	if hex.EncodeToString(h.Sum(nil)) != st.SHA256 {
		s.clearUpload(st.SHA256)
		return ErrIntegrity
	}
	ref := contract.FileRef{SHA256: st.SHA256, SizeBytes: st.Size}
	if err := s.place(ref, s.uploadPath(st.SHA256)); err != nil {
		return err
	}
	os.Remove(s.statePath(st.SHA256))
	return nil
}

// expireUploads drops sessions that made no progress since before. An idle
// upload session expires; the client uploads the original again.
func (s *Store) expireUploads(before time.Time) {
	expire := func(root string) {
		for _, st := range uploads(root) {
			_, release, ok := s.tryWriter(context.Background(), st.SHA256)
			if !ok {
				continue
			}
			path := uploadPath(root, st.SHA256)
			if info, err := os.Stat(path + ".state"); err == nil && info.ModTime().Before(before) {
				if unlink(path+".state") == nil {
					_ = unlink(path)
				}
			}
			release()
		}
	}
	if s.ready() == nil {
		expire(s.root)
	}
	if s.legacy != "" {
		expire(s.legacy)
	}
}

// ---- Writers ----------------------------------------------------------------

// writer is the one request allowed to change a session. A newer request
// for the same session takes over: the older one is cancelled (its stalled
// body read is cut), records the bytes it received, and gives way.
type writer struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// acquire waits until this request owns the session and returns a context
// that a later request cancels to take over, and the release.
func (s *Store) tryWriter(ctx context.Context, sha string) (context.Context, func(), bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writers[sha] != nil {
		return nil, nil, false
	}
	wctx, cancel := context.WithCancel(ctx)
	w := &writer{cancel: cancel, done: make(chan struct{})}
	s.writers[sha] = w
	return wctx, func() {
		cancel()
		s.mu.Lock()
		delete(s.writers, sha)
		s.mu.Unlock()
		close(w.done)
	}, true
}

func (s *Store) acquire(ctx context.Context, sha string) (context.Context, func(), error) {
	for {
		if wctx, release, ok := s.tryWriter(ctx, sha); ok {
			return wctx, release, nil
		}
		s.mu.Lock()
		w := s.writers[sha]
		s.mu.Unlock()
		if w == nil {
			continue
		}
		w.cancel()
		select {
		case <-w.done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}
