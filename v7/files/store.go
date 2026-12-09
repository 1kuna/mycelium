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
	root     string
	floor    uint64 // 0 = the volume's measured Floor
	stored   func(contract.FileRef)
	refused  func(stage, remedy string, bytes uint64)
	reused   func(context.Context, contract.FileRef) (bool, error)
	disk     func(string) (free, total uint64, err error)
	need     atomic.Uint64 // most recent attainable admission demand
	pressure chan struct{}

	mu      sync.Mutex // placement and removal of blobs; the writer table
	writers map[string]*writer
	admitMu sync.Mutex // one admission at a time, so reservations add up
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
	s := &Store{root: root, floor: floor, disk: usage, writers: map[string]*writer{}, pressure: make(chan struct{}, 1)}
	for _, o := range opts {
		o(s)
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

func (s *Store) blobPath(sha string) string   { return filepath.Join(s.root, "blobs", sha[:2], sha) }
func (s *Store) gonePath(sha string) string   { return s.blobPath(sha) + ".expired" }
func (s *Store) uploadPath(sha string) string { return filepath.Join(s.root, "uploads", sha) }
func (s *Store) statePath(sha string) string  { return s.uploadPath(sha) + ".state" }

// Stat reports whether the exact bytes are stored.
func (s *Store) Stat(_ context.Context, ref contract.FileRef) (bool, error) {
	if !validRef(ref) {
		return false, ErrIntegrity
	}
	ok, err := s.present(ref.SHA256, ref.SizeBytes)
	if !ok || err != nil {
		return ok, err
	}
	f, err := os.Open(s.blobPath(ref.SHA256))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, f.Close()
}

// Expired reports whether retention removed the bytes (their tombstone is
// in place) and no upload has placed them again.
func (s *Store) Expired(_ context.Context, ref contract.FileRef) (bool, error) {
	if !validSHA(ref.SHA256) {
		return false, ErrIntegrity
	}
	_, err := os.Lstat(s.gonePath(ref.SHA256))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// present: the blob exists with that size (size < 0: any) and retention has
// not removed it.
func (s *Store) present(sha string, size int64) (bool, error) {
	info, err := os.Lstat(s.blobPath(sha))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || size >= 0 && info.Size() != size {
		return false, nil
	}
	if _, err := os.Lstat(s.gonePath(sha)); err == nil {
		return false, nil
	}
	return true, nil
}

// Open reads stored bytes.
func (s *Store) Open(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
	ok, err := s.Stat(ctx, ref)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, os.ErrNotExist
	}
	return os.Open(s.blobPath(ref.SHA256))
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
	if err := s.admitRequest(uint64(ref.SizeBytes), "upload"); err != nil {
		return err
	}
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := copyVerified(r, tmp, ref); err != nil {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(s.gonePath(ref.SHA256)), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(s.gonePath(ref.SHA256), nil, 0o600); err != nil {
		return err
	}
	if err := os.Remove(s.blobPath(ref.SHA256)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if ok, err := s.present(ref.SHA256, ref.SizeBytes); err != nil || ok {
		os.Remove(path)
		return false, err
	}
	dest := s.blobPath(ref.SHA256)
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return false, err
	}
	if err := os.Rename(path, dest); err != nil {
		return false, err
	}
	if err := syncDir(filepath.Dir(dest)); err != nil {
		return false, err
	}
	if err := os.Remove(s.gonePath(ref.SHA256)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, nil
}

// ---- Capacity -------------------------------------------------------------

// admit refuses a write that would take the volume below its floor.
// Open uploads count for the bytes they have yet to write.
func (s *Store) admit(size uint64) (string, uint64, error) {
	s.admitMu.Lock()
	defer s.admitMu.Unlock()
	reserved := s.reserved()
	need := reserved + min(size, ^uint64(0)-reserved)
	free, total, err := s.disk(s.root)
	if err != nil {
		return "", 0, err
	}
	floor := s.floor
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
	data, err := os.ReadFile(s.statePath(sha))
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
	entries, _ := os.ReadDir(filepath.Join(s.root, "uploads"))
	var out []uploadState
	for _, e := range entries {
		if sha, ok := strings.CutSuffix(e.Name(), ".state"); ok {
			if st, err := s.readUpload(sha); err == nil {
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
	if st, err := s.readUpload(ref.SHA256); err == nil {
		if st.Size != ref.SizeBytes {
			return errUploadConflict
		}
		return nil
	}
	if err := s.admitRequest(uint64(ref.SizeBytes), "upload"); err != nil {
		return err
	}
	f, err := os.OpenFile(s.uploadPath(ref.SHA256), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	f.Close()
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
	for _, st := range s.uploads() {
		info, err := os.Stat(s.statePath(st.SHA256))
		if err != nil || !info.ModTime().Before(before) {
			continue
		}
		s.mu.Lock()
		_, busy := s.writers[st.SHA256]
		s.mu.Unlock()
		if !busy {
			s.clearUpload(st.SHA256)
		}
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
func (s *Store) acquire(ctx context.Context, sha string) (context.Context, func(), error) {
	for {
		s.mu.Lock()
		w := s.writers[sha]
		if w == nil {
			wctx, cancel := context.WithCancel(ctx)
			w = &writer{cancel: cancel, done: make(chan struct{})}
			s.writers[sha] = w
			s.mu.Unlock()
			return wctx, func() {
				cancel()
				s.mu.Lock()
				delete(s.writers, sha)
				s.mu.Unlock()
				close(w.done)
			}, nil
		}
		s.mu.Unlock()
		w.cancel()
		select {
		case <-w.done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}
