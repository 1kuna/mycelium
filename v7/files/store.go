package files

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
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
//	project-wheels/SCOPE/SHA  immutable environment packages scoped to a project
//
// The store has no size of its own: the disk floor is its only limit.
type Store struct {
	root       string
	peerToken  string
	cold       *ColdTier
	local      localStorage
	placements [256]sync.Mutex
	states     [256]sync.Mutex // state-file commits and reads, never upload bodies
	publishing sync.Map        // per-digest publication and hot expiry
	unsynced   sync.Map        // hot names whose directory sync reported an error
	floor      uint64          // 0 = the volume's measured Floor
	stored     func(contract.FileRef) error
	refused    func(stage, remedy string, bytes uint64)
	reused     func(context.Context, contract.FileRef) (bool, error)
	expired    func(context.Context, string) (bool, error)
	disk       func(string) (free, total uint64, err error)
	need       atomic.Uint64 // most recent attainable admission demand
	pressure   chan struct{}
	index      *index

	mu       sync.Mutex // the upload writer table
	writers  map[string]*writer
	admitMu  sync.Mutex // one admission at a time, so reservations add up
	inflight uint64     // temporary writes reserved during admission
}

// StoreOption configures OpenStore.
type StoreOption func(*Store)

// WithPeerToken authorizes checkpoint verification against registered holders.
func WithPeerToken(token string) StoreOption { return func(s *Store) { s.peerToken = token } }

// Blob operations run under the placement lock. Upload operations
// run with the sole writer for that digest.
type localStorage interface {
	openStored(string, int64) (*os.File, os.FileInfo, bool, error)
	install(contract.FileRef, string, bool) error
	removeStored(string) error
	savePrefix(uploadState, int64, hash.Hash) error
	clearUpload(string)
}

// OnStored records durable bytes before the upload is acknowledged. It
// runs outside the placement lock and serializes with expiry of that digest.
func OnStored(fn func(contract.FileRef) error) StoreOption { return func(st *Store) { st.stored = fn } }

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

// OnExpired consults the ordered retention tombstone before serving bytes.
func OnExpired(fn func(context.Context, string) (bool, error)) StoreOption {
	return func(st *Store) { st.expired = fn }
}

// OpenStore opens (creating) the store at root. floor is the free space the
// volume keeps; 0 uses the volume's measured Floor.
func OpenStore(root string, floor uint64, opts ...StoreOption) (*Store, error) {
	s := &Store{root: root, floor: floor, disk: usage, writers: map[string]*writer{}, pressure: make(chan struct{}, 1), index: newIndex()}
	s.local = s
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

func blobPath(root, sha string) string        { return filepath.Join(root, "blobs", sha[:2], sha) }
func uploadPath(root, sha string) string      { return filepath.Join(root, "uploads", sha) }
func (s *Store) blobPath(sha string) string   { return blobPath(s.root, sha) }
func (s *Store) gonePath(sha string) string   { return s.blobPath(sha) + ".expired" }
func (s *Store) uploadPath(sha string) string { return uploadPath(s.root, sha) }
func (s *Store) statePath(sha string) string  { return s.uploadPath(sha) + ".state" }

func shardNumber(sha string) byte {
	var shard [1]byte
	_, _ = hex.Decode(shard[:], []byte(sha[:2]))
	return shard[0]
}

func (s *Store) placement(sha string) *sync.Mutex {
	return &s.placements[shardNumber(sha)]
}

func unavailable() error {
	return &contract.APIError{Status: http.StatusServiceUnavailable, Code: contract.CodeFileStoreUnavailable,
		Message: "the file store is temporarily unavailable"}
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
// bytes. An opened local descriptor stays valid through demotion.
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
	return checkedBlob(f, size)
}

func checkedBlob(f *os.File, size int64) (*os.File, os.FileInfo, bool, error) {
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || size >= 0 && info.Size() != size {
		f.Close()
		return nil, nil, false, err
	}
	return f, info, false, nil
}

func (s *Store) find(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	f, info, gone, err := s.openLocal(sha, size)
	if f != nil || gone || err != nil || s.cold == nil {
		return f, info, gone, err
	}
	f, info, gone, err = s.cold.find(sha, size)
	// A local publication or expiry may have landed during a share read.
	if local, stat, expired, localErr := s.openLocal(sha, size); local != nil || expired || localErr != nil {
		if f != nil {
			f.Close()
		}
		return local, stat, expired, localErr
	}
	return f, info, gone, err
}

func (s *Store) openLocal(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	return s.local.openStored(sha, size)
}

func (s *Store) openStored(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	f, info, gone, err := openBlob(s.root, sha, size)
	if f != nil {
		if err := s.syncHotName(s.blobPath(sha)); err != nil {
			f.Close()
			return nil, nil, false, err
		}
	}
	return f, info, gone, err
}

func (s *Store) Stat(ctx context.Context, ref contract.FileRef) (bool, error) {
	if !validRef(ref) {
		return false, ErrIntegrity
	}
	if s.expired != nil {
		if gone, err := s.expired(ctx, ref.SHA256); gone || err != nil {
			return false, err
		}
	}
	f, _, gone, err := s.find(ref.SHA256, ref.SizeBytes)
	if f != nil {
		return true, f.Close()
	}
	if !gone {
		// The store handed this file to the machines that keep it. A cold
		// tier that lacks the bytes says nothing about them.
		if present, known := s.index.elsewhere(ref.SHA256, ref.SizeBytes); present {
			return true, nil
		} else if known && err == nil {
			return false, unavailable()
		}
	}
	return false, err
}

// LocalExpiryMarker reads the old store tombstone during queue startup.
func (s *Store) LocalExpiryMarker(sha string) (bool, error) {
	if !validSHA(sha) {
		return false, ErrIntegrity
	}
	return exists(s.gonePath(sha))
}

// RestoreLegacyReplacement probes a replacement hidden by a legacy
// marker. Cold I/O runs without the publication lock. The final hot
// check and ordered settlement serialize with same-digest uploads.
func (s *Store) RestoreLegacyReplacement(ctx context.Context, ref contract.FileRef, allowCold bool, current func() (bool, error), settle func(bool) error) (needsCold bool, err error) {
	if !validRef(ref) {
		return false, ErrIntegrity
	}
	sha := ref.SHA256
	if s.cold != nil {
		if _, busy := s.cold.mutations.LoadOrStore(sha, struct{}{}); busy {
			return false, unavailable()
		}
		defer s.cold.mutations.Delete(sha)
	}
	path := s.blobPath(sha)
	var hot os.FileInfo
	f, err := os.Open(path)
	if err == nil {
		hot, err = verifyBlobFile(ctx, f, ref, nil, nil)
		err = errors.Join(err, f.Close())
	}
	corruptHot := errors.Is(err, ErrIntegrity) && hot != nil && hot.Mode().IsRegular()
	if err != nil && !missing(err) && (!corruptHot || s.cold == nil) {
		return false, err
	}
	var cold bool
	probedCold := (hot == nil || corruptHot) && s.cold != nil
	if probedCold {
		if !allowCold {
			return true, nil
		}
		cold, err = s.cold.restoreReplacement(ctx, ref)
		if err != nil {
			return false, err
		}
		if corruptHot && !cold {
			return false, ErrIntegrity
		}
	}
	release, err := s.lockPublication(ctx, sha)
	if err != nil {
		return false, err
	}
	defer release()
	if ok, err := current(); err != nil || !ok {
		return false, err
	}
	lock := s.placement(sha)
	lock.Lock()
	now, err := os.Stat(path)
	present := cold
	switch {
	case err == nil:
		// A new hot name takes precedence over any cold copy. Verify
		// that exact inode on the next pass before making it readable.
		if hot == nil || !os.SameFile(hot, now) || !hot.ModTime().Equal(now.ModTime()) || hot.Size() != now.Size() {
			err = unavailable()
		} else if corruptHot {
			// The verified cold copy can serve reads once this exact
			// corrupt inode stops shadowing it.
			err = s.local.removeStored(sha)
		} else {
			present = true
		}
	case missing(err):
		err = nil
	}
	if err == nil && present {
		marker := s.gonePath(sha)
		err = unlink(marker)
		if err == nil {
			err = localfs.SyncParent(marker)
		}
	}
	lock.Unlock()
	if err != nil {
		return false, err
	}
	if !present {
		if peer, _ := s.index.elsewhere(sha, ref.SizeBytes); peer || s.cold != nil && !probedCold {
			return false, unavailable()
		}
	}
	return false, settle(present)
}

func (s *Store) Expired(ctx context.Context, ref contract.FileRef) (bool, error) {
	if !validSHA(ref.SHA256) {
		return false, ErrIntegrity
	}
	if s.expired != nil {
		if gone, err := s.expired(ctx, ref.SHA256); err != nil || gone {
			return gone, err
		}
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
func (s *Store) Open(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
	if !validRef(ref) {
		return nil, ErrIntegrity
	}
	if s.expired != nil {
		gone, err := s.expired(ctx, ref.SHA256)
		if err != nil {
			return nil, err
		}
		if gone {
			return nil, os.ErrNotExist
		}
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
func (s *Store) Put(ctx context.Context, r io.Reader, ref contract.FileRef) error {
	if !validRef(ref) {
		return ErrIntegrity
	}
	releasePublication, err := s.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	ok, err := s.presentLocal(ref.SHA256, ref.SizeBytes)
	if err == nil && ok && s.stored != nil {
		err = s.stored(ref)
	}
	releasePublication()
	if err != nil || ok {
		return err
	}
	return s.putVerified(ctx, r, ref, false)
}

func (s *Store) putVerified(ctx context.Context, r io.Reader, ref contract.FileRef, reconcile bool) error {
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
	return s.place(ctx, ref, tmp, reconcile)
}

// Remove removes bytes for the retention sweep. The tombstone is written
// first, so the bytes are gone to every reader even if the unlink fails, and a
// later upload of the same digest places fresh bytes.
func (s *Store) Remove(ctx context.Context, ref contract.FileRef) error {
	if !validSHA(ref.SHA256) {
		return ErrIntegrity
	}
	if s.cold != nil {
		return s.cold.expire(ctx, ref)
	}
	return s.expireLocal(ref)
}

// RemoveGuarded rechecks an ordered cleanup obligation against publication
// of the same digest. Only local mutation holds the publication lock.
func (s *Store) RemoveGuarded(ctx context.Context, ref contract.FileRef, current func() (bool, error)) error {
	if !validSHA(ref.SHA256) {
		return ErrIntegrity
	}
	if s.cold != nil {
		return s.cold.remove(ctx, ref, current)
	}
	_, err := s.expireGuarded(ctx, ref, current)
	return err
}

func (s *Store) expireGuarded(ctx context.Context, ref contract.FileRef, current func() (bool, error)) (bool, error) {
	release, err := s.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return false, err
	}
	defer release()
	ok, err := current()
	if err != nil || !ok {
		return false, err
	}
	return true, s.expireLocal(ref)
}

func (s *Store) lockPublication(ctx context.Context, sha string) (func(), error) {
	done := make(chan struct{})
	for ctx.Err() == nil {
		current, busy := s.publishing.LoadOrStore(sha, done)
		if !busy {
			return func() {
				s.publishing.Delete(sha)
				close(done)
			}, nil
		}
		select {
		case <-ctx.Done():
		case <-current.(chan struct{}):
		}
	}
	return nil, ctx.Err()
}

func (s *Store) expireLocal(ref contract.FileRef) error {
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if err := s.makeShard(ref.SHA256); err != nil {
		return err
	}
	if err := writeAtomic(s.gonePath(ref.SHA256), nil); err != nil {
		return err
	}
	s.index.removed(ref.SHA256, true)
	return s.local.removeStored(ref.SHA256)
}

func (s *Store) removeStored(sha string) error {
	if err := unlink(s.blobPath(sha)); err != nil {
		return err
	}
	s.unsynced.Delete(s.blobPath(sha))
	s.index.removed(sha, false)
	return nil
}

func (s *Store) presentLocal(sha string, size int64) (bool, error) {
	f, _, _, err := s.openLocal(sha, size)
	if f != nil {
		return true, f.Close()
	}
	return false, err
}

// place publishes verified local bytes, then commits their index entry
// before acknowledgement.
func (s *Store) place(ctx context.Context, ref contract.FileRef, path string, reconcile bool) error {
	release, err := s.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	defer release()
	if reconcile {
		// The fetch was authorized by quarantine. A concurrent upload
		// or expiry may have settled that state before the bytes arrived.
		_, err := s.expired(ctx, ref.SHA256)
		var status *contract.APIError
		if !errors.As(err, &status) || status.Code != contract.CodeFileReconciliationPending {
			return unavailable()
		}
	}
	if err := s.placeLocked(ref, path, reconcile); err != nil {
		return err
	}
	if s.stored != nil {
		return s.stored(ref)
	}
	return nil
}

func (s *Store) placeLocked(ref contract.FileRef, path string, replace bool) error {
	sha := ref.SHA256
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	if err := s.local.install(ref, path, replace); err != nil {
		return err
	}
	s.index.landed(ref)
	return nil
}

func (s *Store) install(ref contract.FileRef, path string, replace bool) error {
	sha := ref.SHA256
	if !replace {
		f, _, _, err := openBlob(s.root, sha, ref.SizeBytes)
		if f != nil {
			f.Close()
			if err := s.syncHotName(s.blobPath(sha)); err != nil {
				return err
			}
			return unlink(path)
		}
		if err != nil {
			return err
		}
	}
	if err := s.makeShard(sha); err != nil {
		return err
	}
	s.unsynced.Store(s.blobPath(sha), true)
	if err := localfs.RenameDurable(path, s.blobPath(sha)); err != nil {
		return err
	}
	if err := os.Remove(s.gonePath(sha)); missing(err) {
		s.unsynced.Delete(s.blobPath(sha))
		return nil
	} else if err != nil {
		return err
	}
	return s.syncHotName(s.blobPath(sha))
}

// A failed barrier can leave a readable name in the kernel's cache. Retry
// synchronizing that name before another reader or upload can confirm it.
func (s *Store) syncHotName(path string) error {
	if _, pending := s.unsynced.Load(path); !pending {
		return nil
	}
	if err := localfs.SyncParent(path); err != nil {
		return err
	}
	s.unsynced.Delete(path)
	return nil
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
	pending, err := s.reserved()
	if err != nil {
		return "", 0, err
	}
	reserved := pending + min(s.inflight, ^uint64(0)-pending)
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

// reserve counts unpublished writes against the same volume as tus.
func (s *Store) reserve(size uint64, stage string) (func(), error) {
	s.admitMu.Lock()
	remedy, bytes, err := s.admitLocked(size)
	if err == nil {
		s.inflight += size
	}
	s.admitMu.Unlock()
	if s.refused != nil && remedy != "" {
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

// Demand is the space an upload recently needed above the store's floor.
func (s *Store) Demand() uint64 { return s.need.Load() }

// Pressure wakes the queue's expiration sweep on a new storage demand.
func (s *Store) Pressure() <-chan struct{} { return s.pressure }

// reserved is what open uploads have yet to write.
func (s *Store) reserved() (uint64, error) {
	states, err := s.uploads()
	if err != nil {
		return 0, err
	}
	var n uint64
	for _, st := range states {
		remaining := uint64(st.Size - st.Offset)
		n += min(remaining, ^uint64(0)-n)
	}
	return n, nil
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
	lock := &s.states[shardNumber(sha)]
	lock.Lock()
	defer lock.Unlock()
	return s.readUploadLocked(sha)
}

func (s *Store) readUploadLocked(sha string) (uploadState, error) {
	path := s.statePath(sha)
	data, err := os.ReadFile(path)
	if err != nil {
		return uploadState{}, err
	}
	if err := s.syncHotName(path); err != nil {
		return uploadState{}, err
	}
	return decodeUpload(data, sha)
}

func decodeUpload(data []byte, sha string) (uploadState, error) {
	var st uploadState
	if err := json.Unmarshal(data, &st); err != nil || st.SHA256 != sha || st.Offset < 0 || st.Offset > st.Size {
		return uploadState{}, errors.New("upload state is unreadable")
	}
	return st, nil
}

func (s *Store) writeUpload(st uploadState) error {
	return s.writeUploadAt(st, time.Time{})
}

func (s *Store) writeUploadAt(st uploadState, modified time.Time) error {
	lock := &s.states[shardNumber(st.SHA256)]
	lock.Lock()
	defer lock.Unlock()
	path := s.statePath(st.SHA256)
	data, _ := json.Marshal(st)
	if err := writeAtomicAt(path, data, modified, 0600); err != nil {
		s.unsynced.Store(path, true)
		return err
	}
	s.unsynced.Delete(path)
	return nil
}

func (s *Store) uploads() ([]uploadState, error) {
	entries, err := os.ReadDir(filepath.Join(s.root, "uploads"))
	if err != nil {
		return nil, err
	}
	var out []uploadState
	var errs []error
	for _, e := range entries {
		if sha, ok := strings.CutSuffix(e.Name(), ".state"); ok && validSHA(sha) {
			st, err := s.readUpload(sha)
			if err == nil {
				out = append(out, st)
			} else if !missing(err) {
				errs = append(errs, err)
			}
		}
	}
	return out, errors.Join(errs...)
}

func (s *Store) clearUpload(sha string) {
	_ = removeUpload(os.Remove, s.uploadPath(sha))
}

func (s *Store) savePrefix(next uploadState, _ int64, _ hash.Hash) error {
	return s.writeUpload(next)
}

func removeUpload(remove func(string) error, path string) error {
	// Remove the state first so a retry never sees a session whose bytes
	// have already been removed. Both files may already be absent.
	if err := remove(path + ".state"); err != nil && !missing(err) {
		return err
	}
	err := remove(path)
	if missing(err) {
		return nil
	}
	return err
}

// createUpload opens a session, or keeps the one already open for the same
// bytes (a client resuming after a lost reply).
func (s *Store) createUpload(ref contract.FileRef) error {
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
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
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
	info, err := f.Stat()
	if err != nil {
		return st, err
	}
	if info.Size() < st.Offset {
		return st, ErrIntegrity
	}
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
		// A lost final PATCH reply can expose even the complete offset
		// through HEAD before finishUpload publishes the blob.
		if err := s.local.savePrefix(next, st.Offset, h); err != nil {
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
		s.local.clearUpload(st.SHA256)
		return ErrIntegrity
	}
	ref := contract.FileRef{SHA256: st.SHA256, SizeBytes: st.Size}
	if err := s.place(context.Background(), ref, s.uploadPath(st.SHA256), false); err != nil {
		return err
	}
	os.Remove(s.statePath(st.SHA256))
	return nil
}

// expireUploads drops sessions that made no progress since before. An idle
// upload session expires; the client uploads the original again.
func (s *Store) expireUploads(before time.Time) {
	states, _ := s.uploads()
	for _, st := range states {
		_, release, ok := s.tryWriter(context.Background(), st.SHA256)
		if !ok {
			continue
		}
		path := s.statePath(st.SHA256)
		if info, err := os.Stat(path); err == nil && info.ModTime().Before(before) {
			s.local.clearUpload(st.SHA256)
		}
		release()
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
