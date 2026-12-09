package files

import (
	"bytes"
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
//
// The store has no size of its own: the disk floor is its only limit.
type Store struct {
	root         string
	legacy       string
	mount        string
	parentDevice uint64
	checkMount   func(*os.Root, bool) error
	durableSync  func(context.Context) error
	paused       func() bool
	cleanupMu    sync.Mutex
	cleaned      bool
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

// WithDurableSync supplies a server-side filesystem sync. A directory
// fsync on an SMB client is not a server metadata durability barrier.
func WithDurableSync(fn func(context.Context) error) StoreOption {
	return func(s *Store) { s.durableSync = fn }
}

// OpenStore opens (creating) the store at root. floor is the free space the
// volume keeps; 0 uses the volume's measured Floor.
func OpenStore(root string, floor uint64, opts ...StoreOption) (*Store, error) {
	s := &Store{root: root, floor: floor, writers: map[string]*writer{}, pressure: make(chan struct{}, 1)}
	for _, o := range opts {
		o(s)
	}
	s.checkMount = s.mounted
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
	return s, nil
}

func blobPath(root, sha string) string        { return filepath.Join(root, "blobs", sha[:2], sha) }
func uploadPath(root, sha string) string      { return filepath.Join(root, "uploads", sha) }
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
func openBlob(root *os.Root, sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	path := blobName(sha)
	gone, err := rootedExists(root, goneName(sha))
	if gone || err != nil {
		return nil, nil, gone, err
	}
	if pending, err := rootedExists(root, pendingName(sha)); pending || err != nil {
		return nil, nil, false, err
	}
	f, err := root.Open(path)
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
	if pending, err := rootedExists(root, pendingName(sha)); pending || err != nil {
		f.Close()
		return nil, nil, false, err
	}
	return f, info, false, nil
}

func (s *Store) find(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	var legacyExpired bool
	if s.legacy != "" {
		root, err := os.OpenRoot(s.legacy)
		if err != nil && !missing(err) {
			return nil, nil, false, err
		}
		if root != nil {
			f, info, gone, err := openBlob(root, sha, size)
			root.Close()
			if f != nil || err != nil {
				return f, info, false, err
			}
			legacyExpired = gone
		}
	}
	root, err := s.pin(false)
	if err != nil {
		return nil, nil, false, err
	}
	defer root.Close()
	f, info, gone, err := openBlob(root, sha, size)
	if s.mount != "" && err != nil {
		err = unavailable()
	}
	if f == nil && legacyExpired && err == nil {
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

func makeShard(root *os.Root, sha string) error {
	dir := filepath.Dir(blobName(sha))
	err := root.Mkdir(dir, 0o700)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return localfs.SyncInRoot(root, filepath.Dir(dir))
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
	if ok, err := s.present(ref.SHA256, ref.SizeBytes); err != nil || ok {
		return err
	}
	if s.mount != "" && s.durableSync == nil {
		return unavailable()
	}
	root, err := s.pin(true)
	if err != nil {
		return err
	}
	defer root.Close()
	release, err := s.reserve(root, uint64(ref.SizeBytes), "upload")
	if err != nil {
		return err
	}
	defer release()
	tmp, err := s.copyBlob(root, r, ref)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	return s.place(ctx, root, ref, tmp)
}

// Remove writes the tombstone before unlinking expired bytes. Legacy data
// remains fenced while the primary operation completes.
func (s *Store) Remove(ctx context.Context, ref contract.FileRef) error {
	if !validSHA(ref.SHA256) {
		return ErrIntegrity
	}
	if s.mount != "" && s.durableSync == nil {
		return unavailable()
	}
	root, err := s.pin(true)
	if err != nil {
		return err
	}
	defer root.Close()
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	if err := makeShard(root, ref.SHA256); err != nil {
		return err
	}
	var old string
	if s.legacy != "" {
		path := blobPath(s.legacy, ref.SHA256)
		if present, err := exists(path); err != nil {
			return err
		} else if present {
			if s.isPaused() {
				return unavailable()
			}
			if err := writeAtomic(path+".expired", nil); err != nil {
				return err
			}
			old = path
		}
	}
	if err := rootedWrite(root, goneName(ref.SHA256), nil); err != nil {
		return err
	}
	if err := s.flushTombstone(ctx, root, ref.SHA256); err != nil {
		return err
	}
	if old != "" {
		if s.isPaused() {
			return unavailable()
		}
		if err := unlink(old); err != nil {
			return err
		}
		if err := unlink(old + ".expired"); err != nil {
			return err
		}
	}
	if err := rootedUnlink(root, blobName(ref.SHA256)); err != nil {
		return err
	}
	return rootedUnlink(root, pendingName(ref.SHA256))
}

func (s *Store) place(ctx context.Context, root *os.Root, ref contract.FileRef, name string) error {
	fresh, err := s.placeLocked(ctx, root, ref, name)
	if err == nil && fresh && s.stored != nil {
		s.stored(ref)
	}
	return err
}

func (s *Store) placeLocked(ctx context.Context, root *os.Root, ref contract.FileRef, name string) (bool, error) {
	lock := s.placement(ref.SHA256)
	lock.Lock()
	defer lock.Unlock()
	pending, err := rootedExists(root, pendingName(ref.SHA256))
	if err != nil {
		return false, err
	}
	if !pending {
		f, _, _, err := openBlob(root, ref.SHA256, ref.SizeBytes)
		if err != nil {
			return false, err
		}
		if f != nil {
			f.Close()
			return false, rootedUnlink(root, name)
		}
	}
	present, err := rootedExists(root, name)
	if err != nil {
		return false, err
	}
	if s.mount != "" {
		if s.durableSync == nil {
			return false, unavailable()
		}
		if err := makeShard(root, ref.SHA256); err != nil {
			return false, err
		}
		if !pending {
			if err := rootedWrite(root, pendingName(ref.SHA256), nil); err != nil {
				return false, err
			}
		}
	}
	if present {
		if err := s.flush(ctx, root); err != nil {
			return false, err
		}
		if err := s.publish(root, ref.SHA256, name); err != nil {
			return false, err
		}
	}
	if s.mount != "" || !present {
		if err := s.confirmPublished(ctx, root, ref); err != nil {
			return false, err
		}
	}
	if err := rootedUnlink(root, goneName(ref.SHA256)); err != nil {
		return false, err
	}
	if s.mount != "" {
		if err := rootedUnlink(root, pendingName(ref.SHA256)); err != nil {
			return false, err
		}
		// Persist visibility too. Otherwise a reboot could restore the
		// tombstone or pending marker after the upload was acknowledged.
		if err := s.flush(ctx, root); err != nil {
			// Leave a retryable publication if the destination is reachable.
			return false, errors.Join(err, rootedWrite(root, pendingName(ref.SHA256), nil))
		}
	}
	return true, nil
}

func (s *Store) publish(root *os.Root, sha, name string) error {
	if err := makeShard(root, sha); err != nil {
		return err
	}
	return localfs.RenameInRoot(root, name, blobName(sha))
}

// ---- Capacity -------------------------------------------------------------

// admit refuses a write that would take the volume below its floor.
// Open uploads count for the bytes they have yet to write.
func (s *Store) admit(size uint64) (string, uint64, error) {
	root, err := s.pin(true)
	if err != nil {
		return "", 0, err
	}
	defer root.Close()
	s.admitMu.Lock()
	defer s.admitMu.Unlock()
	return s.admitLocked(root, size)
}

func (s *Store) admitLocked(root *os.Root, size uint64) (string, uint64, error) {
	reserved, err := s.reserved(root)
	if err != nil {
		return "", 0, err
	}
	reserved += min(s.inflight, ^uint64(0)-reserved)
	need := reserved + min(size, ^uint64(0)-reserved)
	dir, err := root.Open(".")
	if err != nil {
		return "", 0, err
	}
	defer dir.Close()
	free, total, id, err := localfs.HandleUsage(dir)
	if s.disk != nil {
		free, total, err = s.disk(s.root)
	}
	if err != nil {
		return "", 0, err
	}
	floor := s.floor
	if s.mount != "" {
		s.volume.Store(&id)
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
func (s *Store) reserve(root *os.Root, size uint64, stage string) (func(), error) {
	s.admitMu.Lock()
	remedy, bytes, err := s.admitLocked(root, size)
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
func (s *Store) reserved(root *os.Root) (uint64, error) {
	sessions, err := uploads(root)
	if err != nil {
		return 0, err
	}
	var n uint64
	for _, st := range sessions {
		n += min(uint64(st.Size-st.Offset), ^uint64(0)-n)
	}
	return n, nil
}

// ---- Uploads --------------------------------------------------------------

// uploadState is one tus session's durable progress. Offset bytes of the
// data file are synced and Sum records the SHA-256 state over that prefix.
// A resume validates the prefix before trusting the recorded state.
type uploadState struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
	Offset int64  `json:"offset"`
	Sum    []byte `json:"sum,omitempty"`
}

func readUpload(root *os.Root, sha string) (uploadState, error) {
	data, err := root.ReadFile(stateName(sha))
	if err != nil {
		return uploadState{}, err
	}
	var st uploadState
	if err := json.Unmarshal(data, &st); err != nil || st.SHA256 != sha || st.Offset < 0 || st.Offset > st.Size {
		return uploadState{}, errors.New("upload state is unreadable")
	}
	return st, nil
}

func writeUpload(root *os.Root, st uploadState) error {
	data, _ := json.Marshal(st)
	return rootedWrite(root, stateName(st.SHA256), data)
}

func uploads(root *os.Root) ([]uploadState, error) {
	entries, err := rootedDir(root, "uploads")
	if err != nil {
		return nil, err
	}
	var out []uploadState
	for _, e := range entries {
		if sha, ok := strings.CutSuffix(e.Name(), ".state"); ok && validSHA(sha) {
			st, err := readUpload(root, sha)
			switch {
			case missing(err): // the writer or expiry already retired it
			case err != nil:
				return nil, err
			default:
				out = append(out, st)
			}
		}
	}
	return out, nil
}

func clearUpload(root *os.Root, sha string) {
	root.Remove(stateName(sha))
	root.Remove(uploadName(sha))
}

// createUpload keeps an existing session or creates an empty one on the
// pinned destination. The admission reservation spans state publication.
func (s *Store) createUpload(ctx context.Context, root *os.Root, ref contract.FileRef) error {
	if s.mount != "" && s.durableSync == nil {
		return unavailable()
	}
	if err := s.moveUpload(ctx, root, ref.SHA256); err != nil {
		return err
	}
	if st, err := readUpload(root, ref.SHA256); err == nil {
		if st.Size != ref.SizeBytes {
			return errUploadConflict
		}
		return nil
	} else if !missing(err) {
		return err
	}
	release, err := s.reserve(root, uint64(ref.SizeBytes), "upload")
	if err != nil {
		return err
	}
	defer release()
	f, err := root.OpenFile(uploadName(ref.SHA256), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := writeUpload(root, uploadState{SHA256: ref.SHA256, Size: ref.SizeBytes}); err != nil {
		return err
	}
	return s.flush(ctx, root)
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
func (s *Store) appendUpload(ctx context.Context, root *os.Root, st uploadState, body io.Reader) (uploadState, error) {
	f, err := root.OpenFile(uploadName(st.SHA256), os.O_RDWR, 0)
	if missing(err) {
		return s.resetUpload(ctx, root, st)
	}
	if err != nil {
		return st, err
	}
	defer f.Close()
	h, err := verifiedPrefix(ctx, f, st)
	if errors.Is(err, ErrIntegrity) {
		// The acknowledged state refers to bytes the filesystem no longer
		// has. Keep the bytes, reset the advertised offset and let tus
		// retransmit from the original rather than padding with zeroes.
		return s.resetUpload(ctx, root, st)
	}
	if err != nil {
		return st, err
	}
	if err := f.Truncate(st.Offset); err != nil {
		return st, err
	}
	if _, err := f.Seek(st.Offset, io.SeekStart); err != nil {
		return st, err
	}
	save := func(offset int64) error {
		if err := f.Sync(); err != nil {
			return err
		}
		sum, _ := h.(encoding.BinaryMarshaler).MarshalBinary()
		next := st
		next.Offset, next.Sum = offset, sum
		if err := writeUpload(root, next); err != nil {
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
	err = save(offset)
	return st, err
}

// verifiedPrefix reads the recorded bytes, never padding a short file.
func verifiedPrefix(ctx context.Context, f *os.File, st uploadState) (hash.Hash, error) {
	h := sha256.New()
	if st.Offset == 0 {
		return h, nil
	}
	if _, err := io.CopyN(h, contextReader{ctx, f}, st.Offset); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, ErrIntegrity
		}
		return nil, err
	}
	sum, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err == nil && !bytes.Equal(sum, st.Sum) {
		err = ErrIntegrity
	}
	return h, err
}

func (s *Store) resetUpload(ctx context.Context, root *os.Root, st uploadState) (uploadState, error) {
	reset := uploadState{SHA256: st.SHA256, Size: st.Size}
	f, err := root.OpenFile(uploadName(st.SHA256), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return st, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return st, err
	}
	if err := writeUpload(root, reset); err != nil {
		return st, err
	}
	if err := s.flush(ctx, root); err != nil {
		return st, err
	}
	return reset, errUploadConflict
}

// finishUpload verifies a complete session and places its bytes. A digest
// mismatch discards the session: those bytes can never become the blob.
func (s *Store) finishUpload(ctx context.Context, root *os.Root, st uploadState) error {
	h := sha256.New()
	if len(st.Sum) > 0 {
		if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(st.Sum); err != nil {
			return err
		}
	}
	if hex.EncodeToString(h.Sum(nil)) != st.SHA256 {
		clearUpload(root, st.SHA256)
		return ErrIntegrity
	}
	ref := contract.FileRef{SHA256: st.SHA256, SizeBytes: st.Size}
	if err := s.place(ctx, root, ref, uploadName(st.SHA256)); err != nil {
		if missing(err) || errors.Is(err, ErrIntegrity) {
			_, err = s.resetUpload(ctx, root, st)
		}
		return err
	}
	root.Remove(stateName(st.SHA256))
	return nil
}

// expireUploads drops sessions that made no progress since before. An idle
// upload session expires; the client uploads the original again.
func (s *Store) expireUploads(before time.Time) error {
	expire := func(root *os.Root) error {
		sessions, err := uploads(root)
		if err != nil {
			return err
		}
		var errs []error
		for _, st := range sessions {
			_, release, ok := s.tryWriter(context.Background(), st.SHA256)
			if !ok {
				continue
			}
			info, err := root.Stat(stateName(st.SHA256))
			if err != nil && !missing(err) {
				errs = append(errs, err)
			}
			if err == nil && info.ModTime().Before(before) {
				if err := rootedUnlink(root, stateName(st.SHA256)); err != nil {
					errs = append(errs, err)
				} else {
					errs = append(errs, rootedUnlink(root, uploadName(st.SHA256)))
				}
			}
			release()
		}
		return errors.Join(errs...)
	}
	var errs []error
	root, err := s.pin(true)
	if err == nil {
		defer root.Close()
		err = expire(root)
	}
	errs = append(errs, err)
	if s.legacy != "" && !s.isPaused() {
		old, err := os.OpenRoot(s.legacy)
		if err == nil {
			defer old.Close()
			err = expire(old)
		}
		if !missing(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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
