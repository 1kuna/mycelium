package files

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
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
// The store shares its volume with other queue data.
type Store struct {
	root       string
	cold       *ColdTier
	placements [256]sync.Mutex
	states     [256]sync.Mutex // state-file commits and reads, never upload bodies
	publishing sync.Map        // per-digest publication, local acceptance and hot expiry
	unsynced   sync.Map        // hot names whose directory sync reported an error
	floor      uint64          // 0 = the volume's measured Floor
	stored     func(contract.FileRef) error
	result     func(contract.AttemptRef, contract.WorkerSession) bool
	liveFile   func(string) bool
	needLocal  func(string) bool
	refused    func(stage, remedy string, bytes uint64)
	reuseFiles func(context.Context, []contract.FileRef, func(context.Context, contract.FileRef) (bool, error)) ([]contract.FileRef, error)
	reused     func(context.Context, contract.FileRef) (bool, error)
	disk       func(string) (free, total uint64, err error)
	need       atomic.Uint64 // most recent attainable admission demand
	pressure   chan struct{}
	peerToken  string // what holders answer to that report no key of their own
	index      *index
	damaged    sync.Map                         // file key → damage: files here to be read, or that couldn't be; an upload replaces them
	reading    sync.Map                         // file key → true: those being read
	readers    [2]sync.Mutex                    // one small and one large file at a time
	surviving  atomic.Bool                      // RequireSecondCopies
	mayStay    func(owners map[string]int) bool // Visits; nil at the queue's home
	whose      func(sha, scope string) (map[string]int, error)
	errands    *errands
	imageMu    sync.Mutex // environment image records, never their archives

	mu       sync.Mutex // the upload writer table
	writers  map[string]*writer
	admitMu  sync.Mutex // serialize reservations and bounded upload writes
	inflight uint64     // temporary writes reserved during admission
}

// StoreOption configures OpenStore.
type StoreOption func(*Store)

// WithDiskUsage supplies a volume probe for a simulated disk.
func WithDiskUsage(usage func(string) (free, total uint64, err error)) StoreOption {
	return func(s *Store) { s.disk = usage }
}

// WithPeerToken reads from holders that report no key: workers older than
// PeerEndpoint.Key, which answer to the fleet token. It goes, with every
// other use of an empty key, once no such worker is left.
func WithPeerToken(token string) StoreOption { return func(s *Store) { s.peerToken = token } }

// OnStored records durable bytes before the upload is acknowledged. It
// runs outside the placement lock and serializes with expiry of that digest.
func OnStored(fn func(contract.FileRef) error) StoreOption { return func(st *Store) { st.stored = fn } }

// AllowResultUpload enables input headroom and checks whether a worker
// session currently owns the exited attempt named by a result upload.
func AllowResultUpload(fn func(contract.AttemptRef, contract.WorkerSession) bool) StoreOption {
	return func(s *Store) { s.result = fn }
}

// KeepLiveFiles reports files the queue needs locally until a job releases them.
func KeepLiveFiles(needed func(string) bool) StoreOption {
	return func(s *Store) { s.liveFile = needed }
}

// RequireLocalUpload marks missing parts an older checkpoint publisher will resend.
func RequireLocalUpload(needed func(string) bool) StoreOption {
	return func(s *Store) { s.needLocal = needed }
}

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

// OnReuseFiles renews retention in one decision for a batch of existing files.
func OnReuseFiles(fn func(context.Context, []contract.FileRef, func(context.Context, contract.FileRef) (bool, error)) ([]contract.FileRef, error)) StoreOption {
	return func(s *Store) { s.reuseFiles = fn }
}

// OpenStore opens (creating) the store at root. floor is the free space the
// volume keeps; 0 uses the volume's measured Floor.
func OpenStore(root string, floor uint64, opts ...StoreOption) (*Store, error) {
	s := &Store{root: root, floor: floor, disk: usage, writers: map[string]*writer{}, pressure: make(chan struct{}, 1), index: newIndex()}
	s.errands, s.index.doubt = s.index.asks, s.doubt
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
	s.reclaimUploadLeftovers()
	return s, nil
}

// reclaimUploadLeftovers runs before the store accepts writers. A payload
// without a committed state has no resumable offset, and a staging file
// was never published. Complete session pairs remain available to clients.
func (s *Store) reclaimUploadLeftovers() {
	dir := filepath.Join(s.root, "uploads")
	entries, err := os.ReadDir(dir)
	if err != nil {
		log.Printf("queue: scan interrupted upload staging: %v", err)
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() {
			continue
		}
		switch {
		case strings.HasPrefix(name, ".myce-") && strings.HasSuffix(name, ".tmp"):
		case validSHA(name):
			if _, err := os.Stat(s.statePath(name)); !missing(err) {
				continue
			}
		default:
			continue
		}
		if err := unlink(filepath.Join(dir, name)); err != nil {
			log.Printf("queue: reclaim interrupted upload staging: %v", err)
		}
	}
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
	if f != nil || gone || err != nil {
		return f, info, gone, err
	}
	return s.findCold(sha, size)
}

func (s *Store) findCold(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	if s.cold == nil {
		return nil, nil, false, nil
	}
	f, info, err := s.cold.find(sha, size)
	// A local publication or expiry may have landed during a share read.
	if local, stat, expired, localErr := s.openLocal(sha, size); local != nil || expired || localErr != nil {
		if f != nil {
			f.Close()
		}
		return local, stat, expired, localErr
	}
	return f, info, false, err
}

func (s *Store) openLocal(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	return s.openStored(sha, size)
}

func (s *Store) openStored(sha string, size int64) (*os.File, os.FileInfo, bool, error) {
	if s.bad(sha) {
		return nil, nil, false, nil
	}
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
	f, _, gone, err := s.find(ref.SHA256, ref.SizeBytes)
	doubtful := !s.canReuse(ref.SHA256)
	if f != nil {
		closeErr := f.Close()
		if !doubtful || closeErr != nil {
			return !doubtful, closeErr
		}
	}
	if !gone {
		// The store handed this file to the machines that keep it. A cold
		// tier that lacks the bytes says nothing about them.
		present, known := s.index.elsewhere(ref.SHA256, ref.SizeBytes)
		if present {
			return true, nil
		} else if doubtful {
			return false, damagedFile()
		} else if known && err == nil {
			return false, unavailable()
		}
	}
	return false, err
}

func (s *Store) Expired(ctx context.Context, ref contract.FileRef) (bool, error) {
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
func (s *Store) Open(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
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
	return s.putVerified(ctx, r, ref, uploadBlob)
}

// Only a new upload registers the file and may supersede expiry.
type publication int

const (
	uploadBlob publication = iota
	returnBlob
)

func (s *Store) putVerified(ctx context.Context, r io.Reader, ref contract.FileRef, mode publication) error {
	release, err := s.reserve(uint64(ref.SizeBytes), false)
	if err != nil {
		return err
	}
	defer release()
	tmp := filepath.Join(s.root, "tmp", randomName())
	defer os.Remove(tmp)
	if err := copyVerifiedFile(r, tmp, ref); err != nil {
		return err
	}
	return s.place(ctx, ref, tmp, mode)
}

// HoldLocal checks local bytes and excludes reclamation until the queue
// records the checkpoint. Missing parts are returned for the worker to upload.
func (s *Store) HoldLocal(ctx context.Context, owners map[string]int, refs []contract.FileRef) (func(), []contract.FileRef, error) {
	if s.mayStay != nil && !s.mayStay(owners) {
		return nil, nil, checkpointStaysHome()
	}
	slices.SortFunc(refs, func(a, b contract.FileRef) int { return strings.Compare(a.SHA256, b.SHA256) })
	releases := make([]func(), 0, len(refs))
	release := func() {
		for _, unlock := range releases {
			unlock()
		}
	}
	var absent []contract.FileRef
	for i, ref := range refs {
		if !validRef(ref) || i > 0 && refs[i-1].SHA256 == ref.SHA256 && refs[i-1] != ref {
			release()
			return nil, nil, ErrIntegrity
		}
		if i > 0 && refs[i-1] == ref {
			continue
		}
		if s.mayStay != nil && s.whose != nil {
			previous, err := s.whose(ref.SHA256, "")
			if err != nil {
				release()
				return nil, nil, err
			}
			if !s.mayStay(previous) {
				release()
				return nil, nil, checkpointStaysHome()
			}
		}
		unlock, err := s.lockPublication(ctx, ref.SHA256)
		if err != nil {
			release()
			return nil, nil, err
		}
		releases = append(releases, unlock)
		if found, err := s.presentLocal(ref.SHA256, ref.SizeBytes); err != nil {
			release()
			return nil, nil, err
		} else if !found {
			absent = append(absent, ref)
		}
	}
	if len(absent) != 0 {
		release()
		return nil, absent, nil
	}
	return release, nil, nil
}

func checkpointStaysHome() error {
	return &contract.APIError{Status: http.StatusInsufficientStorage, Code: contract.CodeFileStaysHome,
		Message: "this checkpoint needs a local copy at a queue allowed to keep its files"}
}

// locallyHeld runs under the placement lock, which orders the final unlink
// against the local check in HoldLocal. After the publication lock is
// released, the live job owns the hold.
func (s *Store) locallyHeld(sha string, visiting bool) bool {
	_, publishing := s.publishing.Load(sha)
	return publishing || !visiting && s.liveFile != nil && s.liveFile(sha)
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
	// What came of it so far goes too, unless it is being sent right now.
	if _, release, busy := s.tryWriter(context.Background(), ref.SHA256, false); busy == nil {
		s.clearUpload(ref.SHA256)
		release()
	}
	return s.removeStored(ref.SHA256)
}

func (s *Store) removeStored(sha string) error {
	if err := unlink(s.blobPath(sha)); err != nil {
		return err
	}
	s.unsynced.Delete(s.blobPath(sha))
	s.damaged.Delete(sha)
	s.index.removed(sha, false)
	if s.cold != nil {
		s.cold.copies.hotGone(sha)
	}
	return nil
}

// canReuse says whether a known copy can stand in for an upload. Senders
// with the bytes can repair a copy that is still in doubt.
func (s *Store) canReuse(sha string) bool {
	doubt, _ := s.doubted(sha)
	return !doubt
}

// presentLocal reports whether an upload of a file can be skipped.
func (s *Store) presentLocal(sha string, size int64) (bool, error) {
	if f, _, _, _ := s.openLocal(sha, size); f != nil {
		return s.canReuse(sha), f.Close()
	}
	return false, nil
}

// place publishes verified local bytes, then commits their index entry
// before acknowledgement.
func (s *Store) place(ctx context.Context, ref contract.FileRef, path string, mode publication) error {
	release, err := s.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	defer release()
	if err := s.placeLocked(ref, path, mode); err != nil {
		return err
	}
	if s.stored != nil && mode == uploadBlob {
		return s.stored(ref)
	}
	return nil
}

func (s *Store) placeLocked(ref contract.FileRef, path string, mode publication) error {
	sha := ref.SHA256
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	if mode != uploadBlob {
		if gone, err := exists(s.gonePath(sha)); gone || err != nil {
			return err
		}
	}
	if err := s.install(ref, path); err != nil {
		return err
	}
	s.damaged.Delete(sha)
	s.counts(blobFile(ref))
	return nil
}

func (s *Store) install(ref contract.FileRef, path string) error {
	sha := ref.SHA256
	if _, doubt := s.damaged.Load(sha); !doubt {
		if f, _, _, _ := openBlob(s.root, sha, ref.SizeBytes); f != nil {
			f.Close()
			if err := s.syncHotName(s.blobPath(sha)); err != nil {
				return err
			}
			return unlink(path)
		}
	}
	if err := s.makeShard(sha); err != nil {
		return err
	}
	s.unsynced.Store(s.blobPath(sha), true)
	if err := localfs.RenameDurable(path, s.blobPath(sha)); err != nil {
		// A crash after rename can leave the completed session without its
		// upload file, while an expiry marker still hides the destination.
		// Discard unusable progress so the sender can open a fresh session.
		if missing(err) && path == s.uploadPath(sha) {
			if present, statErr := exists(path); !present && statErr == nil {
				s.clearUpload(sha)
				return errUploadMissing
			}
		}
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
func (s *Store) admit(size uint64, input bool) (string, uint64, error) {
	s.admitMu.Lock()
	defer s.admitMu.Unlock()
	return s.admitLocked(size, input)
}

func (s *Store) admitLocked(size uint64, input bool) (string, uint64, error) {
	pending, err := s.reserved()
	if err != nil {
		return "", 0, err
	}
	reserved := pending + min(s.inflight, ^uint64(0)-pending)
	need := reserved + min(size, ^uint64(0)-reserved)
	return s.checkRoom(size, need, input)
}

// checkRoom measures required bytes against the volume. Call with admitMu held.
func (s *Store) checkRoom(size, need uint64, input bool) (string, uint64, error) {
	free, total, err := s.disk(s.root)
	if err != nil {
		return "", 0, err
	}
	floor := s.floor
	if floor == 0 {
		floor = Floor(total)
	}
	line, label := floor, "the disk floor"
	if input && s.result != nil && cleanLine(total) > floor {
		line, label = cleanLine(total), "the disk cleanup target"
	}
	above := free - min(free, line)
	if free >= line && above >= need {
		if want := s.need.Load(); free >= floor && want <= free-floor {
			s.need.Store(0)
		}
		return "", 0, nil
	}
	ceiling := total - min(line, total)
	refusal := &contract.APIError{Status: http.StatusInsufficientStorage, Code: contract.CodeFileStoreCapacity,
		Message: "the file store needs " + sizeText(need) + " and has " + sizeText(above) + " above " + label}
	switch {
	case size > total-min(floor, total):
		return "Reduce the input or output size to fit above the file-store floor", 0, refusal
	case size > ceiling:
		return "Reduce the input size to fit above " + label, 0, refusal
	case need > ceiling:
		return "Wait for active uploads to release their reservations", 0, refusal
	}
	// Reclaim measures demand above the hard floor for both kinds of upload.
	demand := line - floor + need
	if demand > s.need.Load() {
		s.need.Store(demand)
		select {
		case s.pressure <- struct{}{}:
		default:
		}
	}
	return "free", line + need - free, refusal
}

func (s *Store) admitRequest(size uint64, stage string) error {
	remedy, bytes, err := s.admit(size, stage == "preflight")
	if s.refused != nil && remedy != "" {
		s.refused(stage, remedy, bytes)
	}
	return err
}

// reserve counts unpublished writes against the same volume as tus.
func (s *Store) reserve(size uint64, input bool) (func(), error) {
	s.admitMu.Lock()
	remedy, bytes, err := s.admitLocked(size, input)
	if err == nil {
		s.inflight += size
	}
	s.admitMu.Unlock()
	if s.refused != nil && remedy != "" {
		s.refused("upload", remedy, bytes)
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
	var st uploadState
	if err := json.Unmarshal(data, &st); err != nil || st.SHA256 != sha || st.Offset < 0 || st.Offset > st.Size {
		return uploadState{}, errors.New("upload state is unreadable")
	}
	return st, nil
}

func (s *Store) writeUpload(st uploadState) error {
	lock := &s.states[shardNumber(st.SHA256)]
	lock.Lock()
	defer lock.Unlock()
	path := s.statePath(st.SHA256)
	data, _ := json.Marshal(st)
	if err := writeAtomic(path, data); err != nil {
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
	// Remove the state first so a retry never sees a session whose bytes
	// have already been removed. Both files may already be absent.
	if err := os.Remove(s.statePath(sha)); err == nil || missing(err) {
		_ = os.Remove(s.uploadPath(sha))
	}
}

type uploadKind uint8

const (
	uploadOrdinary uploadKind = iota
	uploadInput
	uploadResult
)

// createUpload opens a session, or keeps the one already open for the same
// bytes (a client resuming after a lost reply).
func (s *Store) createUpload(ref contract.FileRef, kind func() uploadKind) (uploadState, error) {
	if st, err := s.readUpload(ref.SHA256); err == nil {
		if st.Size != ref.SizeBytes {
			return uploadState{}, errUploadConflict
		}
		if st.Size != 0 {
			return st, nil
		}
		if present, err := exists(s.uploadPath(ref.SHA256)); present || err != nil {
			return st, err
		}
		// POST finishes empty uploads. If the rename already moved the
		// payload, restart the session while still holding its writer lock.
		s.clearUpload(ref.SHA256)
	} else if !missing(err) {
		return uploadState{}, err
	}
	release, err := s.reserve(uint64(ref.SizeBytes), kind() == uploadInput)
	if err != nil {
		return uploadState{}, err
	}
	defer release()
	f, err := os.OpenFile(s.uploadPath(ref.SHA256), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return uploadState{}, err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return uploadState{}, err
	}
	st := uploadState{SHA256: ref.SHA256, Size: ref.SizeBytes}
	return st, s.writeUpload(st)
}

var (
	errUploadConflict    = errors.New("upload conflicts with an open session")
	errUploadInterrupted = errors.New("upload request interrupted")
	errUploadMissing     = errors.New("upload session not found")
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
			written, err := s.writeUploadChunk(f, buf[:n])
			h.Write(buf[:written])
			offset += int64(written)
			if err != nil {
				if offset > st.Offset {
					err = errors.Join(err, save(offset))
				}
				return st, err
			}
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

// A session already paid for its reservation. Check physical room for this
// chunk only so admitted uploads can make progress when free space shrinks.
func (s *Store) writeUploadChunk(f *os.File, buf []byte) (int, error) {
	s.admitMu.Lock()
	size := uint64(len(buf))
	remedy, bytes, err := s.checkRoom(size, size, false)
	if err == nil {
		n, err := f.Write(buf)
		s.admitMu.Unlock()
		return n, err
	}
	s.admitMu.Unlock()
	if s.refused != nil && remedy != "" {
		s.refused("upload", remedy, bytes)
	}
	return 0, err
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
	if err := s.place(context.Background(), ref, s.uploadPath(st.SHA256), uploadBlob); err != nil {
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
		_, release, busy := s.tryWriter(context.Background(), st.SHA256, false)
		if busy != nil {
			continue
		}
		path := s.statePath(st.SHA256)
		if info, err := os.Stat(path); err == nil && info.ModTime().Before(before) {
			s.clearUpload(st.SHA256)
		}
		release()
	}
}

// ---- Writers ----------------------------------------------------------------

// Only one request can change a session. Cooperative senders share that
// writer until it finishes or stalls. Other senders retain tus takeover.
type writer struct {
	join   bool
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *Store) tryWriter(ctx context.Context, sha string, join bool) (context.Context, func(), *writer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if active := s.writers[sha]; active != nil {
		return nil, nil, active
	}
	wctx, cancel := context.WithCancel(ctx)
	w := &writer{join: join, cancel: cancel, done: make(chan struct{})}
	s.writers[sha] = w
	return wctx, func() {
		cancel()
		s.mu.Lock()
		delete(s.writers, sha)
		s.mu.Unlock()
		close(w.done)
	}, nil
}

func (s *Store) acquire(ctx context.Context, sha string, join bool) (context.Context, func(), error) {
	for {
		wctx, release, w := s.tryWriter(ctx, sha, join)
		if w == nil {
			return wctx, release, nil
		}
		if !join || !w.join {
			w.cancel()
		}
		select {
		case <-w.done:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}
