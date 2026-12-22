package files

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Sweep is one retention pass over the queue's store (MY-47). The queue
// condemns, in one transaction, every file no live or retained job,
// checkpoint or extension holds that was stored before the cutoff; this pass
// then removes their bytes outside any lock. A submit that names a condemned
// file is refused as retryable by the queue, and the client uploads again.
// Upload sessions idle since the cutoff expire too. retention 0 keeps
// everything.
func Sweep(ctx context.Context, q contract.Queue, b contract.Blobs, retention time.Duration, clock contract.Clock) error {
	if retention <= 0 {
		return nil
	}
	cutoff := clock.Now().Add(-retention)
	if s, ok := b.(*Store); ok {
		s.expireUploads(cutoff)
	}
	if ordered, ok := q.(interface {
		ExpireFiles(context.Context, time.Time) error
	}); ok {
		return ordered.ExpireFiles(ctx, cutoff)
	}
	local, ok := q.(contract.FileSweep)
	if !ok {
		return errors.New("queue has no retention driver")
	}
	refs, err := local.CondemnFiles(ctx, cutoff)
	if err != nil {
		return err
	}
	var errs []error
	removed := refs[:0]
	var bytes int64
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := b.Remove(ctx, ref); err != nil {
			errs = append(errs, err)
			continue
		}
		removed = append(removed, ref)
		bytes += ref.SizeBytes
	}
	if len(removed) > 0 {
		log.Printf("queue: file retention removed %d expired blobs (%d content bytes)", len(removed), bytes)
	}
	if len(refs) > 0 {
		errs = append(errs, local.FinishFileSweep(context.WithoutCancel(ctx), removed))
	}
	return errors.Join(errs...)
}

// Mirror copies accepted checkpoints from the queue's store to a NAS root,
// as mycelium-checkpoint-mirror/JOB/generation-N/... with checkpoint.json (the accepted
// FileCheckpoint) written last. The NAS is never required: the store stays
// the authority, and the mirror is a second copy for recovery.
//
// A NAS operation can block in the kernel for as long as the mount hangs,
// and nothing can interrupt it. So the mirror runs alone in its own loop,
// holds no lock any other work takes while it waits on the NAS, and says
// in status when it stops making progress or keeps failing.
type Mirror struct {
	b          contract.Blobs
	root       string
	mount      string
	clock      contract.Clock
	budget     *NASCopyBudget
	floor      uint64
	space      *nasSpace
	checkMount func(*os.Root, string, string) error
	disk       func(*os.Root) (uint64, uint64, error) // nil without a space guard
	allocation func(*os.Root) (uint64, error)

	pass        sync.Mutex  // one pass at a time; held across NAS I/O
	checkpoints os.FileInfo // identity under which done and repair were observed
	done        map[string]int64
	repair      map[string]mirrorRepair
	lookup      func(context.Context, string) (contract.Job, error) // the running queue's job read
	swept       time.Time                                           // when leftover folders were last checked

	mu        sync.Mutex           // the health below; never held across NAS I/O
	running   bool                 // a pass is under way
	progress  time.Time            // the running pass started, or last read a byte
	failures  map[string]time.Time // outstanding failures by job or infrastructure operation
	floorHold contract.Alert       // latest space sample during a floor hold
}

type mirrorRepair struct {
	generation int64
	files      map[string]mirrorVerifiedFile
}

type mirrorVerifiedFile struct {
	ref     contract.FileRef
	info    os.FileInfo
	corrupt bool
}

// mirrorFolder is named for Mycelium so NAS rules that match a folder name
// at any depth, such as a recycle-bin exclusion, touch nothing else.
const mirrorFolder = "mycelium-checkpoint-mirror"

// mirrorSweepEvery spaces reads of finished jobs the view no longer lists.
// Their records outlive their files by days, so an hour loses nothing.
const mirrorSweepEvery = time.Hour

// mirrorStuckAfter is how long a pass may move no byte before status calls
// the mirror stuck. A LAN NAS that moves nothing for a minute is hung, not
// slow, and a false alarm costs only a status line.
const mirrorStuckAfter = time.Minute

// mirrorRetry spaces passes after a failed one. The mirror is a recovery
// copy beside the authoritative store, so a minute's delay loses nothing,
// and each retry costs one walk of the accepted checkpoints.
const mirrorRetry = time.Minute

// checkpointReader expands a compact queue view's checkpoint on demand.
type checkpointReader interface {
	CheckpointForMirror(context.Context, string, int64) (*contract.FileCheckpoint, error)
}

// NewMirror mirrors into nasRoot.
func NewMirror(b contract.Blobs, nasRoot string, clock contract.Clock, budget *NASCopyBudget) *Mirror {
	return &Mirror{
		b: b, root: nasRoot, clock: clock, budget: budget, space: new(nasSpace),
		done: make(map[string]int64), repair: make(map[string]mirrorRepair),
		failures: make(map[string]time.Time),
	}
}

// GuardMirror shares space admission with a mirror on the cold mount.
// Call before starting either driver.
func (c *ColdTier) GuardMirror(m *Mirror) {
	m.mount, m.floor, m.space = c.mount, c.floor, &c.space
	m.checkMount, m.disk = checkVolume, coldUsage
	m.allocation = coldAllocation
}

// Keep the verified ancestor open across the entire pass, including when
// the configured mirror directory is missing and must be created there.
func (m *Mirror) openDestination() (*os.Root, string, error) {
	parent := existing(m.root)
	relative, err := filepath.Rel(parent, filepath.Join(m.root, mirrorFolder))
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return nil, "", err
	}
	if m.checkMount != nil {
		if err := m.checkMount(root, parent, m.mount); err != nil {
			root.Close()
			return nil, "", err
		}
	}
	return root, relative, nil
}

// Run mirrors at start, after each committed job change, and mirrorRetry
// after a failed pass, until ctx ends. A failure is logged and shown in
// status (Alerts); it never ends the loop. While a pass is blocked on the
// NAS, job changes wait in the queue's event log and are mirrored by the
// next pass: no second NAS write is started while one hangs.
//
// A busy queue refuses reads it serves moments later, so a refused view is
// retried like a failed pass instead of ending the queue.
func (m *Mirror) Run(ctx context.Context, q contract.Queue) error {
	reader, _ := q.(checkpointReader)
	m.lookup = q.Job
	for ctx.Err() == nil {
		err := m.watch(ctx, q, reader)
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("queue: checkpoint mirror: %v", err)
		m.recordFailure(mirrorWatch, err)
		select {
		case <-ctx.Done():
			return nil
		case <-m.clock.After(mirrorRetry):
		}
	}
	return nil
}

// A fresh view supplies both the work to reconcile and the event cursor
// after an interrupted subscription. Subscribe before starting any NAS I/O.
func (m *Mirror) watch(ctx context.Context, q contract.Queue, reader checkpointReader) error {
	v, err := q.View(ctx)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	events, err := q.Events(ctx, v.Seq)
	if err != nil {
		cancel()
		return err
	}
	// A member subscription can still hold a read slot after cancellation.
	// Join it before the queue closes its store or we start another watch.
	defer func() {
		cancel()
		for range events.Events {
		}
	}()
	m.recordFailure(mirrorWatch, nil)
	fresh := true
	for {
		var retry <-chan time.Time
		var hold *nasFloorError
		changed := false
		checkChanges := func() bool {
			for {
				select {
				case e, ok := <-events.Events:
					if !ok {
						return true // let the subscription loop report the closure
					}
					if e.Kind == "job" {
						changed = true
						return true
					}
				default:
					return false
				}
			}
		}
		if !fresh {
			retry = m.clock.After(mirrorRetry)
		} else if err := m.passView(ctx, v, reader, checkChanges); err != nil && ctx.Err() == nil {
			log.Printf("queue: checkpoint mirror: %v", err)
			errors.As(err, &hold)
			retry = m.clock.After(mirrorRetry)
		}
		for !changed {
			select {
			case <-ctx.Done():
				return nil
			case <-retry:
				changed = true
			case e, ok := <-events.Events:
				if !ok {
					if ctx.Err() != nil {
						return nil
					}
					if err := events.Err(); err != nil {
						return err
					}
					return errors.New("checkpoint event stream ended")
				}
				changed = (hold == nil || !hold.atFloor()) && e.Kind == "job"
			}
		}
		for drained := false; !drained; { // one pass for a burst of changes
			select {
			case _, ok := <-events.Events:
				drained = !ok
			default:
				drained = true
			}
		}
		next, err := q.View(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if fresh = err == nil; fresh {
			v = next
			m.recordFailure(mirrorWatch, nil)
		} else {
			m.recordFailure(mirrorWatch, err)
			log.Printf("queue: checkpoint mirror: %v", err)
		}
	}
}

// Alerts is the mirror's health at now, for the queue's status: stuck when
// a pass has moved nothing for mirrorStuckAfter, failing while passes fail.
func (m *Mirror) Alerts(now time.Time) []contract.Alert {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []contract.Alert
	if m.running && now.Sub(m.progress) >= mirrorStuckAfter {
		out = append(out, contract.Alert{Code: contract.AlertCheckpointMirrorStuck, Owner: contract.OwnerOperator, Since: m.progress,
			Text: "the NAS checkpoint mirror has moved nothing since " + m.progress.UTC().Format(time.RFC3339) +
				"; the queue's own copy serves every resume, and the mirror retries once the NAS answers"})
	}
	if m.floorHold.VolumeFloor != nil {
		out = append(out, m.floorHold)
	}
	var since time.Time
	for _, first := range m.failures {
		if since.IsZero() || first.Before(since) {
			since = first
		}
	}
	if len(m.failures) != 0 {
		out = append(out, contract.Alert{Code: contract.AlertCheckpointMirrorFailing, Owner: contract.OwnerOperator, Since: since,
			Text: "Checkpoint mirroring is failing; the queue's own copy serves every resume, and the mirror retries every minute"})
	}
	return out
}

// Infrastructure keys cannot collide with job IDs.
const (
	mirrorWatch = "/queue"
	mirrorRoot  = "/destination"
)

func (m *Mirror) recordFailure(item string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err == nil {
		delete(m.failures, item)
	} else if _, known := m.failures[item]; !known {
		m.failures[item] = m.clock.Now()
	}
}

func (m *Mirror) moved() {
	m.mu.Lock()
	m.progress = m.clock.Now()
	m.mu.Unlock()
}

// Pass mirrors every newer accepted checkpoint in v, and removes the
// folder of a job whose retained files expired. It reads the store and
// writes the NAS, so it runs beside the queue, never under its lock.
func (m *Mirror) Pass(ctx context.Context, v contract.View) error {
	return m.passView(ctx, v, nil, nil)
}

func (m *Mirror) passView(ctx context.Context, v contract.View, reader checkpointReader, changed func() bool) error {
	m.pass.Lock()
	defer m.pass.Unlock()
	m.mu.Lock()
	m.running, m.progress = true, m.clock.Now()
	m.mu.Unlock()
	hold, err := m.passLocked(ctx, v, reader, changed)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.running = false
	if hold != nil {
		since := m.floorHold.Since
		if since.IsZero() {
			since = m.clock.Now()
		}
		var detail strings.Builder
		fmt.Fprintf(&detail, "Checkpoint mirroring is waiting for NAS space. %s. %d jobs held, requiring %d bytes.",
			hold.Error(), hold.space.HeldCount, hold.space.RequiredBytes)
		for _, job := range hold.space.HeldJobs {
			fmt.Fprintf(&detail, " Job %s needs %d bytes.", job.Job, job.RequiredBytes)
		}
		m.floorHold = contract.Alert{Code: contract.AlertCheckpointMirrorHeldByFloor, Owner: contract.OwnerOperator,
			Since: since, Text: detail.String(), VolumeFloor: &hold.space}
		return errors.Join(hold, err)
	}
	m.floorHold = contract.Alert{}
	return err
}

func (m *Mirror) passLocked(ctx context.Context, v contract.View, reader checkpointReader, changed func() bool) (*nasFloorError, error) {
	root, checkpoints, err := m.openDestination()
	if err != nil {
		m.checkpoints = nil
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	defer root.Close()
	if err := root.MkdirAll(checkpoints, 0o755); err != nil {
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	destination, err := root.OpenRoot(checkpoints)
	if err != nil {
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	defer destination.Close()
	root, checkpoints = destination, "."
	// All instances targeting this directory must own the same lock
	// before inspecting, unlinking, or publishing its contents.
	lock, err := root.OpenFile(filepath.Join(checkpoints, ".mirror.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	info, err := root.Stat(checkpoints)
	if err != nil && !missing(err) {
		m.checkpoints = nil
		m.recordFailure(mirrorRoot, err)
		return nil, err
	}
	m.recordFailure(mirrorRoot, nil)
	if info == nil || m.checkpoints == nil || !os.SameFile(info, m.checkpoints) {
		clear(m.done)
		clear(m.repair)
	}
	m.checkpoints = info

	type pendingMirror struct {
		id, dir       string
		cp, published contract.FileCheckpoint
		queued        time.Time
	}
	now := m.clock.Now()
	var pending, publishedChecks []pendingMirror
	var failures []error
	// Reclaim expired mirrors and abandoned writes before admitting any
	// new copies. Keep the previous publication until its successor lands.
	for _, j := range v.Jobs {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(append(failures, err)...)
		}
		if !cleanName(j.ID) || strings.Contains(j.ID, "/") {
			continue
		}
		dir := filepath.Join(checkpoints, j.ID)
		if j.State.Terminal() && j.FilesExpired {
			err := root.RemoveAll(dir)
			failures = append(failures, err)
			m.recordFailure(j.ID, err)
			delete(m.done, j.ID)
			delete(m.repair, j.ID)
			continue
		}
		cp := j.ResumeFiles
		if cp == nil {
			delete(m.repair, j.ID)
			continue
		}
		if cp.Generation <= m.done[j.ID] {
			_, err := root.Stat(filepath.Join(dir, "checkpoint.json"))
			if !missing(err) {
				failures = append(failures, err)
				m.recordFailure(j.ID, err)
				continue
			}
			delete(m.done, j.ID)
			delete(m.repair, j.ID)
		}
		published, err := prepareMirror(root, dir, cp.Generation)
		if err != nil {
			failures = append(failures, err)
			m.recordFailure(j.ID, err)
			continue
		}
		if cp.Generation >= published.Generation {
			m.mu.Lock()
			failedAt := m.failures[j.ID]
			m.mu.Unlock()
			queued := j.Queued
			if queued.IsZero() {
				queued = failedAt
				if queued.IsZero() {
					queued = now
				}
			}
			item := pendingMirror{j.ID, dir, *cp, published, queued}
			if cp.Generation == published.Generation && failedAt.IsZero() {
				publishedChecks = append(publishedChecks, item)
			} else {
				pending = append(pending, item)
			}
		}
	}
	if m.lookup != nil && (m.swept.IsZero() || now.Sub(m.swept) >= mirrorSweepEvery) {
		if err := m.sweepLeftovers(ctx, root, v); err != nil {
			failures = append(failures, err)
		} else {
			m.swept = now
		}
	}
	var hold *nasFloorError
	var heldJobs []contract.CheckpointMirrorHold
	var heldCount, required uint64
	const sampleSize = 3
	// New copies and known repairs go before routine rechecks. Within
	// that group, established work keeps its place during turnover.
	slices.SortStableFunc(pending, func(a, b pendingMirror) int { return a.queued.Compare(b.queued) })
	for i, item := range slices.Concat(pending, publishedChecks) {
		// Finish one recheck per pass even under continuous arrivals.
		if i > len(pending) && changed != nil && changed() {
			break
		}
		if err := ctx.Err(); err != nil {
			failures = append(failures, err)
			break
		}
		cp := &item.cp
		if reader != nil && cp.Files == nil {
			cp, err = reader.CheckpointForMirror(ctx, item.id, cp.Generation)
			if err != nil {
				failures = append(failures, err)
				if ctx.Err() == nil {
					m.recordFailure(item.id, err)
				}
				continue
			}
			if cp == nil {
				continue
			}
		}
		err := m.mirror(ctx, root, item.dir, item.id, *cp, item.published)
		m.moved()
		if refused, ok := err.(*nasFloorError); ok {
			heldCount++
			required += min(^uint64(0)-required, refused.required)
			if len(heldJobs) < sampleSize {
				heldJobs = append(heldJobs, contract.CheckpointMirrorHold{Job: item.id, RequiredBytes: refused.required})
			}
			if hold == nil || refused.atFloor() {
				hold = refused
			}
			if refused.atFloor() {
				break
			}
			continue
		}
		if ctx.Err() == nil {
			m.recordFailure(item.id, err)
		}
		failures = append(failures, err)
	}
	if hold != nil {
		hold.space.HeldJobs = heldJobs
		hold.space.HeldCount, hold.space.RequiredBytes = heldCount, required
	}
	return hold, errors.Join(failures...)
}

// sweepLeftovers removes the folders of jobs that left the view because
// their files expired. Only a job's own record proves that: a folder whose
// record is unknown stays, so a new or restored queue never deletes the
// copies it may need for recovery.
func (m *Mirror) sweepLeftovers(ctx context.Context, root *os.Root, v contract.View) error {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	listed := make(map[string]bool, len(v.Jobs))
	for _, j := range v.Jobs {
		listed[j.ID] = true
	}
	var errs []error
	for _, e := range entries {
		id := e.Name()
		if !e.IsDir() || listed[id] {
			continue
		}
		j, err := m.lookup(ctx, id)
		var refused *contract.APIError
		if errors.As(err, &refused) && refused.Code == contract.CodeJobUnknown {
			continue
		}
		if err == nil && j.ID == id && j.State.Terminal() && j.FilesExpired {
			err = root.RemoveAll(id)
			m.moved()
			delete(m.done, id)
			delete(m.repair, id)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func prepareMirror(root *os.Root, dir string, generation int64) (published contract.FileCheckpoint, err error) {
	data, err := root.ReadFile(filepath.Join(dir, "checkpoint.json"))
	if err == nil {
		if json.Unmarshal(data, &published) != nil || published.Generation <= 0 {
			// Until we replace an unreadable marker, protect any old copy
			// it might have pointed to.
			return contract.FileCheckpoint{}, nil
		}
	} else if !missing(err) {
		return published, err
	}
	if published.Generation > generation {
		return published, nil
	}
	return published, pruneMirror(root, dir, generation, published)
}

func pruneMirror(root *os.Root, dir string, generation int64, published contract.FileCheckpoint) error {
	entries, err := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	protected := make(map[string]bool)
	for name := range published.Files {
		first, _, _ := strings.Cut(name, "/")
		protected[first] = true
	}
	for _, e := range entries {
		name := filepath.Join(dir, e.Name())
		if protected[e.Name()] {
			continue
		}
		if !e.IsDir() && legacyMirrorTemp(e.Name()) {
			// Marker temporaries live here. Payload temporaries live in the
			// generation directory and are removed along with it.
			if err := root.Remove(name); err != nil && !missing(err) {
				return err
			}
		} else if n, ok := generationNumber(e.Name()); e.IsDir() && ok && n <= generation && n != published.Generation {
			if err := root.RemoveAll(name); err != nil {
				return err
			}
		}
	}
	return nil
}

func legacyMirrorTemp(name string) bool {
	body, ok := strings.CutPrefix(name, ".myce-")
	digits, suffix := strings.CutSuffix(body, ".tmp")
	if !ok || !suffix || len(digits) != 16 {
		return false
	}
	var decoded [8]byte
	_, err := hex.Decode(decoded[:], []byte(digits))
	return err == nil
}

func (m *Mirror) mirror(ctx context.Context, root *os.Root, dir, job string, cp, published contract.FileCheckpoint) error {
	matching := cp.Generation == published.Generation && maps.Equal(published.Files, cp.Files)

	if matching {
		for name, ref := range cp.Files {
			if !cleanName(name) {
				return ErrIntegrity
			}
			if info, err := root.Stat(filepath.Join(dir, filepath.FromSlash(name))); err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
				matching = false
				break
			}
		}
	}
	if !matching {
		if err := m.copyGeneration(ctx, root, dir, job, cp); err != nil {
			return err
		}
	}
	if err := pruneMirror(root, dir, cp.Generation, cp); err != nil {
		return err
	}
	m.done[job] = cp.Generation
	delete(m.repair, job)
	return nil
}

// Reserve the checkpoint as a unit so a held generation leaves its share
// of the headroom available to other jobs. Count only files we must write,
// plus the replacement marker, while the published generation stays intact.
func (m *Mirror) copyGeneration(ctx context.Context, root *os.Root, dir, job string, cp contract.FileCheckpoint) (err error) {
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	unit := uint64(1)
	if m.allocation != nil {
		unit, err = m.allocation(root)
		if err != nil {
			return err
		}
		if unit == 0 {
			return errors.New("checkpoint mirror volume has no allocation unit")
		}
	}
	size := mirrorAllocation(uint64(len(data)), unit)
	repair := m.repair[job]
	if repair.generation != cp.Generation {
		repair = mirrorRepair{generation: cp.Generation, files: make(map[string]mirrorVerifiedFile)}
		m.repair[job] = repair
	}
	var copies []string
	for name, ref := range cp.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !cleanName(name) || !validRef(ref) {
			return ErrIntegrity
		}
		dest := filepath.Join(dir, filepath.FromSlash(name))
		checked := m.verifyMirrorFile(ctx, root, dest, ref, repair.files[name])
		if checked.info == nil {
			delete(repair.files, name)
		} else {
			repair.files[name] = checked
			if !checked.corrupt {
				continue
			}
		}
		size += min(^uint64(0)-size, mirrorAllocation(uint64(ref.SizeBytes), unit))
		copies = append(copies, name)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.disk != nil {
		release, err := m.space.reserve(size, m.floor, func() (uint64, uint64, error) { return m.disk(root) })
		if err != nil {
			return err
		}
		defer release()
	}
	// Give the next job back any space this attempt consumed. Keep the
	// reservation until cleanup ends, even on cancellation.
	var attempted []string
	defer func() {
		if err != nil {
			err = errors.Join(err, discardUnpublishedGeneration(root, dir, cp.Generation, attempted))
		}
	}()
	for _, name := range copies {
		if err := ctx.Err(); err != nil {
			return err
		}
		dest := filepath.Join(dir, filepath.FromSlash(name))
		attempted = append(attempted, dest)
		if err := m.copyMirrorFile(ctx, root, dest, cp.Files[name]); err != nil {
			return err
		}
		delete(repair.files, name)
	}
	return writeMirrorFile(root, filepath.Join(dir, "checkpoint.json"), true, func(tmp *os.File) error {
		_, err := tmp.Write(data)
		return err
	})
}

func mirrorAllocation(bytes, unit uint64) uint64 {
	remainder := bytes % unit
	if remainder != 0 {
		bytes += min(^uint64(0)-bytes, unit-remainder)
	}
	return bytes
}

func discardUnpublishedGeneration(root *os.Root, dir string, generation int64, attempted []string) error {
	data, err := root.ReadFile(filepath.Join(dir, "checkpoint.json"))
	if err == nil {
		var published contract.FileCheckpoint
		// A marker rename may have succeeded even if syncing its directory
		// failed. Keep a verified publication. When the marker is
		// unreadable, keep its existing payloads and discard just the
		// destinations this attempt may have changed.
		if json.Unmarshal(data, &published) != nil || published.Generation <= 0 {
			var errs []error
			for _, dest := range attempted {
				if err := root.Remove(dest); err != nil && !missing(err) {
					errs = append(errs, err)
				}
			}
			return errors.Join(errs...)
		}
		if published.Generation >= generation {
			return nil
		}
	} else if !missing(err) {
		return err
	}
	name := contract.CheckpointGenerationDir + strconv.FormatInt(generation, 10)
	return root.RemoveAll(filepath.Join(dir, name))
}

func (m *Mirror) verifyMirrorFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef, verified mirrorVerifiedFile) mirrorVerifiedFile {
	info, err := root.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return mirrorVerifiedFile{}
	}
	if verified.ref == ref && verified.info != nil && os.SameFile(info, verified.info) && info.ModTime().Equal(verified.info.ModTime()) {
		return verified
	}
	f, err := root.Open(path)
	if err != nil {
		return mirrorVerifiedFile{}
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		f.Close()
		return mirrorVerifiedFile{}
	}
	found, err := hashContent(progressReader{m.budget.reader(ctx, f), m.moved})
	if closeErr := f.Close(); err != nil || closeErr != nil {
		return mirrorVerifiedFile{}
	}
	return mirrorVerifiedFile{ref: ref, info: opened, corrupt: found != ref}
}

func (m *Mirror) copyMirrorFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef) error {
	r, err := m.b.Open(ctx, ref)
	if err != nil {
		return err
	}
	err = writeMirrorFile(root, path, false, func(tmp *os.File) error {
		return writeVerified(progressReader{m.budget.reader(ctx, r), m.moved}, tmp, ref)
	})
	return errors.Join(err, r.Close())
}

// The temporary file, publication, and directory sync use the same held
// destination directory. Detaching the share cannot redirect any of them.
func writeMirrorFile(root *os.Root, path string, durable bool, write func(*os.File) error) error {
	dir := filepath.Dir(path)
	if err := root.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	parent, err := root.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	name := ".myce-" + randomName() + ".tmp"
	tmp, err := parent.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer parent.Remove(name)
	err = write(tmp)
	if err == nil && durable {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := parent.Rename(name, filepath.Base(path)); err != nil {
		return err
	}
	if durable {
		return syncDirectory(parent, ".")
	}
	return nil
}

// progressReader marks progress on every read: io.Copy reads only after
// its last write returned, so a hung NAS write stops the marks.
type progressReader struct {
	r     io.Reader
	moved func()
}

func (p progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.moved()
	return n, err
}
