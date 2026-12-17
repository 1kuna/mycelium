package files

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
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
// as checkpoints/JOB/generation-N/... with checkpoint.json (the accepted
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
	checkMount func(*os.Root, string, string) error
	disk       func(*os.Root) (uint64, uint64, error) // nil without a space guard

	pass        sync.Mutex  // one pass at a time; held across NAS I/O
	checkpoints os.FileInfo // identity under which done and repair were observed
	done        map[string]int64
	repair      map[string]mirrorRepair

	mu        sync.Mutex     // the health below; never held across NAS I/O
	running   bool           // a pass is under way
	progress  time.Time      // the running pass started, or last read a byte
	failing   time.Time      // the first pass of the current failing run; zero once a pass succeeds
	floorHold contract.Alert // latest space sample during a floor hold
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
	return &Mirror{b: b, root: nasRoot, clock: clock, budget: budget, done: map[string]int64{}, repair: map[string]mirrorRepair{}}
}

// GuardVolume applies the cold-tier floor to a mirror on the same mount.
// Call before starting the mirror.
func (m *Mirror) GuardVolume(mount string, floor uint64) {
	m.mount, m.floor = mount, floor
	m.checkMount, m.disk = checkVolume, coldUsage
}

// Keep the verified ancestor open across the entire pass, including when
// the configured mirror directory is missing and must be created there.
func (m *Mirror) openDestination() (*os.Root, string, error) {
	parent := existing(m.root)
	relative, err := filepath.Rel(parent, filepath.Join(m.root, "checkpoints"))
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

type mirrorErrors struct {
	hold     *nasFloorError
	failures []error
}

func (e *mirrorErrors) record(err error) {
	switch err := err.(type) {
	case nil:
	case *nasFloorError:
		if e.hold == nil || err.atFloor() {
			e.hold = err
		}
	case interface{ Unwrap() []error }:
		for _, item := range err.Unwrap() {
			e.record(item)
		}
	default:
		e.failures = append(e.failures, err)
	}
}

func (e mirrorErrors) err() error {
	if e.hold == nil {
		return errors.Join(e.failures...)
	}
	return errors.Join(e.hold, errors.Join(e.failures...))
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
	for ctx.Err() == nil {
		err := m.watch(ctx, q, reader)
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("queue: checkpoint mirror: %v", err)
		m.mu.Lock()
		if m.failing.IsZero() {
			m.failing = m.clock.Now()
		}
		m.mu.Unlock()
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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	v, err := q.View(ctx)
	if err != nil {
		return err
	}
	events, err := q.Events(ctx, v.Seq)
	if err != nil {
		return err
	}
	fresh := true
	for {
		var retry <-chan time.Time
		var hold *nasFloorError
		if !fresh {
			retry = m.clock.After(mirrorRetry)
		} else if err := m.passView(ctx, v, reader); err != nil && ctx.Err() == nil {
			log.Printf("queue: checkpoint mirror: %v", err)
			errors.As(err, &hold)
			retry = m.clock.After(mirrorRetry)
		}
		for changed := false; !changed; {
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
		} else {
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
	if !m.failing.IsZero() {
		out = append(out, contract.Alert{Code: contract.AlertCheckpointMirrorFailing, Owner: contract.OwnerOperator, Since: m.failing,
			Text: "Checkpoint mirroring is failing; the queue's own copy serves every resume, and the mirror retries every minute"})
	}
	return out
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
	return m.passView(ctx, v, nil)
}

func (m *Mirror) passView(ctx context.Context, v contract.View, reader checkpointReader) error {
	m.pass.Lock()
	defer m.pass.Unlock()
	m.mu.Lock()
	m.running, m.progress = true, m.clock.Now()
	m.mu.Unlock()
	result := m.passLocked(ctx, v, reader)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.running = false
	if hold := result.hold; hold != nil {
		since := m.floorHold.Since
		if since.IsZero() {
			since = m.clock.Now()
		}
		m.floorHold = contract.Alert{Code: contract.AlertCheckpointMirrorHeldByFloor, Owner: contract.OwnerOperator,
			Since: since, Text: "Checkpoint mirroring is waiting for NAS space. " + hold.Error() + ".", VolumeFloor: &hold.space}
	} else {
		m.floorHold = contract.Alert{}
	}
	if len(result.failures) == 0 {
		m.failing = time.Time{}
	} else if m.failing.IsZero() && ctx.Err() == nil {
		m.failing = m.clock.Now()
	}
	return result.err()
}

func (m *Mirror) passLocked(ctx context.Context, v contract.View, reader checkpointReader) (result mirrorErrors) {
	root, checkpoints, err := m.openDestination()
	if err != nil {
		m.checkpoints = nil
		result.record(err)
		return result
	}
	defer root.Close()
	info, err := root.Stat(checkpoints)
	if err != nil && !missing(err) {
		m.checkpoints = nil
		result.record(err)
		return result
	}
	if info == nil || m.checkpoints == nil || !os.SameFile(info, m.checkpoints) {
		clear(m.done)
		clear(m.repair)
	}
	m.checkpoints = info
	for _, j := range v.Jobs {
		if ctx.Err() != nil {
			result.record(ctx.Err())
			return result
		}
		dir := filepath.Join(checkpoints, j.ID)
		if !cleanName(j.ID) || strings.Contains(j.ID, "/") {
			continue
		}
		if j.State.Terminal() && j.FilesExpired {
			result.record(root.RemoveAll(dir))
			delete(m.done, j.ID)
			delete(m.repair, j.ID)
			continue
		}
		if result.hold != nil && result.hold.atFloor() {
			continue // keep processing expiry, which can release space
		}
		cp := j.ResumeFiles
		if cp == nil || cp.Generation <= m.done[j.ID] {
			delete(m.repair, j.ID)
			continue
		}
		if reader != nil && cp.Files == nil {
			var err error
			cp, err = reader.CheckpointForMirror(ctx, j.ID, cp.Generation)
			if err != nil {
				result.record(err)
				continue
			}
			if cp == nil {
				continue
			}
		}
		result.record(m.mirror(ctx, root, dir, j.ID, *cp))
		m.moved()
	}
	return result
}

func (m *Mirror) mirror(ctx context.Context, root *os.Root, dir, job string, cp contract.FileCheckpoint) error {
	marker := filepath.Join(dir, "checkpoint.json")
	var matching bool
	if m.done[job] == 0 {
		var prior contract.FileCheckpoint
		if data, err := root.ReadFile(marker); err == nil && json.Unmarshal(data, &prior) == nil {
			if cp.Generation < prior.Generation {
				return nil
			}
			matching = cp.Generation == prior.Generation && maps.Equal(prior.Files, cp.Files)
		}
	}
	if matching {
		for name, ref := range cp.Files {
			if !cleanName(name) {
				return ErrIntegrity
			}
			if info, err := root.Stat(filepath.Join(dir, filepath.FromSlash(name))); err != nil || info.Size() != ref.SizeBytes {
				matching = false
				break
			}
		}
	}
	if !matching {
		repair := m.repair[job]
		if repair.generation != cp.Generation || repair.files == nil {
			repair = mirrorRepair{generation: cp.Generation, files: make(map[string]mirrorVerifiedFile)}
			m.repair[job] = repair
		}
		var errs []error
		for name, ref := range cp.Files {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !cleanName(name) {
				return ErrIntegrity
			}
			dest := filepath.Join(dir, filepath.FromSlash(name))
			result, err := m.repairFile(ctx, root, dest, ref, repair.files[name])
			if result.info == nil {
				delete(repair.files, name)
			} else {
				repair.files[name] = result
			}
			if err != nil {
				errs = append(errs, err)
				var hold *nasFloorError
				if errors.As(err, &hold) && hold.atFloor() {
					break
				}
			}
		}
		if err := errors.Join(errs...); err != nil {
			return err
		}
		data, _ := json.Marshal(cp)
		if m.disk != nil {
			release, err := m.budget.reserve(uint64(len(data)), m.floor, func() (uint64, uint64, error) { return m.disk(root) })
			if err != nil {
				return err
			}
			defer release()
		}
		if err := writeMirrorFile(root, marker, true, func(tmp *os.File) error {
			_, err := tmp.Write(data)
			return err
		}); err != nil {
			return err
		}
	}
	m.done[job] = cp.Generation
	delete(m.repair, job)
	keep := contract.CheckpointGenerationDir + strconv.FormatInt(cp.Generation, 10)
	entries, _ := fs.ReadDir(root.FS(), filepath.ToSlash(dir))
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), contract.CheckpointGenerationDir) && e.Name() != keep {
			root.RemoveAll(filepath.Join(dir, e.Name()))
		}
	}
	return nil
}

func (m *Mirror) repairFile(ctx context.Context, root *os.Root, path string, ref contract.FileRef, verified mirrorVerifiedFile) (mirrorVerifiedFile, error) {
	// A retry can reuse either hash verdict for the same inode. A corrupt
	// copy still requires repair as soon as the source becomes available.
	var checked mirrorVerifiedFile
	info, err := root.Stat(path)
	if err == nil && info.Mode().IsRegular() && info.Size() == ref.SizeBytes {
		if verified.ref == ref && verified.info != nil && os.SameFile(info, verified.info) && info.ModTime().Equal(verified.info.ModTime()) {
			if !verified.corrupt {
				return verified, nil
			}
			checked = verified
		} else if f, err := root.Open(path); err == nil {
			opened, statErr := f.Stat()
			if statErr == nil && os.SameFile(info, opened) {
				found, err := hashContent(progressReader{m.budget.reader(ctx, f), m.moved})
				closeErr := f.Close()
				if err == nil && closeErr == nil {
					checked = mirrorVerifiedFile{ref: ref, info: opened, corrupt: found != ref}
					if !checked.corrupt {
						return checked, nil
					}
				}
			} else {
				f.Close()
			}
		}
	}
	if m.disk != nil {
		release, err := m.budget.reserve(uint64(ref.SizeBytes), m.floor, func() (uint64, uint64, error) { return m.disk(root) })
		if err != nil {
			return checked, err
		}
		defer release()
	}
	r, err := m.b.Open(ctx, ref)
	if err != nil {
		return checked, err
	}
	err = writeMirrorFile(root, path, false, func(tmp *os.File) error {
		return writeVerified(progressReader{m.budget.reader(ctx, r), m.moved}, tmp, ref)
	})
	if err = errors.Join(err, r.Close()); err != nil {
		return checked, err
	}
	current, err := root.Stat(path)
	return mirrorVerifiedFile{ref: ref, info: current}, err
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
