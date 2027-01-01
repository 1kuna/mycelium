package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/internal/startup"
	"mycelium/v7/localfs"
)

// record is the worker's custody file for one attempt, written when the
// start directive arrives and kept until the attempt is cleaned. It is what
// a restarted worker adopts from (spec §4.4 step 5).
type record struct {
	Pin                  *contract.LaunchVersion   `json:"pin,omitempty"`
	Ref                  contract.AttemptRef       `json:"ref"`
	Session              string                    `json:"session"` // the worker session the queue holds it under
	Launch               contract.Launch           `json:"launch"`
	LaunchProofSHA256    string                    `json:"launch_proof_sha256,omitempty"`
	Dirs                 contract.AttemptDirs      `json:"dirs"`
	Granted              time.Time                 `json:"granted"`
	Custody              *contract.Custody         `json:"custody,omitempty"` // set once the command started
	ShieldsWheelCache    bool                      `json:"shields_wheel_cache,omitempty"`
	PrivateInstallerLogs bool                      `json:"private_installer_logs,omitempty"`
	StartedAt            time.Time                 `json:"started_at,omitempty"`
	Setup                time.Duration             `json:"setup"`
	Staging              time.Duration             `json:"staging"`
	Staged               uint64                    `json:"staged_bytes"`
	SetupPhases          contract.SetupPhases      `json:"setup_phases,omitzero"`
	DiskBase             uint64                    `json:"disk_base,omitempty"`   // in the attempt's folders when its command started
	Released             bool                      `json:"released,omitempty"`    // exact exit proof waiting for acknowledgement
	Preserved            bool                      `json:"preserved,omitempty"`   // keep the attempt folder during release
	DeleteTree           bool                      `json:"delete_tree,omitempty"` // release alone does not authorize removal
	PrivateData          bool                      `json:"private_data,omitempty"`
	EnvironmentView      *contract.EnvironmentView `json:"environment_view,omitempty"`
	EnvironmentHolds     []string                  `json:"environment_holds,omitzero"` // nil when local holds are unknown
	PublicEnvironment    string                    `json:"public_environment,omitempty"`
	RetainedImages       []string                  `json:"retained_images,omitempty"`
	ImageViews           []string                  `json:"image_views,omitempty"`
	SharedModels         []string                  `json:"shared_models,omitempty"`
	Deletion             *contract.DeletionReceipt `json:"deletion,omitempty"` // unset time means deletion is pending
	// LogBase is the log spool's length when the tree started: what came
	// before (environment preparation) is not in the supervisor's log.
	LogBase     int64                   `json:"log_base,omitempty"`
	Result      *contract.AttemptResult `json:"result,omitempty"`       // set once settled, before delivery
	ExitReceipt string                  `json:"exit_receipt,omitempty"` // runtime record to collect after journaling Result
	// Stopped is set at exit when Mycelium had stopped the tree. The runtime
	// keeps the exit but not why, and the result can wait on the queue past
	// this worker's end.
	Stopped *stopped `json:"stopped,omitempty"`
}

// stopped is what a stop makes of the attempt it ended.
type stopped struct {
	Kind    contract.StopCause          `json:"kind"`
	Outcome contract.Outcome            `json:"outcome"`
	Cause   *contract.Cause             `json:"cause"`
	Memory  *contract.MemoryStopReading `json:"memory,omitempty"`
}

func custodyDir(stateRoot string) string { return filepath.Join(stateRoot, "custody") }

const ledgerName = "ledger"

const CustodyLockName = "custody.lock"

func custodyLockPath(stateRoot string) string { return filepath.Join(stateRoot, CustodyLockName) }

// Only one worker may take a complete inventory or start from this ledger.
// The descriptor closes on exec; the successor inventories before check-in.
func lockCustody(stateRoot string) (*localfs.HeldLock, error) {
	if err := os.MkdirAll(custodyDir(stateRoot), 0o700); err != nil {
		return nil, err
	}
	return TakeCustody(stateRoot)
}

// TakeCustody excludes a worker from its existing state while it is removed.
func TakeCustody(stateRoot string) (*localfs.HeldLock, error) {
	f, err := os.OpenFile(custodyLockPath(stateRoot), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLockCurrent(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("worker: lock custody: %w", err)
	}
	return &localfs.HeldLock{File: f}, nil
}

func readLedger(dir string) (string, error) {
	id, err := os.ReadFile(filepath.Join(dir, ledgerName))
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if len(id) == 0 {
		return "", errors.New("worker: empty custody ledger identity")
	}
	return string(id), nil
}

// CheckStorageIdle refuses to move state a stopped worker still has to adopt.
func CheckStorageIdle(stateRoot string) error {
	entries, err := os.ReadDir(custodyDir(stateRoot))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, e := range entries {
		if e.Name() != ledgerName {
			return errors.New("the local worker still has attempt custody; switch On, then wait for Off")
		}
	}
	return nil
}

// AttemptTreesExited checks kernel-backed process custody on hosts without
// cgroups. A stopped worker can leave trees whose supervisor already exited.
func AttemptTreesExited(stateRoot string, runner interface{ Exited(contract.Custody) bool }) (bool, error) {
	records, err := readRecords(stateRoot)
	if err != nil {
		return false, err
	}
	for _, rec := range records {
		if rec.Custody != nil && !runner.Exited(*rec.Custody) ||
			!env.PreparationExited(qualificationRoot(rec.Dirs), runner) ||
			!env.PreparationExited(environmentViewsRoot(rec.Dirs), runner) ||
			environmentViewsIdle(runner, rec.Dirs.Root) != nil {
			return false, nil
		}
	}
	return true, nil
}

// HasCustodyLedger reports whether an install can keep its machine ID.
func HasCustodyLedger(stateRoot string) (bool, error) {
	if id, err := readLedger(custodyDir(stateRoot)); err != nil || id != "" {
		return id != "", err
	}
	if _, err := os.Stat(custodyLockPath(stateRoot)); errors.Is(err, fs.ErrNotExist) {
		// An older installation can have only a session file before its
		// first launch. A modern installation requires its ledger identity.
		if info, err := os.Stat(sessionPath(stateRoot)); err == nil {
			if info.Mode().IsRegular() && info.Size() > 0 {
				return true, nil
			}
		} else if !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	} else if err != nil {
		return false, err
	}
	entries, err := os.ReadDir(custodyDir(stateRoot))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".json") {
			return true, nil
		}
	}
	return false, err
}

// sessionPath holds the last session the queue accepted from this machine.
func sessionPath(stateRoot string) string { return filepath.Join(stateRoot, "session") }

func recordPath(stateRoot string, ref contract.AttemptRef) string {
	name, _ := attemptName(ref)
	return filepath.Join(custodyDir(stateRoot), name+".json")
}

// Job IDs are queue-made; anything that isn't a plain name never becomes a path.
var plainName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

func attemptName(ref contract.AttemptRef) (string, bool) {
	if !plainName.MatchString(ref.Job) || strings.Contains(ref.Job, "..") || ref.Attempt < 0 {
		return "", false
	}
	return ref.Job + "-" + strconv.Itoa(ref.Attempt), true
}

func attemptsDir(stateRoot string) string { return filepath.Join(stateRoot, "attempts") }

func attemptDirs(stateRoot, name string) contract.AttemptDirs {
	root := filepath.Join(attemptsDir(stateRoot), name)
	return contract.AttemptDirs{
		Root:       root,
		Work:       filepath.Join(root, "work"),
		Tmp:        filepath.Join(root, "tmp"),
		Checkpoint: filepath.Join(root, "checkpoint"),
		Scratch:    filepath.Join(root, "scratch"),
	}
}

// shortTemp is a job's temp folder by its short path. macOS empties /tmp,
// so each launch checks the link, and a job keeps the long path without it.
func (w *worker) shortTemp(tmp string) string {
	link, attempts := w.cfg.TempLink, attemptsDir(w.cfg.Node.StateRoot)
	rel, err := filepath.Rel(attempts, tmp)
	if link == "" || err != nil || !filepath.IsLocal(rel) {
		return tmp
	}
	if err := os.Symlink(attempts, link); err != nil {
		if target, err := os.Readlink(link); err != nil || target != attempts {
			return tmp
		}
	}
	return filepath.Join(link, rel)
}

func qualificationRoot(d contract.AttemptDirs) string {
	return filepath.Join(d.Scratch, "qualification")
}

func environmentViewsRoot(d contract.AttemptDirs) string {
	return filepath.Join(d.Scratch, "environment-views")
}

func (w *worker) prepareReplay(a *attempt) bool {
	if release := a.recoveredHold; release != nil {
		a.recoveredHold = nil
		defer release()
	}
	grant := w.privateReplayGrant(a)
	reset := func() error {
		if a.rec.PrivateData {
			// Keep the private installer journal until Prepare or end settles it.
			if err := removeAttemptTree(filepath.Join(a.dirs.Root, ".myce-volatile")); err != nil {
				return err
			}
			return removeAttemptTree(a.dirs.Work)
		}
		// The queue has some of the log, and what comes next follows it.
		return removeAllBut(a.dirs.Root, "log", contract.LogSentFile, contract.LogReclaimedFile, contract.LogGapsFile, contract.LogAheadFile, contract.LogApartFile)
	}
	return w.retryCustody(a, func() error {
		for _, root := range []string{qualificationRoot(a.dirs), environmentViewsRoot(a.dirs)} {
			if err := env.FinishRecoveredPreparation(w.ctx, root, w.cfg.Runner, grant); err != nil {
				return err
			}
		}
		if err := environmentViewsIdle(w.cfg.Runner, a.dirs.Root); err != nil {
			return err
		}
		if err := reset(); err != nil {
			return err
		}
		if a.rec.PrivateData {
			if err := os.RemoveAll(qualificationRoot(a.dirs)); err != nil {
				return err
			}
		}
		w.lockRecord(a)
		defer w.mu.Unlock()
		rec := a.rec
		rec.ImageViews = nil
		if err := w.writeRecordLocked(a, rec); err != nil {
			return err
		}
		a.rec.ImageViews = nil
		return nil
	})
}

func environmentViewsIdle(runner any, root string) error {
	if inspector, ok := runner.(interface{ OverlayViewsIdle(string) error }); ok {
		return inspector.OverlayViewsIdle(root)
	}
	return nil
}

func makeDirs(d contract.AttemptDirs) error {
	for _, dir := range []string{d.Root, d.Work, d.Tmp, d.Checkpoint, d.Scratch} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

// Serialize updates to one attempt before taking its snapshot. A blocked
// journal must leave the sampler and check-in loop free to inspect custody.
func (w *worker) lockRecord(a *attempt) {
	w.mu.Lock()
	for a.writing != nil {
		done := a.writing
		w.mu.Unlock()
		<-done
		w.mu.Lock()
	}
}

// Caller holds w.mu and owns the next write to a. Publish the change only
// if the same attempt and session still own the record after the sync.
func (w *worker) writeRecordLocked(a *attempt, rec record) error {
	session := a.rec.Session
	a.writing = make(chan struct{})
	w.mu.Unlock()
	err := w.writeRecord(rec)
	w.mu.Lock()
	close(a.writing)
	a.writing = nil
	if w.attempts[a.ref] != a || a.rec.Session != session {
		return errors.New("worker: attempt custody changed during journal update")
	}
	return err
}

func (w *worker) writeRecord(r record) error {
	if r.Pin != nil {
		l := r.Launch
		r.Launch = contract.Launch{Ref: l.Ref, NoRetainedData: l.NoRetainedData, PlannedOn: l.PlannedOn, StartBy: l.StartBy, Interruption: l.Interruption}
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err := replaceFile(recordPath(w.cfg.Node.StateRoot, r.Ref), data, w.syncFile); err != nil {
		return err
	}
	if r.Pin != nil && (r.Released || r.Deletion != nil) {
		path, ok := pinPath(w.cfg.Node.StateRoot, *r.Pin)
		if !ok || r.Pin.Ref != r.Ref {
			return errors.New("worker: mismatched launch pin at release")
		}
		return removePin(path)
	}
	return nil
}

func (w *worker) removeRecordLocked(ref contract.AttemptRef) error {
	if _, ok := attemptName(ref); !ok {
		return nil
	}
	path := recordPath(w.cfg.Node.StateRoot, ref)
	a := w.attempts[ref]
	var pin *contract.LaunchVersion
	if a != nil {
		pin = a.rec.Pin
	}
	w.mu.Unlock()
	err := os.Remove(path)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		err = localfs.SyncParent(path)
		if err == nil && pin != nil {
			if file, ok := pinPath(w.cfg.Node.StateRoot, *pin); ok {
				err = removePin(file)
			}
		}
	}
	w.mu.Lock()
	if w.attempts[ref] != a {
		return errors.New("worker: attempt custody changed during journal removal")
	}
	return err
}

func writeAtomic(path string, data []byte) error {
	return replaceFile(path, data, nil)
}

func replaceFile(path string, data []byte, syncFile func(*os.File) error) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil && syncFile != nil {
		err = syncFile(f)
	}
	if err = errors.Join(err, f.Close()); err == nil {
		if syncFile != nil {
			err = localfs.RenameDurable(tmp, path)
		} else {
			err = os.Rename(tmp, path)
		}
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

func readRecords(stateRoot string) ([]record, error) {
	dir := custodyDir(stateRoot)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []record
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var r record
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("custody record %s: %w", e.Name(), err)
		}
		name, ok := attemptName(r.Ref)
		if !ok || name+".json" != e.Name() || r.Dirs != attemptDirs(stateRoot, name) {
			return nil, fmt.Errorf("custody record %s names another attempt", e.Name())
		}
		if r.Pin != nil && !r.Released && r.Deletion == nil {
			if err := restorePin(stateRoot, &r); err != nil {
				return nil, fmt.Errorf("custody record %s: %w", e.Name(), err)
			}
		}
		out = append(out, r)
	}
	return out, nil
}

// recover adopts what a previous worker process left. A record with a
// settled result is delivered; a record with a live tree is adopted and
// reported with previous_session; a tree Adopt can't take is preserved.
// An attempt without launch evidence may replay its grant, staging or
// preparation under the same attempt, and is reported with previous_session
// like an adopted one (#2932). Nothing here kills a tree:
// one Adopt refuses is one this worker does not own. Records keep the
// session the queue holds them under until a check-in rebinds them, so a
// second restart before that still names it.
func (w *worker) recover(ctx context.Context, inventoryReady <-chan struct{}) error {
	var recs []record
	err := startup.Wait(ctx, "the records of earlier jobs", func() (err error) {
		if recs, err = readRecords(w.cfg.Node.StateRoot); err == nil && w.cfg.Cluster != "" {
			err = discardUnownedPins(w.cfg.Node.StateRoot, recs)
		}
		return err
	})
	if err != nil {
		return err
	}
	recovery, err := w.inspectRecovery(recs)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	resume := func(a *attempt) {
		if inventoryReady != nil {
			select {
			case <-inventoryReady:
			case <-ctx.Done():
				w.wg.Done()
				return
			}
		}
		w.life(a)
	}
	for _, prior := range recovery {
		rec, hold := prior.record, prior.hold
		if rec.Released {
			w.prevSession = rec.Session
			a := w.newAttempt(contract.Launch{Ref: rec.Ref}, rec)
			a.phase = contract.PhaseExited
			a.cleaning, a.settled = true, true
			w.attempts[rec.Ref] = a
			preserve := rec.Preserved || !rec.DeleteTree
			if preserve {
				// Legacy exact exit journals do not say whether private
				// data was accepted. Keep any bytes still present.
				if _, err := os.Lstat(rec.Dirs.Root); rec.Preserved || !errors.Is(err, fs.ErrNotExist) {
					if err := w.preserveAttempt(rec.Dirs.Root, "exit or result custody unconfirmed"); err != nil {
						log.Printf("worker: preserved %s; receipt: %v", rec.Dirs.Root, err)
					}
				}
				if w.cfg.Node.CacheRoot == "" {
					a.phase = contract.PhaseReleased
					continue
				}
				if _, err := os.Lstat(w.imageCopyRoot(rec.Dirs.Root)); errors.Is(err, fs.ErrNotExist) {
					a.phase = contract.PhaseReleased
					continue
				}
			}
			// Keep exact release in the ledger until the tree is gone, but
			// let the worker check in and adopt other attempts in the meantime.
			w.wg.Add(1)
			go func() {
				defer w.wg.Done()
				if w.retryCustody(a, func() error {
					if preserve {
						return w.releaseImageCopy(a.dirs.Root)
					}
					return w.removeReleasedTree(a.dirs.Root)
				}) {
					w.setPhase(a, contract.PhaseReleased)
				}
			}()
			continue
		}
		if rec.Deletion != nil {
			w.prevSession = rec.Session
			a := w.newAttempt(contract.Launch{Ref: rec.Ref}, rec)
			a.cleaning, a.settled = true, true
			// Until deletion verifies there is nothing to tell the queue.
			a.phase = contract.PhaseExited
			w.attempts[rec.Ref] = a
			w.wg.Add(1)
			go func() {
				defer w.wg.Done()
				w.finishDeletion(a)
			}()
			continue
		}
		if rec.Result == nil && !prior.started {
			w.prevSession = rec.Session
			a := w.newAttempt(rec.Launch, rec)
			a.replay, a.recoveredHold = true, hold
			w.attempts[rec.Ref] = a
			w.wg.Add(1)
			go resume(a)
			continue
		}
		var proc contract.Process
		var sp *spool
		if rec.Result == nil && len(prior.custodies) == 1 {
			if sp, err = openAttemptSpool(rec); err == nil {
				// The spool holds the tree's output up to where the last
				// worker stopped reading; the rest is in the supervisor's log.
				var logs io.Writer = sp
				if rec.Launch.Logs == "none" {
					logs = nil
				}
				if proc, err = w.cfg.Runner.Adopt(ctx, *rec.Custody, logs, sp.length()-rec.LogBase); err != nil {
					sp.close()
				}
			}
			if err != nil {
				log.Printf("worker: %v: not adopted: %v", rec.Ref, err)
				proc = nil
			}
		}
		if rec.Result == nil && proc == nil {
			if !rec.Launch.NoRetainedData {
				if err := w.preserveAttempt(rec.Dirs.Root, "tree could not be adopted; custody retained"); err != nil {
					log.Printf("worker: preserved %s; receipt: %v", rec.Dirs.Root, err)
				}
			}
			w.prevSession = rec.Session
			a := w.newAttempt(rec.Launch, rec)
			a.phase, a.recoveredHold = contract.PhaseRecovering, hold
			a.recoveryCustodies = prior.custodies
			w.attempts[rec.Ref] = a
			w.resumePromise(a, !rec.Launch.NoRetainedData) // its tree may still be writing
			w.wg.Go(func() { w.releaseRecoveredAttempt(a) })
			continue
		}
		w.prevSession = rec.Session
		a := w.newAttempt(rec.Launch, rec)
		if rec.Result != nil {
			a.mainAt = rec.Result.StartedAt
		}
		if a.spool = sp; sp == nil {
			w.mu.Unlock()
			err = startup.WaitAny(ctx, "the log of finished job "+rec.Ref.Job, func() (err error) {
				if err = os.MkdirAll(rec.Dirs.Root, 0o700); err == nil {
					a.spool, err = openAttemptSpool(rec)
				}
				return err
			})
			w.mu.Lock()
			if err != nil {
				return err
			}
		}
		if rec.Result != nil {
			a.phase = contract.PhaseExited
		} else {
			custody := proc.Custody()
			a.rec.Custody, a.proc, a.phase = &custody, proc, contract.PhaseRunning
			sp.setLogProcess(proc, rec.LogBase)
			log.Printf("worker: %v: adopted attempt custody (leader %d)", a.ref, custody.Leader)
			a.rankLocked(a.priority)
			w.resumePromise(a, false)
			a.reading.Ref = a.ref // pre-restart peaks are unavailable; this run cannot teach
			a.unsure = true       // backgroundRule sets its priority again, without this lock
			a.waitedBefore, err = waitedBefore(rec.Dirs)
			if err != nil {
				log.Printf("worker: %v: could not recover processor wait: %v", rec.Ref, err)
			}
			a.reading.Waited, a.waitedKept = a.waitedBefore, a.waitedBefore
			if rec.Launch.WallTime > 0 {
				a.wall = w.clock.After(rec.Launch.WallTime + a.waitedBefore - w.clock.Now().Sub(rec.StartedAt))
			}
		}
		// The record on disk already names this attempt; rewriting it only
		// refreshes it, so a full disk never keeps the worker from starting.
		w.mu.Unlock()
		err = w.writeRecord(a.rec)
		w.mu.Lock()
		if err != nil {
			log.Printf("worker: %v: custody record: %v", rec.Ref, err)
		}
		w.attempts[rec.Ref] = a
		if a.proc != nil {
			w.beginDeviceUse(a, false)
			if r, ok := a.previousStop(); ok {
				w.haltLocked(a, r)
			}
		}
		w.wg.Add(1)
		go func() {
			if hold != nil {
				defer hold()
			}
			resume(a)
		}()
	}
	return nil
}

// A loan is held on its donor. This record only owns the worker's local holds.
func localEnvironmentHolds(held []string, act contract.Activation) []string {
	if slices.Contains(held, "") {
		return nil
	}
	keys := append([]string{}, held...)
	if act.Lent {
		i := slices.Index(keys, act.Loan)
		if i < 0 {
			return nil
		}
		keys = slices.Delete(keys, i, i+1)
	}
	return keys
}

func retainedEnvironmentImages(rec record) []string {
	images := appendUnique(slices.Clone(rec.RetainedImages), rec.ImageViews)
	if rec.EnvironmentView != nil && rec.EnvironmentView.Method != "" && rec.PublicEnvironment != "" {
		images = append(images, rec.PublicEnvironment)
	}
	return images
}

// The receipt is an independent snapshot from the launch callback, before
// the runtime allows the job to run. Later custody updates never refresh it.
type environmentHoldReceipt struct {
	Custody contract.Custody `json:"custody"`
	Keys    []string         `json:"keys"`
	Images  []string         `json:"images"`
}

const environmentHoldReceiptName = ".myce-environment-holds.json"

func writeEnvironmentHoldReceipt(rec record) error {
	data, err := json.Marshal(environmentHoldReceipt{*rec.Custody, rec.EnvironmentHolds, retainedEnvironmentImages(rec)})
	if err != nil {
		return err
	}
	return localfs.WriteDurable(filepath.Join(rec.Dirs.Root, environmentHoldReceiptName), data)
}

func readEnvironmentHoldReceipt(root string) (proof environmentHoldReceipt, err error) {
	b, err := os.ReadFile(filepath.Join(root, environmentHoldReceiptName))
	if err != nil {
		return proof, err
	}
	if err := json.Unmarshal(b, &proof); err != nil {
		return environmentHoldReceipt{}, err
	}
	name, ok := attemptName(proof.Custody.Ref)
	if !ok || name != filepath.Base(root) || proof.Custody.Dirs.Root != root ||
		proof.Custody.Leader <= 0 || proof.Custody.Birth == "" {
		return environmentHoldReceipt{}, errors.New("environment hold receipt names another launch")
	}
	return proof, nil
}

type recoveredAttempt struct {
	record
	started   bool
	custodies []contract.Custody
	hold      func()
}

// Load launch evidence once per attempt, before enabling maintenance or
// handing a tree to adoption or replay.
func (w *worker) inspectRecovery(recs []record) ([]recoveredAttempt, error) {
	state := w.cfg.Node.StateRoot
	entries, err := os.ReadDir(attemptsDir(state))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	named := make(map[string]bool, len(recs))
	recovery := make([]recoveredAttempt, 0, len(recs))
	for _, rec := range recs {
		named[rec.Dirs.Root] = true
		prior := recoveredAttempt{record: rec}
		if !rec.Released && rec.Result == nil && rec.Deletion == nil {
			prior = recoverLaunch(w.cfg.Envs, rec)
		}
		recovery = append(recovery, prior)
	}
	runner, _ := w.cfg.Runner.(interface{ Exited(contract.Custody) bool })
	for _, e := range entries {
		root := filepath.Join(attemptsDir(state), e.Name())
		if named[root] || !e.IsDir() {
			continue
		}
		if launchCopyAttemptName(e.Name()) {
			proof, err := readEnvironmentHoldReceipt(root)
			// Legacy Unix supervisors reserve this file before starting
			// the payload. A plan alone predates that barrier.
			mayHaveRun := !errors.Is(err, fs.ErrNotExist)
			if !mayHaveRun {
				_, err := os.Lstat(filepath.Join(root, ".myce-exit.json"))
				mayHaveRun = !errors.Is(err, fs.ErrNotExist)
			}
			if mayHaveRun && (err != nil || runner == nil || !runner.Exited(proof.Custody)) {
				if w.orphanHolds == nil {
					w.orphanHolds = map[string]orphanEnvironmentHold{}
				}
				w.orphanHolds[root] = orphanEnvironmentHold{proof.Custody, holdUnknownEnvironments(w.cfg.Envs)}
			}
		}
		if err := w.preserveAttempt(root, "missing attempt custody"); err != nil {
			log.Printf("worker: preserved %s; receipt: %v", root, err)
		}
	}
	return recovery, nil
}

func recoverLaunch(envs contract.Environments, rec record) recoveredAttempt {
	proof, err := readEnvironmentHoldReceipt(rec.Dirs.Root)
	legacy := rec.EnvironmentHolds == nil && errors.Is(err, fs.ErrNotExist)
	prior := recoveredAttempt{record: rec, started: rec.Custody != nil || !rec.StartedAt.IsZero() || !legacy}
	images := retainedEnvironmentImages(rec)
	if rec.Custody != nil {
		prior.custodies = append(prior.custodies, *rec.Custody)
	}
	if err == nil && !slices.Contains(prior.custodies, proof.Custody) {
		prior.custodies = append(prior.custodies, proof.Custody)
		if rec.Custody == nil {
			prior.record.Custody = &proof.Custody
			// Adoption can restore the process identity. It cannot vouch
			// for the hold list in the damaged journal.
			prior.record.EnvironmentHolds = nil
		}
	}
	if err == nil && rec.Custody != nil && len(prior.custodies) == 1 &&
		proof.Keys != nil && rec.EnvironmentHolds != nil && !slices.Contains(proof.Keys, "") &&
		slices.Equal(proof.Keys, rec.EnvironmentHolds) && slices.Equal(proof.Images, images) {
		if cache, ok := envs.(interface {
			HoldRecoveredEnvironments([]string, ...string) func()
		}); ok {
			prior.hold = cache.HoldRecoveredEnvironments(rec.EnvironmentHolds, images...)
			return prior
		}
	}
	if prior.started && (!legacy || rec.Custody == nil) {
		prior.hold = holdUnknownEnvironments(envs)
	} else if prior.started || rec.Launch.Check || rec.Launch.Extension != nil {
		// Old installers can outlive a pre-start journal. Keep their
		// preparation holds until replay reconciles the build custody.
		prior.hold = envs.HoldRecovered(images...)
	}
	return prior
}

func holdUnknownEnvironments(envs contract.Environments) func() {
	if cache, ok := envs.(interface{ HoldUnknownEnvironments() func() }); ok {
		return cache.HoldUnknownEnvironments()
	}
	return envs.HoldRecovered()
}

type orphanEnvironmentHold struct {
	custody contract.Custody
	drop    func()
}

func (w *worker) releaseOrphanEnvironmentHold(root string) {
	w.mu.Lock()
	hold := w.orphanHolds[root]
	delete(w.orphanHolds, root)
	w.mu.Unlock()
	if hold.drop != nil {
		hold.drop()
	}
}

// checkRecoveredExits asks the runtime about custody it could not adopt.
// Preserve the record until exact exit; the release then travels through
// the same check-in path even when the tree was already gone at startup.
func (w *worker) checkRecoveredExits() {
	runner, ok := w.cfg.Runner.(interface{ Exited(contract.Custody) bool })
	if !ok {
		return
	}
	w.mu.Lock()
	orphans := maps.Clone(w.orphanHolds)
	pending := map[*attempt][]contract.Custody{}
	for _, a := range w.attempts {
		if a.phase == contract.PhaseRecovering && !a.cleaning {
			pending[a] = a.recoveryCustodies
		}
	}
	w.mu.Unlock()
	for root, hold := range orphans {
		if hold.custody.Leader != 0 && runner.Exited(hold.custody) {
			w.releaseOrphanEnvironmentHold(root)
		}
	}
	for a, custodies := range pending {
		if len(custodies) == 0 || slices.ContainsFunc(custodies, func(c contract.Custody) bool { return !runner.Exited(c) }) {
			continue
		}
		w.mu.Lock()
		if a.phase == contract.PhaseRecovering && !a.cleaning {
			a.cleaning = true
			close(a.exited)
		}
		w.mu.Unlock()
	}
}

func (w *worker) releaseRecoveredAttempt(a *attempt) {
	select {
	case <-w.ctx.Done():
		return
	case <-a.exited:
	}
	a.endPromise()
	if a.launch.NoRetainedData {
		// Exact exit is known, but the supervisor lost the exit status.
		// Use the normal lost-exit result and wait for queue settlement.
		w.mu.Lock()
		a.phase, a.cleaning = contract.PhaseExited, false
		res := w.baseResult(a)
		hold := a.recoveredHold
		a.recoveredHold = nil
		w.mu.Unlock()
		defer hold()
		res.Outcome = contract.OutcomeHostFault
		res.Cause = &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown}
		w.finishAttempt(a, &res)
		return
	}
	if !w.retryCustody(a, func() error { return w.releaseImageCopy(a.dirs.Root) }) {
		return
	}
	var hold func()
	if !w.retryCustody(a, func() error {
		w.lockRecord(a)
		defer w.mu.Unlock()
		if err := w.rememberReleaseLocked(a, true); err != nil {
			return err
		}
		a.phase = contract.PhaseReleased
		hold, a.recoveredHold = a.recoveredHold, nil
		return nil
	}) {
		return
	}
	hold()
	w.poke()
}

// rememberReleaseLocked replaces the launch payload with an exact exit receipt.
// A re-exec before the check-in acknowledgement can resend that receipt.
func (w *worker) rememberReleaseLocked(a *attempt, preserve bool) error {
	rec := record{Ref: a.ref, Dirs: a.dirs, Session: a.rec.Session, Pin: a.rec.Pin, Released: true, Preserved: preserve, DeleteTree: !preserve}
	if err := w.writeRecordLocked(a, rec); err != nil {
		if w.cfg.Cluster != "" || a.launch.NoRetainedData {
			return err
		}
		log.Printf("worker: %v: write release custody: %v", a.ref, err)
		return nil
	}
	a.rec = rec
	return nil
}
