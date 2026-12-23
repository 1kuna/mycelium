package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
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
	Pin                   *contract.LaunchVersion   `json:"pin,omitempty"`
	Ref                   contract.AttemptRef       `json:"ref"`
	Session               string                    `json:"session"` // the worker session the queue holds it under
	Launch                contract.Launch           `json:"launch"`
	LaunchProofSHA256     string                    `json:"launch_proof_sha256,omitempty"`
	Dirs                  contract.AttemptDirs      `json:"dirs"`
	Granted               time.Time                 `json:"granted"`
	Custody               *contract.Custody         `json:"custody,omitempty"` // set once the command started
	ShieldsWheelCache     bool                      `json:"shields_wheel_cache,omitempty"`
	JournalsQualification bool                      `json:"journals_qualification,omitempty"`
	PrivateInstallerLogs  bool                      `json:"private_installer_logs,omitempty"`
	StartedAt             time.Time                 `json:"started_at,omitempty"`
	Setup                 time.Duration             `json:"setup"`
	Staging               time.Duration             `json:"staging"`
	Staged                uint64                    `json:"staged_bytes"`
	DiskBase              uint64                    `json:"disk_base,omitempty"`   // in the attempt's folders when its command started
	Released              bool                      `json:"released,omitempty"`    // exact exit proof waiting for acknowledgement
	Preserved             bool                      `json:"preserved,omitempty"`   // keep the attempt folder during release
	DeleteTree            bool                      `json:"delete_tree,omitempty"` // release alone does not authorize removal
	PrivateData           bool                      `json:"private_data,omitempty"`
	EnvironmentView       *contract.EnvironmentView `json:"environment_view,omitempty"`
	PublicEnvironment     string                    `json:"public_environment,omitempty"`
	RetainedImages        []string                  `json:"retained_images,omitempty"`
	ImageViews            []string                  `json:"image_views,omitempty"`
	SharedModels          []string                  `json:"shared_models,omitempty"`
	Deletion              *contract.DeletionReceipt `json:"deletion,omitempty"` // unset time means deletion is pending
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
const legacyReleasesName = "verified-legacy-releases"

func custodyLockPath(stateRoot string) string { return filepath.Join(stateRoot, "custody.lock") }

// Only one worker may take a complete inventory or start from this ledger.
// The descriptor closes on exec; the successor inventories before check-in.
func lockCustody(stateRoot string) (*localfs.HeldLock, error) {
	if err := os.MkdirAll(custodyDir(stateRoot), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(custodyLockPath(stateRoot), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(f); err != nil {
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

// The operator may attest individual pre-ledger grants using independently
// verified installation and physical release evidence. This stays in that ledger
// directory and is absent on a fresh installation.
func readLegacyReleases(dir string) ([]contract.LegacyRelease, error) {
	data, err := os.ReadFile(filepath.Join(dir, legacyReleasesName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var releases []contract.LegacyRelease
	if err := json.Unmarshal(data, &releases); err != nil {
		return nil, fmt.Errorf("worker: verified legacy custody: %w", err)
	}
	for _, r := range releases {
		if _, ok := attemptName(r.Ref); !ok || r.Ref.Attempt == 0 || r.Session == "" {
			return nil, errors.New("worker: verified legacy release needs an attempt and session")
		}
	}
	return releases, nil
}

func (w *worker) verifiedLegacyReleases(ctx context.Context) []contract.LegacyRelease {
	runner, ok := w.cfg.Runner.(interface {
		VerifyLegacyReleases(context.Context, []contract.LegacyRelease) ([]contract.LegacyRelease, error)
	})
	if !ok {
		return nil
	}
	verified, err := runner.VerifyLegacyReleases(ctx, w.legacyReleases)
	if err != nil {
		log.Printf("worker: legacy custody: %v", err)
		return nil
	}
	return verified
}

// CheckStorageIdle refuses to move state a stopped worker still has to adopt.
func CheckStorageIdle(stateRoot string) error {
	entries, err := os.ReadDir(custodyDir(stateRoot))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, e := range entries {
		if e.Name() != ledgerName && e.Name() != legacyReleasesName {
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
	reset := a.dirs.Root
	if a.rec.PrivateData {
		// Keep the private installer journal until Prepare or end settles it.
		reset = a.dirs.Work
	}
	return w.retryCustody(a, func() error {
		// A GPU extension can qualify locally even when the queue last
		// saw a warm host. Check both journals before removing any tree.
		if !a.rec.JournalsQualification && (a.launch.Check || a.launch.Extension != nil && len(a.launch.Devices) > 0) {
			if err := w.checkLegacyQualification(a); err != nil {
				return err
			}
		}
		for _, root := range []string{qualificationRoot(a.dirs), environmentViewsRoot(a.dirs)} {
			if err := env.FinishRecoveredPreparation(w.ctx, root, w.cfg.Runner, grant); err != nil {
				return err
			}
		}
		if err := environmentViewsIdle(w.cfg.Runner, a.dirs.Root); err != nil {
			return err
		}
		if err := removeAttemptTree(reset); err != nil {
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
		rec.JournalsQualification = true
		rec.ImageViews = nil
		if err := w.writeRecordLocked(a, rec); err != nil {
			return err
		}
		a.rec.JournalsQualification = true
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

// Older workers put checks in unjournaled temporary cache directories. A
// check removes its directory after exit. If one remains, require a runtime
// proof before either replay or cleanup, even if the queue has moved the job.
func (w *worker) checkLegacyQualification(a *attempt) error {
	for _, root := range []string{filepath.Join(w.cfg.Node.CacheRoot, "environments"), privateEnvironmentRoot(a.dirs)} {
		entries, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		for _, entry := range entries {
			if !entry.IsDir() || !strings.HasPrefix(entry.Name(), ".check-") {
				continue
			}
			work := filepath.Join(root, entry.Name())
			files, err := os.ReadDir(work)
			if errors.Is(err, fs.ErrNotExist) || err == nil && len(files) == 0 {
				// Preparation creates a private temp directory before Start,
				// and Unix runners also publish their supervisor plan first.
				continue
			}
			if err != nil {
				return err
			}
			if probe, ok := w.cfg.Runner.(interface {
				LegacyQualificationExited(context.Context, string) bool
			}); ok && probe.LegacyQualificationExited(w.ctx, work) {
				continue
			}
			return errors.New("an unjournaled qualification tree may still be running")
		}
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

// reportOrphans keeps the recovery evidence when there is no custody to
// prove which, if any, of these files reached the queue.
func (w *worker) reportOrphans(recs []record) {
	stateRoot := w.cfg.Node.StateRoot
	named := map[string]bool{}
	for _, r := range recs {
		named[r.Dirs.Root] = true
	}
	entries, _ := os.ReadDir(attemptsDir(stateRoot))
	for _, e := range entries {
		if root := filepath.Join(attemptsDir(stateRoot), e.Name()); !named[root] && e.IsDir() {
			if err := w.preserveAttempt(root, "missing attempt custody"); err != nil {
				log.Printf("worker: preserved %s; receipt: %v", root, err)
			}
		}
	}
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
// A record without custody is a launch whose job never ran (the runtime
// holds every job process until its custody is written): it was granted,
// staging or preparing its environment when the last process ended, so it
// launches again from the start under the same attempt and is reported with
// previous_session like an adopted one (#2932). Nothing here kills a tree:
// one Adopt refuses is one this worker does not own. Records keep the
// session the queue holds them under until a check-in rebinds them, so a
// second restart before that still names it.
func (w *worker) recover(ctx context.Context) error {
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
	w.reportOrphans(recs)
	holds := map[contract.AttemptRef]func(){}
	for _, rec := range recs {
		if !rec.Released && rec.Result == nil && (rec.Custody != nil || rec.Launch.Check || rec.Launch.Extension != nil) {
			images := appendUnique(slices.Clone(rec.RetainedImages), rec.ImageViews)
			if rec.EnvironmentView != nil && rec.EnvironmentView.Method != "" && rec.PublicEnvironment != "" {
				images = append(images, rec.PublicEnvironment)
			}
			holds[rec.Ref] = w.cfg.Envs.HoldRecovered(images...)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, rec := range recs {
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
		if rec.Result == nil && rec.Custody == nil {
			w.prevSession = rec.Session
			a := w.newAttempt(rec.Launch, rec)
			a.replay, a.recoveredHold = true, holds[rec.Ref]
			w.attempts[rec.Ref] = a
			w.wg.Add(1)
			go w.life(a)
			continue
		}
		var proc contract.Process
		var sp *spool
		if rec.Result == nil {
			if sp, err = openAttemptSpool(rec); err == nil {
				// The spool holds the tree's output up to where the last
				// worker stopped reading; the rest is in the supervisor's log.
				if proc, err = w.cfg.Runner.Adopt(ctx, *rec.Custody, sp, sp.length()-rec.LogBase); err != nil {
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
			a.phase, a.recoveredHold = contract.PhaseRecovering, holds[rec.Ref]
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
			log.Printf("worker: %v: adopted attempt custody (leader %d)", a.ref, custody.Leader)
			if weighted, ok := proc.(interface{ SetDiskWeight(int) error }); ok {
				if err := weighted.SetDiskWeight(contract.DiskWeight(rec.Launch.Class, rec.Launch.Priority)); err != nil {
					log.Printf("worker: %v: disk weight after adopt: %v", rec.Ref, err)
				}
			}
			w.resumePromise(a, false)
			a.reading.Ref = a.ref // pre-restart peaks are unavailable; this run cannot teach
			// A tree frozen for an owner who has since left would stay stopped:
			// thaw it, and the next sample freezes it again if they are here.
			if err := a.proc.Thaw(a.background); err != nil {
				log.Printf("worker: %v: thaw after adopt: %v", rec.Ref, err)
			}
			if rec.Launch.WallTime > 0 {
				a.wall = w.clock.After(rec.Launch.WallTime - w.clock.Now().Sub(rec.StartedAt))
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
		}
		w.wg.Add(1)
		go func() {
			if release := holds[rec.Ref]; release != nil {
				defer release()
			}
			w.life(a)
		}()
	}
	return nil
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
	pending := map[*attempt]contract.Custody{}
	for _, a := range w.attempts {
		if a.phase == contract.PhaseRecovering && !a.cleaning {
			pending[a] = *a.rec.Custody
		}
	}
	w.mu.Unlock()
	for a, custody := range pending {
		if !runner.Exited(custody) {
			continue
		}
		w.mu.Lock()
		if !a.cleaning {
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
