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
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// record is the worker's custody file for one attempt, written when the
// start directive arrives and kept until the attempt is cleaned. It is what
// a restarted worker adopts from (spec §4.4 step 5).
type record struct {
	Ref         contract.AttemptRef       `json:"ref"`
	Session     string                    `json:"session"` // the worker session the queue holds it under
	Launch      contract.Launch           `json:"launch"`
	Dirs        contract.AttemptDirs      `json:"dirs"`
	XeStop      string                    `json:"xe_stop,omitempty"`
	Granted     time.Time                 `json:"granted"`
	Custody     *contract.Custody         `json:"custody,omitempty"` // set once the command started
	StartedAt   time.Time                 `json:"started_at,omitempty"`
	Setup       time.Duration             `json:"setup"`
	Staging     time.Duration             `json:"staging"`
	Staged      uint64                    `json:"staged_bytes"`
	PrivateData bool                      `json:"private_data,omitempty"`
	Deletion    *contract.DeletionReceipt `json:"deletion,omitempty"` // unset time means deletion is pending
	// LogBase is the log spool's length when the tree started: what came
	// before (environment preparation) is not in the supervisor's log.
	LogBase int64                   `json:"log_base,omitempty"`
	Result  *contract.AttemptResult `json:"result,omitempty"` // set once settled, before delivery
}

func custodyDir(stateRoot string) string { return filepath.Join(stateRoot, "custody") }

// CheckStorageIdle refuses to move state a stopped worker still has to adopt.
func CheckStorageIdle(stateRoot string) error {
	entries, err := os.ReadDir(custodyDir(stateRoot))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if len(entries) != 0 {
		return errors.New("the local worker still has attempt custody; switch On, then wait for Off")
	}
	return nil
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

func makeDirs(d contract.AttemptDirs) error {
	for _, dir := range []string{d.Root, d.Work, d.Tmp, d.Checkpoint, d.Scratch} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

// writeRecord replaces the record atomically. It is a small local file, so
// it is written while the worker's lock is held.
func writeRecord(stateRoot string, r record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return writeAtomic(recordPath(stateRoot, r.Ref), data)
}

func removeRecord(stateRoot string, ref contract.AttemptRef) error {
	if _, ok := attemptName(ref); !ok {
		return nil
	}
	if err := os.Remove(recordPath(stateRoot, ref)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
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
	paths, err := filepath.Glob(filepath.Join(custodyDir(stateRoot), "*.json"))
	if err != nil {
		return nil, err
	}
	var out []record
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		var r record
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("custody record %s: %w", filepath.Base(p), err)
		}
		name, ok := attemptName(r.Ref)
		if !ok || name+".json" != filepath.Base(p) || r.Dirs != attemptDirs(stateRoot, name) {
			return nil, fmt.Errorf("custody record %s names another attempt", filepath.Base(p))
		}
		out = append(out, r)
	}
	return out, nil
}

// recover adopts what a previous worker process left. A record with a
// settled result is delivered; a record with a live tree is adopted and
// reported with previous_session. A confirmed exit with a saved Xe stop
// delivers that result even if the runtime can no longer adopt the tree.
// An unproven exit keeps custody.
// A record without custody is a launch whose job never ran (the runtime
// holds every job process until its custody is written): it was granted,
// staging or preparing its environment when the last process ended, so it
// launches again from the start under the same attempt and is reported with
// previous_session like an adopted one (#2932). Nothing here kills a tree:
// one Adopt refuses is one this worker does not own. Records keep the
// session the queue holds them under until a check-in rebinds them, so a
// second restart before that still names it.
func (w *worker) recover(ctx context.Context) error {
	recs, err := readRecords(w.cfg.Node.StateRoot)
	if err != nil {
		return err
	}
	w.reportOrphans(recs)
	holds := map[contract.AttemptRef]func(){}
	for _, rec := range recs {
		if rec.Custody != nil && rec.Result == nil {
			holds[rec.Ref] = w.cfg.Envs.HoldRecovered()
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, rec := range recs {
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
			// Its partial staging goes: the launch stages again into an empty
			// folder, and the environment cache settles any stopped build.
			reset := rec.Dirs.Root
			if rec.PrivateData {
				// A build can outlive a worker re-exec. Keep its custody
				// with its private environment so Prepare can settle it.
				reset = rec.Dirs.Work
			}
			if err := os.RemoveAll(reset); err != nil {
				return err
			}
			w.prevSession = rec.Session
			a := w.newAttempt(rec.Launch, rec)
			w.attempts[rec.Ref] = a
			w.restoreXEStop(a)
			w.wg.Add(1)
			go w.life(a)
			continue
		}
		var proc contract.Process
		var sp *spool
		if rec.Result == nil {
			if sp, err = openSpool(rec.Dirs.Root); err == nil {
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
		treeExited := false
		if rec.Result == nil && proc == nil {
			if runner, ok := w.cfg.Runner.(interface{ Exited(contract.Custody) bool }); ok {
				treeExited = runner.Exited(*rec.Custody)
			}
		}
		recoverXEExit := treeExited && rec.XeStop != ""
		if rec.Result == nil && proc == nil && !recoverXEExit {
			if err := w.preserveAttempt(rec.Dirs.Root, "tree could not be adopted; custody retained"); err != nil {
				log.Printf("worker: preserved %s; receipt: %v", rec.Dirs.Root, err)
			}
			// An omitted report proves release to the queue. Keep reporting
			// this record unless the runtime can prove the whole tree is gone.
			if treeExited {
				holds[rec.Ref]()
				continue
			}
			w.prevSession = rec.Session
			a := w.newAttempt(rec.Launch, rec)
			a.phase = contract.PhaseRecovering
			w.attempts[rec.Ref] = a
			continue
		}
		w.prevSession = rec.Session
		a := w.newAttempt(rec.Launch, rec)
		if rec.Result != nil {
			a.mainAt = rec.Result.StartedAt
		}
		if a.spool = sp; sp == nil {
			if a.spool, err = openSpool(rec.Dirs.Root); err != nil {
				if !recoverXEExit {
					return err
				}
				log.Printf("worker: %v: recovered Xe stop without log spool: %v", rec.Ref, err)
			}
		}
		if rec.Result != nil || recoverXEExit {
			a.phase = contract.PhaseExited
			if recoverXEExit {
				a.stop = &stopReq{cause: contract.StopDeviceFault, xe: rec.XeStop}
			}
		} else {
			custody := proc.Custody()
			a.rec.Custody, a.proc, a.phase = &custody, proc, contract.PhaseRunning
			log.Printf("worker: %v: adopted attempt custody (leader %d)", a.ref, custody.Leader)
			a.reading.Ref = a.ref // pre-restart peaks are unavailable; this run cannot teach
			// A tree frozen for an owner who has since left would stay stopped:
			// thaw it, and the next sample freezes it again if they are here.
			if err := proc.Thaw(false); err != nil {
				log.Printf("worker: %v: thaw after adopt: %v", rec.Ref, err)
			}
			if rec.Launch.WallTime > 0 {
				a.wall = w.clock.After(rec.Launch.WallTime - w.clock.Now().Sub(rec.StartedAt))
			}
		}
		// The record on disk already names this attempt; rewriting it only
		// refreshes it, so a full disk never keeps the worker from starting.
		if err := writeRecord(w.cfg.Node.StateRoot, a.rec); err != nil {
			log.Printf("worker: %v: custody record: %v", rec.Ref, err)
		}
		w.attempts[rec.Ref] = a
		if !recoverXEExit {
			w.restoreXEStop(a)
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
