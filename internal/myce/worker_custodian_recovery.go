package myce

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

func (w Worker) recoverDetachedCustodian(parent *workerStore) error {
	id, dir := parent.state.Custodian, custodianDir(parent.dir)
	unlock, err := commandLock(dir, "custodian-"+id+".lock", false)
	if err != nil {
		return err
	}
	defer unlock()
	var v custodianSnapshot
	if err := readCustodianJSON(dir, custodianName(id, "snapshot"), &v); err != nil {
		return err
	}
	j := parent.state.Job
	if j == nil {
		return errors.New("initialized custodian has no saved assignment")
	}
	a := attemptRecordFor(j, j.Machine)
	if !v.belongsTo(id, a) || !a.ownsState(parent.state) || v.Finished || v.PID <= 0 || v.Birth == "" {
		return errors.New("detached custodian has uncertain execution custody")
	}
	if runtime.GOOS == "linux" {
		boot := custodianBoot(v.Birth)
		current, err := processBirth(os.Getpid())
		if err != nil {
			return fmt.Errorf("inspect current worker boot: %w", err)
		}
		if currentBoot := custodianBoot(current); boot != "" && currentBoot != "" && boot != currentBoot {
			return w.recoverPriorBootCustodian(parent, dir, v, a, boot)
		}
	}
	return w.recoverUnstartedCustodian(parent, dir, v, a)
}

// For a helper from the current boot, both launchers save state and intent
// before creating a payload process. Recovery needs proof that execution
// never entered preparation or launch and that the manager cannot dispatch it.
func (w Worker) recoverUnstartedCustodian(parent *workerStore, dir string, v custodianSnapshot, a attemptRecord) error {
	id, j := v.ID, parent.state.Job
	if v.Started || !custodianUnstarted(v.State) || !custodianUnstarted(parent.state) {
		return errors.New("initialized custodian has uncertain execution custody")
	}
	birth, err := processBirth(v.PID)
	if err != nil && !errors.Is(err, os.ErrNotExist) || err == nil && (birth == "" || birth == v.Birth) {
		return errors.New("initialized custodian death unconfirmed")
	}
	var req custodianRequest
	if err := readCustodianJSON(dir, custodianName(id, "request"), &req); err != nil {
		return err
	}
	if !req.unstartedFor(id, a) || !validCustodianID(req.State.Identity) || req.State.Identity != v.State.Identity || req.State.Identity != parent.state.Identity {
		return errors.New("initialized custodian request identity unconfirmed")
	}
	for _, path := range []string{
		filepath.Join(dir, custodianName(id, "state")),
		filepath.Join(dir, custodianName(id, "gate")),
		filepath.Join(dir, custodianName(id, "gate-receipt")),
		filepath.Join(parent.dir, "attempt-"+req.State.Identity+".json"),
		filepath.Join(parent.dir, fmt.Sprintf("launch-%s-%d.outcome.json", j.ID, j.Attempt)),
		attemptStorageRoot(*j, parent.dir),
	} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errors.New("initialized custodian has possible preparation or launch evidence")
		}
	}
	absent := w.custodianAbsent
	if absent == nil {
		absent = custodianManagerAbsent
	}
	if err := absent(w.launchContext(), id); err != nil {
		return err
	}
	if err := w.launchContext().Err(); err != nil {
		return err
	}
	// Commit the refusal facts and result in one atomic snapshot. A separate
	// launch marker could survive a failed snapshot write and block recovery.
	facts := memberOutcome{Infrastructure: []infrastructureFact{{Kind: launchRefused, At: w.Clock.Now(), Predicate: "launch_authorization", LaunchRefusal: custodianStartupFailed, PrelaunchRefused: true}}}
	cause := &recordedStartError{cause: errCustodianStartup, facts: facts}
	r := startFailureOutcome(Result{Machine: j.Machine, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Error: errCustodianStartup.Error()}, &executionEvidenceError{cause, unstartedExecution(j.Attempt)})
	timing := newLaunchRecorder(w.Clock, v.State.Job.LaunchTimings)
	timing.finish("")
	r.LaunchTimings = timing.snapshot()
	v.Finished, v.At, v.State = true, w.Clock.Now(), req.State
	v.State.Result = &r
	return saveWorkerJSON(dir, custodianName(id, "snapshot"), v)
}

// Linux process births contain the kernel boot UUID followed by start ticks.
func custodianBoot(birth string) string {
	boot, ticks, ok := strings.Cut(birth, ":")
	id, uuidErr := uuid.Parse(boot)
	start, startErr := strconv.ParseUint(ticks, 10, 64)
	if !ok || uuidErr != nil || id == uuid.Nil || id.String() != boot || startErr != nil || start == 0 {
		return ""
	}
	return boot
}

// A changed kernel boot proves the old local processes exited. The exact
// scope and owner lock also fence a launch in the new boot. Leave explicit
// preparation cleanup and external execution to their own custody checks.
func (w Worker) recoverPriorBootCustodian(parent *workerStore, dir string, v custodianSnapshot, a attemptRecord, boot string) error {
	id := v.ID
	if !filepath.IsAbs(v.Cgroup) || filepath.Clean(v.Cgroup) != v.Cgroup || filepath.Base(v.Cgroup) != custodianUnit(id) {
		return errors.New("prior-boot custodian scope identity unconfirmed")
	}
	scope := filepath.Join("/sys/fs/cgroup", v.Cgroup)
	if a.machine != w.Machine.ID || a.key.session == "" || a.key.attempt < 1 ||
		!validAttemptIdentity(v.State.Identity) || !priorBootCustodianState(v.State, parent.dir, boot, scope) ||
		!priorBootCustodianState(parent.state, parent.dir, boot, scope) || v.State.Custodian != "" ||
		v.State.Result != nil || parent.state.Result != nil {
		return errors.New("prior-boot custodian has uncertain execution custody")
	}
	var req custodianRequest
	if err := readCustodianJSON(dir, custodianName(id, "request"), &req); err != nil {
		return err
	}
	if !req.unstartedFor(id, a) || !validAttemptIdentity(req.State.Identity) || req.State.Job.Spec.Run.AsksForDocker() {
		return errors.New("prior-boot custodian request identity unconfirmed")
	}
	// The helper replaces the request's identity when entering launch. The
	// durable helper state can record that transition before the next snapshot.
	var saved workerState
	err := readCustodianJSON(parent.dir, custodianName(id, "state"), &saved)
	if err == nil {
		if !a.ownsState(saved) || !validAttemptIdentity(saved.Identity) || saved.Custodian != "" ||
			!priorBootCustodianState(saved, parent.dir, boot, scope) || saved.Result != nil && !a.ownsResult(saved.Result) {
			return errors.New("prior-boot custodian saved state unconfirmed")
		}
		if saved.Identity != v.State.Identity {
			if v.State.Identity != req.State.Identity {
				return errors.New("prior-boot custodian physical execution identity unconfirmed")
			}
			v.State = saved
		}
	} else if !errors.Is(err, os.ErrNotExist) || v.State.Identity != req.State.Identity {
		return fmt.Errorf("prior-boot custodian saved state unconfirmed: %w", err)
	}
	if parent.state.Identity != v.State.Identity && parent.state.Identity != req.State.Identity {
		return errors.New("prior-boot custodian parent execution identity unconfirmed")
	}
	absent := w.custodianAbsent
	if absent == nil {
		absent = custodianManagerAbsent
	}
	if err := absent(w.launchContext(), id); err != nil {
		return err
	}
	if _, err := os.Lstat(scope); !errors.Is(err, os.ErrNotExist) {
		return errors.New("prior-boot custodian cgroup absence unconfirmed")
	}
	physical := workerStore{dir: parent.dir, state: v.State}
	r, err := physical.resultReceipt(a)
	if err != nil {
		return err
	}
	if r == nil {
		r = saved.Result
	}
	if r == nil {
		lost := classifyAttemptOutcome(Result{
			Machine: a.machine, Session: a.key.session, Execution: Execution{ID: a.key.job, Attempt: a.key.attempt},
			Error: "worker host rebooted before the detached attempt finished",
		}, attemptCause{memberOutcome: memberOutcome{ObservationLost: true}})
		r = &lost
	}
	if err := w.launchContext().Err(); err != nil {
		return err
	}
	v.At, v.Finished, v.PriorBoot, v.State.Result = w.Clock.Now(), true, true, r
	return saveWorkerJSON(dir, custodianName(id, "snapshot"), v)
}

func priorBootCustodianState(s workerState, spool, boot, scope string) bool {
	if s.Job.Spec.Run.AsksForDocker() || s.Preparation != "" || s.PID < 0 {
		return false
	}
	if s.Cgroup != "" && (filepath.Clean(s.Cgroup) != s.Cgroup || !strings.HasPrefix(s.Cgroup, scope+"/")) {
		return false
	}
	if s.PID > 0 && s.Birth == "" {
		// The helper's launch state can save the PID alone. Its physical
		// custody receipt records the corresponding birth before that write.
		var receipt workerState
		if !validAttemptIdentity(s.Identity) || readCustodianJSON(spool, "attempt-"+s.Identity+".json", &receipt) != nil ||
			receipt.Identity != s.Identity || receipt.CustodyID != s.Identity || receipt.PID != s.PID || receipt.Cgroup != s.Cgroup ||
			!priorBootProcessGroups(receipt.Groups, boot) {
			return false
		}
		s.Birth = receipt.Groups[s.PID][s.PID]
	}
	return (s.PID == 0 && s.Birth == "" || custodianBoot(s.Birth) == boot) && priorBootProcessGroups(s.Groups, boot)
}

func priorBootProcessGroups(groups map[int]map[int]string, boot string) bool {
	for _, members := range groups {
		for _, birth := range members {
			if custodianBoot(birth) != boot {
				return false
			}
		}
	}
	return true
}
