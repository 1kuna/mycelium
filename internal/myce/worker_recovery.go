package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// workerRetry makes reconnect decisions independent of timer delivery. Timers
// merely wake Run; all deadlines, including process grace, use the Clock.
type workerRetry struct {
	next  time.Time
	delay time.Duration
}

func (r *workerRetry) ready(now time.Time) bool { return !now.Before(r.next) }
func (r *workerRetry) failed(now time.Time, base time.Duration) {
	if r.delay == 0 {
		r.delay = base
	} else {
		r.delay = min(r.delay*2, 30*time.Second)
	}
	r.next = now.Add(r.delay)
}
func (r *workerRetry) succeeded(now time.Time, interval time.Duration) {
	r.delay = 0
	r.next = now.Add(interval)
}

type workerState struct {
	Custodian          string             `json:"custodian,omitempty"`
	WorkerDataAccepted bool               `json:"worker_data_accepted,omitempty"`
	WorkerDataCleanup  *WorkerDataCleanup `json:"worker_data_cleanup,omitempty"`
	Preparation        string             `json:"preparation_custody,omitempty"` // Attempt-local copy of an unconfirmed builder receipt.
	CustodyID          string             `json:"custody_id,omitempty"`
	InputWriterPending bool               `json:"input_writer_pending,omitempty"` // In-process staging only; never process/container custody.
	IsolationWarning   *Execution         `json:"isolation_warning,omitempty"`
	// Written with cleared custody only after the queue confirms terminal,
	// released publication. Survives a restart before scratch retention runs.
	PublishedAttempt *Execution `json:"published_attempt,omitempty"`

	LaunchOutcome   string                 `json:"launch_outcome,omitempty"`
	Attempts        []string               `json:"attempts,omitempty"`
	PriorityStop    *PriorityPreemption    `json:"priority_stop,omitempty"`
	Accelerator     bool                   `json:"accelerator"`
	XPU             bool                   `json:"xpu,omitempty"`
	StopGrace       time.Duration          `json:"stop_grace,omitempty"`
	UserCancel      bool                   `json:"user_cancel,omitempty"`
	StopAt          *time.Time             `json:"stop_at,omitempty"`
	SidecarStopAt   *time.Time             `json:"sidecar_stop_at,omitempty"`
	Schema          int                    `json:"schema_version"`
	OperatorStopped bool                   `json:"operator_stopped,omitempty"`
	Groups          map[int]map[int]string `json:"groups,omitempty"`
	Cgroup          string                 `json:"cgroup,omitempty"`
	LaunchPending   bool                   `json:"launch_pending,omitempty"`
	Birth           string                 `json:"birth,omitempty"`
	Session         string                 `json:"session"`
	PreviousSession string                 `json:"previous_session,omitempty"`
	Fresh           bool                   `json:"fresh"`
	Job             *Job                   `json:"job,omitempty"`
	Result          *Result                `json:"result,omitempty"`
	PID             int                    `json:"pid,omitempty"`
	Identity        string                 `json:"identity,omitempty"`
	Offset          int64                  `json:"offset"`
	Pending         int                    `json:"pending,omitempty"`
	CheckpointRoot  string                 `json:"checkpoint_root,omitempty"`
	Log             string                 `json:"log,omitempty"`
}
type workerStore struct {
	priorBootRelease bool // Proven during startup before starting the attempt actor.

	launch                  *launchRecorder
	staging                 *stagingRecorder
	stagingKey              attemptKey
	inputTransferRecovering atomic.Bool // Written by detached staging; read by its attempt actor.

	liveEvidence          *ExecutionEvidence // Monotonic only while this exact attempt is observed.
	liveEvidenceKey       attemptKey
	nativeLaunchRetry     *nativeLaunchRetry // Live pre-fork observation, never restored from disk.
	storageObserver       *storageObserver   // Exact attempt; shared with its publication callbacks.
	inputStaging          *atomic.Bool       // Shared by all attempt stores; bounds detached ordinary staging.
	sharedRelease         func()             // Idempotent; retained until exact process cleanup.
	faultTiming           probeTiming
	deviceFaults          checkpointIO[KernelLogSnapshot]
	deviceHealth          checkpointIO[map[string]deviceHealthObservation]
	stateName             string
	environmentLogs       checkpointIO[bool]
	fileError             string
	fileProgress          checkpointIO[int64]
	fileFinish            checkpointIO[Result]
	fileGeneration        int64
	extensionFiles        checkpointIO[stagedInputs]
	checkpointUnavailable bool
	modelCheckpointSource checkpointIO[checkpointCopySource]
	nasProbe              checkpointAvailability
	nasProgress           checkpointProgressReader
	nasPrepare            checkpointIO[string]
	nasCleanup            checkpointIO[bool]
	dir                   string
	lock                  *os.File
	state                 workerState
}

// StateRoots resolves the worker spool and all effective local cache roots without writing.
func (w Worker) StateRoots() ([]string, error) {
	dir := w.StateDir
	if dir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256([]byte(w.Client.URL + "\x00" + w.Machine.ID))
		dir = filepath.Join(cache, "mycelium", "workers", hex.EncodeToString(sum[:16]))
	}
	// Jobs change cwd to their private input folder. All paths derived from the
	// worker-owned spool (usage reports, checkpoints and staging) must retain
	// their meaning there, including when --state-dir is relative.
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	environment := w.EnvironmentRoot
	if environment == "" {
		environment = filepath.Join(dir, "environment-cache")
	}
	modelCache := w.CacheRoot
	if modelCache == "" {
		modelCache = filepath.Join(dir, "model-cache")
	}
	fileCache := w.FileCacheRoot
	if fileCache == "" {
		fileCache = filepath.Join(dir, "file-cache")
	}
	return []string{dir, environment, modelCache, fileCache, custodianDir(dir)}, nil
}

func (w Worker) openStore() (*workerStore, error) {
	roots, err := w.StateRoots()
	if err != nil {
		return nil, err
	}
	dir := roots[0]
	if err := PrepareStateRoots(roots...); err != nil {
		return nil, fmt.Errorf("read worker state: %w", err)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "worker.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("worker state already in use: %w", err)
	}
	s := &workerStore{dir: dir, lock: lock, inputStaging: new(atomic.Bool)}
	s.nasProbe.timeout = heartbeatFilesystemBudget
	s.nasProgress.timeout = heartbeatFilesystemBudget
	s.nasPrepare.timeout = checkpointPreparationBudget
	data, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if err == nil {
		err = decodeWorkerState(data, &s.state)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		s.close()
		return nil, fmt.Errorf("read worker state: %w", err)
	}
	if err = s.readOperatorStop(); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

// The binary-free marker is an atomic snapshot of state.json taken before unit stop.
func (s *workerStore) readOperatorStop() error {
	data, err := os.ReadFile(filepath.Join(s.dir, "operator-stop.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var marker workerState
	if err = decodeWorkerState(data, &marker); err != nil {
		return fmt.Errorf("read operator-stop marker: %w", err)
	}
	st := &s.state
	if s.stateName != "" && marker.Session == st.Session && slices.Contains(marker.Attempts, s.stateName) && st.Job != nil && st.Result == nil {
		st.OperatorStopped = true
		return s.save()
	}
	if marker.Job != nil && marker.Result == nil && st.Job != nil && marker.Identity != "" && marker.Identity == st.Identity && marker.Session == st.Session && marker.Job.ID == st.Job.ID && marker.Job.Attempt == st.Job.Attempt {
		st.OperatorStopped = true
		return s.save()
	}
	return nil
}

// Existing spools always include these fields, even when their values are zero.
func decodeWorkerState(data []byte, state *workerState) error {
	// The spool envelope guards local custody. The embedded job is a saved
	// wire snapshot and can carry fields from the adjacent release.
	var persisted struct {
		*workerState
		Job json.RawMessage `json:"job"`
	}
	persisted.workerState = state
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&persisted); err != nil {
		return err
	}
	if len(persisted.Job) != 0 {
		if err := json.Unmarshal(persisted.Job, &state.Job); err != nil {
			return err
		}
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for _, name := range []string{"session", "fresh", "offset"} {
		if value, ok := fields[name]; !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fmt.Errorf("not Mycelium worker state: missing %s", name)
		}
	}
	return nil
}

// attemptRecord interprets the existing spool for one assignment. The machine
// is supplied by the caller for direct workers and by the assignment for a
// detached owner. Mutable reports and process IDs are never part of the key.
type attemptRecord struct {
	key     attemptKey
	machine string
}

func attemptRecordFor(j *Job, machine string) attemptRecord {
	if j == nil {
		return attemptRecord{}
	}
	return attemptRecord{key: jobKey(*j), machine: machine}
}

func (a attemptRecord) ownsState(s workerState) bool {
	return a.key.job != "" && s.Job != nil && jobKey(*s.Job) == a.key && s.Job.Machine == a.machine && s.Session == a.key.session
}

func (a attemptRecord) ownsResult(r *Result) bool {
	return r != nil && a.key.job != "" && a.key.matches(r.Execution) && a.sameWorker(r.Machine, r.Session)
}

func (a attemptRecord) sameWorker(machine, session string) bool {
	return machine == a.machine && session == a.key.session
}

func (a attemptRecord) readyToRelease(r *Result, processOwned bool) bool {
	return !processOwned && a.ownsResult(r) && !r.ReleasePending
}

// The command receipt is read before the spool on recovery. Commit release
// there first so a restart cannot replace confirmed cleanup with old evidence.
func (s *workerStore) recordLocalRelease(a attemptRecord) error {
	if !a.ownsResult(s.state.Result) {
		return errors.New("cannot release a mismatched attempt result")
	}
	r := operatorOutcome(*s.state.Result, s.state.OperatorStopped)
	r.ReleasePending = false
	if s.state.Identity != "" {
		if err := saveWorkerJSON(s.dir, s.state.Identity+".result.json", r); err != nil {
			return err
		}
	}
	s.state.Result, s.state.PID, s.state.InputWriterPending = &r, 0, false
	return nil
}

func (s workerState) hasProcessCustody() bool {
	return s.PID != 0 || s.Birth != "" || s.CustodyID != "" || s.LaunchPending || len(s.Groups) > 0 || s.Preparation != "" || s.Cgroup != ""
}

func custodianUnstarted(s workerState) bool {
	return !s.hasProcessCustody() && !s.InputWriterPending && s.Result == nil
}

// Results from a different execution must never be adopted from a spool file.
func (s *workerStore) matchesResult(r Result, machine string) bool {
	a := s.savedResultRecord(machine)
	return s.state.Session == a.key.session && a.ownsResult(&r)
}

func (s *workerStore) savedResultRecord(machine string) attemptRecord {
	a := attemptRecordFor(s.state.Job, machine)
	// Retained native reconciliation records may carry the session only on
	// the spool. When both fields are present they must agree.
	if a.key.session == "" {
		a.key.session = s.state.Session
	}
	return a
}

func (s *workerStore) recoverResult(machine string) error {
	a := s.savedResultRecord(machine)
	if s.state.Job == nil || s.state.Session != a.key.session {
		return errors.New("mismatched saved worker assignment")
	}
	if s.state.Result != nil && !s.matchesResult(*s.state.Result, machine) {
		return errors.New("mismatched saved worker result")
	}
	r, err := s.resultReceipt(a)
	if r != nil {
		s.state.Result = r
	}
	return err
}

func (s *workerStore) resultReceipt(a attemptRecord) (*Result, error) {
	if s.state.Identity == "" {
		return nil, nil
	}
	var r Result
	data, err := os.ReadFile(filepath.Join(s.dir, s.state.Identity+".result.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = decodeWorkerJSON(data, &r); err != nil {
		return nil, err
	}
	if !a.ownsResult(&r) {
		return nil, errors.New("mismatched recovered worker result")
	}
	return &r, nil
}

// Event delivery must persist intent without racing the attempt actor's state.
// The execution identity gives this receipt the same custody as its outcome.
func (s *workerStore) priorityStopRecorder() func(*PriorityPreemption) error {
	dir, identity := s.dir, s.state.Identity
	return func(stop *PriorityPreemption) error {
		return saveWorkerJSON(dir, identity+".priority-stop.json", stop)
	}
}

func (s *workerStore) restorePriorityStop() error {
	data, err := os.ReadFile(filepath.Join(s.dir, s.state.Identity+".priority-stop.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var stop PriorityPreemption
	if err := decodeWorkerJSON(data, &stop); err != nil {
		return err
	}
	s.state.PriorityStop = &stop
	return nil
}

func (s *workerStore) close() {
	_ = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	_ = s.lock.Close()
}
func (s *workerStore) save() error {
	name := s.stateName
	if name == "" {
		name = "state.json"
	}
	return saveWorkerJSON(s.dir, name, s.state)
}
func decodeWorkerJSON(data []byte, v any) error { return json.Unmarshal(data, v) }
func saveWorkerJSON(dir, name string, v any) error {
	switch value := v.(type) {
	case workerState:
		value.Schema = persistedSchema
		v = value
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, name+".tmp"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(filepath.Join(dir, name+".tmp"), filepath.Join(dir, name)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Inspect the attempt's process group and session, every descendant of those
// members, and escapers recorded earlier: a payload that setsid-spawns a child
// leaves the attempt's group and session, and once its parent exits it is
// reparented to init, so neither PGID, SID nor PPID reach it (#1322). Each
// escaper seen as a descendant is recorded with its kernel birth, and later
// counts (with its own descendants) only while that birth matches, so PID
// reuse never targets an unrelated process. Linux cgroups additionally contain
// escapers whenever a memory cgroup is available; this covers macOS and
// cgroup-less Linux, between inventories a double fork can still escape.
func workerGroupMembers(group int) ([]int, error) {
	if group <= 0 {
		return nil, errors.New("invalid process group")
	}
	rows, err := processInventory()
	if err != nil {
		return nil, fmt.Errorf("inspect process groups: %w", err)
	}
	escapedCustody.Lock()
	defer escapedCustody.Unlock()
	recorded := escapedCustody.groups[group]
	byPID := make(map[int]processRow, len(rows))
	children := map[int][]int{}
	for _, r := range rows {
		byPID[r.pid] = r
		children[r.ppid] = append(children[r.ppid], r.pid)
	}
	owned := map[int]bool{}
	var todo []int
	for _, r := range rows {
		member := r.pgid == group
		if !member {
			session, sessionErr := unix.Getsid(r.pid)
			if sessionErr != nil && !errors.Is(sessionErr, syscall.ESRCH) {
				return nil, sessionErr
			}
			member = sessionErr == nil && session == group
		}
		if member {
			owned[r.pid] = true
			todo = append(todo, r.pid)
		}
	}
	for pid, saved := range recorded {
		if _, live := byPID[pid]; !live || owned[pid] {
			continue
		}
		birth, err := processBirth(pid)
		if errors.Is(err, os.ErrNotExist) || err == nil && birth != saved {
			delete(recorded, pid)
			continue
		}
		if err != nil {
			return nil, err
		}
		owned[pid] = true
		todo = append(todo, pid)
	}
	for i := 0; i < len(todo); i++ {
		for _, child := range children[todo[i]] {
			if owned[child] || child <= 1 {
				continue
			}
			birth, err := processBirth(child)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if recorded == nil {
				recorded = map[int]string{}
				escapedCustody.groups[group] = recorded
			}
			recorded[child] = birth
			owned[child] = true
			todo = append(todo, child)
		}
	}
	var members []int
	for pid := range owned {
		if !byPID[pid].zombie {
			members = append(members, pid)
		}
	}
	sort.Ints(members)
	return members, nil
}

// Escapers recorded per attempt group for this worker process. Recovery seeds
// it from persisted custody births; a confirmed-empty group forgets it.
var escapedCustody = struct {
	sync.Mutex
	groups map[int]map[int]string
}{groups: map[int]map[int]string{}}

func adoptGroupCustody(group int, births map[int]string) {
	escapedCustody.Lock()
	defer escapedCustody.Unlock()
	if escapedCustody.groups[group] == nil {
		escapedCustody.groups[group] = map[int]string{}
	}
	for pid, birth := range births {
		if pid != group && birth != "" {
			escapedCustody.groups[group][pid] = birth
		}
	}
}

func forgetGroupCustody(group int) {
	escapedCustody.Lock()
	defer escapedCustody.Unlock()
	delete(escapedCustody.groups, group)
}

type processRow struct {
	pid, ppid, pgid int
	zombie          bool
}

func processInventory() ([]processRow, error) {
	out, err := processPS("-ax", "-o", "pid=,ppid=,pgid=,stat=")
	if err != nil {
		return nil, err
	}
	var rows []processRow
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 4 {
			return nil, errors.New("invalid process inventory")
		}
		pid, e1 := strconv.Atoi(fields[0])
		ppid, e2 := strconv.Atoi(fields[1])
		pgid, e3 := strconv.Atoi(fields[2])
		if e1 != nil || e2 != nil || e3 != nil {
			return nil, errors.New("invalid process inventory")
		}
		rows = append(rows, processRow{pid: pid, ppid: ppid, pgid: pgid, zombie: strings.HasPrefix(fields[3], "Z")})
	}
	return rows, nil
}

// macOS can return EPERM for a group whose last process is exiting. Treat
// that as disappearance only after a successful inventory proves no live
// members remain; permission errors for surviving processes stay fail-closed.
func signalWorkerGroup(group int, signal syscall.Signal) error {
	return signalWorkerSession(group, signal)
}
func signalWorkerGroupUsing(group int, signal syscall.Signal, kill func(int, syscall.Signal) error, inventory func(int) ([]int, error), delivered ...func()) error {
	err := kill(-group, signal)
	if err == nil && len(delivered) > 0 {
		delivered[0]()
	}
	if err == nil || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	if errors.Is(err, syscall.EPERM) {
		members, inspectErr := inventory(group)
		if inspectErr != nil {
			return errors.Join(err, inspectErr)
		}
		if len(members) == 0 {
			return nil
		}
	}
	return fmt.Errorf("signal process group %d: %w", group, err)
}

// Three observations tolerate transient inspector failures without indefinitely
// delaying result publication. Backoff costs at most 300ms of clock time, plus
// three bounded OS probes; exhaustion retains custody for the actor to retry.
func inspectWorkerGroup(group int, clock Clock) ([]int, error) {
	return inspectWorkerGroupUsing(group, clock, workerGroupMembers)
}
func inspectWorkerGroupUsing(group int, clock Clock, inspect func(int) ([]int, error)) ([]int, error) {
	for attempt := 0; ; attempt++ {
		members, err := inspect(group)
		if err == nil || attempt == 2 {
			return members, err
		}
		next := clock.Now().Add((100 * time.Millisecond) << attempt)
		tick := time.NewTicker(5 * time.Millisecond)
		for clock.Now().Before(next) {
			<-tick.C
		}
		tick.Stop()
	}
}

func waitWorkerGroup(group int, clock Clock) error {
	deadline := clock.Now().Add(5 * time.Second)
	wake := time.NewTicker(5 * time.Millisecond)
	defer wake.Stop()
	for {
		members, err := inspectWorkerGroup(group, clock)
		if err != nil {
			return err
		}
		if len(members) == 0 {
			forgetGroupCustody(group)
			return nil
		}
		if !clock.Now().Before(deadline) {
			return errors.New("job process group survived SIGKILL")
		}
		<-wake.C
	}
}
func (s *workerStore) cleanupOrphan(clock Clock, memoryFiles ...memoryFS) error {
	return s.cleanupOrphanCustody(clock, false, memoryFiles...)
}

func (s *workerStore) inputWriterOnly() bool {
	return s.state.InputWriterPending && s.state.Job != nil && !s.state.hasProcessCustody()
}

func (s workerState) xpuAttempt() bool {
	if s.XPU {
		return true
	}
	if s.Job == nil || s.Job.Spec.Needs.cpuOnly() {
		return false
	}
	return slices.Contains(s.Job.Spec.Needs.Platform.Required, "xpu")
}

// A preparation helper has an explicit outstanding release obligation. Unlike
// an unrelated reused PID in ordinary orphan discovery, a live unidentifiable
// helper group cannot be treated as proof of exit.
func (s *workerStore) cleanupOrphanCustody(clock Clock, requireHelperExit bool, memoryFiles ...memoryFS) (cleanupErr error) {
	if s.nasPrepare.inFlight() {
		return errWorkerReleasePending
	}
	defer func() {
		if cleanupErr == nil {
			s.releaseSharedInputs()
			cleanupErr = s.releaseSharedInputPins()
		}
	}()
	if s.inputWriterOnly() {
		if s.extensionFiles.inFlight() || s.nasPrepare.inFlight() {
			return errWorkerReleasePending
		}
		// The live actor witnessed its writer finish, or this store was
		// reopened after process exit destroyed that in-process writer.
		return nil
	}
	if s.state.Preparation != "" {
		return s.cleanupPreparation(clock)
	}
	var stopIntent *workerState
	if s.state.Job != nil && s.state.Identity != "" {
		data, err := os.ReadFile(filepath.Join(s.dir, s.state.Identity+".stop.json"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			var intent workerState
			if err := decodeWorkerJSON(data, &intent); err != nil {
				return err
			}
			if intent.Identity != s.state.Identity {
				return errors.New("mismatched stop custody")
			}
			stopIntent = &intent
			s.state.StopAt, s.state.UserCancel = intent.StopAt, intent.UserCancel
		}
	}
	// Native members use the ordinary attempt record, written before each exec
	// gate opens. argv/environment markers may disappear (including env -i),
	// so authenticate surviving PIDs by their kernel birth identity instead.
	if s.state.Job != nil && s.state.Identity != "" {
		data, err := os.ReadFile(filepath.Join(s.dir, "attempt-"+s.state.Identity+".json"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			var st workerState
			if err := decodeWorkerJSON(data, &st); err != nil {
				return err
			}
			if st.Identity != s.state.Identity || s.state.PID != 0 && st.PID != s.state.PID {
				return errors.New("mismatched attempt process custody")
			}
			if st.Groups != nil || st.Cgroup != "" {
				if st.StopGrace == 0 {
					st.StopGrace = s.state.StopGrace
				}
				// Ordinary commands record stop delivery separately; read it before
				// group recovery so a restart cannot renew grace or forget cancel.
				if stopIntent != nil {
					st.StopAt, st.UserCancel = stopIntent.StopAt, stopIntent.UserCancel
				}
				st.XPU = st.XPU || s.state.xpuAttempt()
				if !s.state.Job.Spec.Needs.cpuOnly() && !st.XPU {
					if st.UserCancel {
						if err := s.drainCancelledNativeMain(&st, clock, memoryFiles...); err != nil {
							return err
						}
					}
					// Only native cancellation establishes a separate sidecar phase.
					// An ordinary command's delivered cancel must not gain another
					// TERM or wait, even when shared inputs gave it group custody.
					if !st.UserCancel || st.SidecarStopAt != nil {
						if err := gracefulRecoveredGroups(&st, clock, func() error { return saveWorkerJSON(s.dir, "attempt-"+s.state.Identity+".json", st) }, memoryFiles...); err != nil {
							return err
						}
					}
				}
				return cleanupAttemptGroups(st, clock, memoryFiles...)
			}
		}
	}
	if s.state.PID <= 0 || s.state.Identity == "" {
		if s.state.Result != nil && s.state.Result.ReleasePending {
			return errors.New("attempt cleanup custody unavailable; release pending")
		}
		return nil
	}
	members, err := workerGroupMembers(s.state.PID)
	if err != nil {
		return err
	}
	owned := false
	for _, pid := range members {
		out, err := processPS("eww", "-p", strconv.Itoa(pid), "-o", "command=")
		if err != nil {
			var e *exec.ExitError
			if errors.As(err, &e) && e.ExitCode() == 1 {
				continue
			}
			return fmt.Errorf("inspect orphan identity: %w", err)
		}
		if strings.Contains(string(out), "myce-supervisor-"+s.state.Identity) || strings.Contains(string(out), "MYCE_PROCESS_ID="+s.state.Identity) {
			owned = true
			break
		}
	}
	if s.state.Job != nil && len(members) > 0 && !owned {
		if s.state.Result != nil && s.state.Result.ReleasePending {
			return errors.New("attempt process group identity unconfirmed; release pending")
		}
		return nil // Preserve a live command whose identity does not match.
	}
	var memory *memoryAttempt
	if s.state.Cgroup != "" {
		prefix := "engine-"
		if s.state.Job != nil {
			prefix = "attempt-"
		}
		if filepath.Base(s.state.Cgroup) != prefix+s.state.Identity {
			return errors.New("mismatched cgroup custody")
		}
		if _, err := os.Stat(s.state.Cgroup); err == nil {
			var fs memoryFS = osMemoryFS{}
			if len(memoryFiles) > 0 {
				fs = memoryFiles[0]
			}
			memory = &memoryAttempt{fs: fs, path: s.state.Cgroup}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if requireHelperExit && !owned && len(members) > 0 {
		return errors.New("helper process group identity unconfirmed; release pending")
	}
	if !owned && memory == nil {
		return nil
	}
	if s.state.xpuAttempt() {
		return cleanupAttemptGroups(workerState{XPU: true, Identity: s.state.Identity, Cgroup: s.state.Cgroup,
			Groups: map[int]map[int]string{s.state.PID: nil}}, clock, memoryFiles...)
	}
	if (s.state.Accelerator || s.state.Job != nil && !s.state.Job.Spec.Needs.cpuOnly()) && !s.state.UserCancel {
		group := s.state.PID
		if !owned {
			group = 0 // Only the cgroup is authenticated, never signal a reused PGID.
		}
		if err := gracefulRecoveredGroup(group, clock, &s.state.StopAt, s.state.StopGrace, s.save, memory); err != nil {
			return err
		}
	}
	if owned {
		if err = signalWorkerGroup(s.state.PID, syscall.SIGKILL); err != nil {
			return err
		}
	}
	if !owned {
		return memory.cleanup(clock)
	}
	return errors.Join(waitWorkerGroup(s.state.PID, clock), memory.cleanup(clock))
}

func (s *workerStore) releaseSharedInputs() {
	if s.sharedRelease != nil {
		s.sharedRelease()
	}
}

func cleanupAttemptGroups(st workerState, clock Clock, memoryFiles ...memoryFS) error {
	if st.XPU {
		// Recovery has process custody but no kernel-idle evidence. Wait for
		// real exit, including detached children, before reusing the device.
		for group := range st.Groups {
			members, err := inspectWorkerGroup(group, clock)
			if err != nil {
				return err
			}
			if len(members) != 0 {
				return errWorkerReleasePending
			}
		}
	}
	if st.Cgroup != "" {
		if filepath.Base(st.Cgroup) != "attempt-"+st.Identity {
			return errors.New("mismatched attempt cgroup custody")
		}
		if _, err := os.Stat(st.Cgroup); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			var fs memoryFS = osMemoryFS{}
			if len(memoryFiles) > 0 {
				fs = memoryFiles[0]
			}
			memory := &memoryAttempt{fs: fs, path: st.Cgroup}
			if st.XPU {
				if alive, err := memory.populated(); err != nil || alive {
					return errors.Join(errWorkerReleasePending, err)
				}
			}
			if err := memory.cleanup(clock); err != nil {
				return err
			}
		}
	}
	for group, births := range st.Groups {
		adoptGroupCustody(group, births)
		members, err := inspectWorkerGroup(group, clock)
		if err != nil {
			return err
		}
		owned := false
		for _, pid := range members {
			if births[pid] == "" {
				continue
			}
			birth, err := processBirth(pid)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			owned = owned || birth == births[pid]
		}
		if len(members) != 0 && !owned {
			return errors.New("attempt process group identity unconfirmed; release pending")
		}
		if owned {
			if err := signalWorkerGroup(group, syscall.SIGKILL); err != nil {
				return err
			}
		}
		if err := waitWorkerGroup(group, clock); err != nil {
			return err
		}
	}
	return nil
}
func attemptCheckpoint(j Job) string {
	return filepath.Join(j.Checkpoint, fmt.Sprintf("attempt-%d", j.Attempt))
}

var errInvalidCheckpointGeneration = errors.New("invalid checkpoint generation")

func checkpointProgress(dir string) (int64, error) {
	return scanCheckpointProgress(dir, false)
}
func scanCheckpointProgress(dir string, jobRoot bool) (int64, error) {
	return scanCheckpointProgressWalk(dir, jobRoot, filepath.WalkDir)
}

func scanCheckpointProgressWalk(dir string, jobRoot bool, walk func(string, fs.WalkDirFunc) error) (int64, error) {
	return scanCheckpointProgressContext(context.Background(), dir, jobRoot, walk, false)
}

func scanCheckpointProgressContext(ctx context.Context, dir string, jobRoot bool, walk func(string, fs.WalkDirFunc) error, boundedJSON bool) (int64, error) {
	latest := int64(-1)
	err := walk(dir, func(path string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Outputs are not checkpoints. Prune before Info or enumeration so
		// worker and queue lifecycle discovery never reads the output tree.
		if filepath.Dir(path) == dir && e.IsDir() && e.Name() == "output" {
			return filepath.SkipDir
		}
		if jobRoot && filepath.Dir(path) == dir && e.IsDir() && strings.HasPrefix(e.Name(), "attempt-") {
			return filepath.SkipDir
		}
		if strings.HasSuffix(e.Name(), ".tmp") {
			if e.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if e.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("checkpoint symlink is unsupported: %s", path)
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			latest = max(latest, 0) // Unsequenced legacy saves rank below every generation.
			if strings.HasSuffix(e.Name(), ".json") {
				var save map[string]json.RawMessage
				if !boundedJSON {
					data, err := os.ReadFile(path)
					if err != nil {
						return err
					}
					if json.Unmarshal(data, &save) != nil {
						save = nil
					}
				} else if err := readCheckpointJSON(path, &save); err != nil {
					// Other JSON payloads need not use the generation format.
					var syntax *json.SyntaxError
					var shape *json.UnmarshalTypeError
					if !errors.As(err, &syntax) && !errors.As(err, &shape) {
						return err
					}
					save = nil
				}
				if save["myce_checkpoint"] != nil {
					var metadata map[string]json.RawMessage
					if json.Unmarshal(save["myce_checkpoint"], &metadata) == nil && metadata["generation"] != nil {
						var generation int64
						if err := json.Unmarshal(metadata["generation"], &generation); err != nil || generation <= 0 {
							return fmt.Errorf("%w: %s", errInvalidCheckpointGeneration, path)
						}
						latest = max(latest, generation)
					}
				}
			}
		}
		return nil
	})
	return latest, err
}

type checkpointCopySource struct {
	path       string
	generation int64
	attempt    int
	tied       bool
}

func selectCheckpointCopySource(j Job) (checkpointCopySource, error) {
	entries, err := os.ReadDir(j.Checkpoint)
	if err != nil {
		return checkpointCopySource{}, err
	}
	source := j.Checkpoint
	newest, err := scanCheckpointProgress(j.Checkpoint, true)
	if err != nil {
		return checkpointCopySource{}, err
	}
	newestAttempt := 0
	tied := false
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "attempt-") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimPrefix(e.Name(), "attempt-"))
		if err != nil || n >= j.Attempt {
			continue
		}
		dir := filepath.Join(j.Checkpoint, e.Name())
		progress, err := checkpointProgress(dir)
		if err != nil {
			return checkpointCopySource{}, err
		}
		if progress >= 0 && progress == newest {
			tied = true
		}
		if progress >= 0 && (progress > newest || (progress == newest && n > newestAttempt)) {
			tied = tied && progress == newest
			newest = progress
			newestAttempt = n
			source = dir
		}
	}
	return checkpointCopySource{path: source, generation: newest, attempt: newestAttempt, tied: tied}, nil
}

func prepareCheckpoint(j Job) (string, error) {
	return prepareCheckpointCopy(j, io.Copy)
}
func prepareCheckpointCopy(j Job, copyFile func(io.Writer, io.Reader) (int64, error)) (string, error) {
	return prepareCheckpointCopySync(j, copyFile, syncWorkerDir)
}

func prepareCheckpointCopySync(j Job, copyFile func(io.Writer, io.Reader) (int64, error), syncDir func(string) error) (string, error) {
	// A relative path would resolve against the process working directory.
	if !filepath.IsAbs(j.Checkpoint) {
		return "", fmt.Errorf("checkpoint path %q is not absolute", j.Checkpoint)
	}
	if err := ensureCheckpointParent(j.Checkpoint); err != nil {
		return "", fmt.Errorf("checkpoint root unavailable: %w", err)
	}
	if err := os.MkdirAll(j.Checkpoint, 0700); err != nil {
		return "", err
	}
	if j.legacyModelSource != nil {
		source, err := selectCheckpointCopySource(j)
		if err != nil {
			return "", err
		}
		if source != *j.legacyModelSource {
			return "", errors.New("checkpoint source changed during model staging; retry")
		}
	}
	dest := attemptCheckpoint(j)
	prepared := int64(-1)
	if _, err := os.Stat(dest); err == nil {
		progress, err := checkpointProgress(dest)
		if err != nil {
			return dest, err
		}
		if progress >= 0 && !belowCheckpointFloor(&j, progress) {
			if j.legacyModelSource != nil && progress > j.legacyModelSource.generation {
				name := slices.Sorted(maps.Keys(j.Spec.ModelSnapshots))[0]
				return dest, &ModelSnapshotResumeMissing{Name: name}
			}
			if j.legacyModelSource == nil || progress == j.legacyModelSource.generation {
				// A prepared retry must not overwrite its own durable saves.
				return dest, nil
			}
		}
		prepared = progress
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	var selected checkpointCopySource
	if j.legacyModelSource != nil {
		selected = *j.legacyModelSource
	} else {
		var err error
		selected, err = selectCheckpointCopySource(j)
		if err != nil {
			return "", err
		}
	}
	source, newest := selected.path, selected.generation
	if observed := max(newest, prepared); belowCheckpointFloor(&j, observed) {
		return "", &CheckpointFloorMissing{Required: checkpointResumeFloor(&j), Observed: observed}
	}
	// Publish the whole copy together: a manifest must not outrank missing payloads.
	staging, err := os.MkdirTemp(j.Checkpoint, ".myce-prepare-*.tmp")
	if err != nil {
		return "", err
	}
	directories := []string{}
	if source != "" {
		err = filepath.WalkDir(source, func(path string, e os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if strings.HasSuffix(e.Name(), ".tmp") {
				if e.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if source == j.Checkpoint && e.IsDir() && path != source && strings.HasPrefix(e.Name(), "attempt-") {
				return filepath.SkipDir
			}
			rel, err := filepath.Rel(source, path)
			if err != nil {
				return err
			}
			target := filepath.Join(staging, rel)
			if e.IsDir() {
				directories = append(directories, target)
				return os.MkdirAll(target, 0700)
			}
			if e.Type()&os.ModeSymlink != 0 {
				return fmt.Errorf("checkpoint symlink is unsupported: %s", path)
			}
			info, err := e.Info()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("checkpoint is not a regular file: %s", path)
			}
			in, err := os.Open(path)
			if err != nil {
				return err
			}
			defer in.Close()
			out, err := os.OpenFile(target+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			// File-to-file io.Copy can use copy_file_range on Linux, whose
			// source faults can be returned as destination "write" errors.
			// Stream through Reader/Writer only so errno and custody retain
			// the actual failing read or write syscall and source path.
			copied, copyErr := copyFile(struct{ io.Writer }{out}, struct{ io.Reader }{in})
			err = copyErr
			if err == nil && copied < info.Size() {
				err = &os.PathError{Op: "read", Path: path, Err: io.ErrUnexpectedEOF}
			}
			if err == nil {
				err = out.Sync()
			}
			ce := out.Close()
			if err == nil {
				err = ce
			}
			if err != nil {
				return err
			}
			if err = os.Rename(target+".tmp", target); err != nil {
				return err
			}
			return nil // Staging is unpublished; sync each directory once below.
		})
	}
	if err == nil {
		progress, readErr := scanCheckpointProgress(source, source == j.Checkpoint)
		if readErr != nil {
			err = readErr
		} else if progress != newest {
			err = errors.New("checkpoint changed during preparation; retry")
		}
	}
	if err == nil {
		// Children before parents; every directory entry is durable before publication.
		sort.Slice(directories, func(i, k int) bool { return len(directories[i]) > len(directories[k]) })
		for _, dir := range directories {
			if err = syncDir(dir); err != nil {
				break
			}
		}
		if len(directories) == 0 {
			err = syncDir(staging)
		}
	}
	if err == nil {
		if prepared >= 0 {
			// The attempt has a stale prepared copy. Preserve it under an
			// ignored name after the replacement has been fully staged.
			var retired string
			retired, err = os.MkdirTemp(j.Checkpoint, ".myce-stale-*.tmp")
			if err == nil {
				err = renameStoragePath(context.Background(), dest, filepath.Join(retired, "checkpoint"))
			}
			if err == nil {
				err = syncDir(retired)
			}
		}
	}
	if err == nil {
		err = renameStoragePath(context.Background(), staging, dest)
	}
	if err == nil {
		err = syncDir(j.Checkpoint)
	}
	return dest, err
}

func workerCheckpointAvailable(root string, progress func()) error {
	if root == "" {
		return nil
	}
	info, err := os.Stat(root)
	progress()
	if err != nil {
		logStorageProbeFailure("stat", err)
		return err
	}
	if !info.IsDir() {
		return errors.New("checkpoint root is not a directory")
	}
	// One fixed per-host file, rewritten in place and never removed (#1545).
	return probeStorageFile(storageProbePath(root, ".myce-probe-", "worker"), plainStorageProbeOps(progress))
}

func syncWorkerDir(dir string) error {
	return syncCheckpointDirectory(dir, checkpointCIFS, (*os.File).Sync)
}

func syncCheckpointDirectory(dir string, filesystem func(*os.File) (bool, error), syncFile func(*os.File) error) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	// Linux CIFS directory fsync is a dummy operation; file flushes remain required.
	if cifs, err := filesystem(f); err == nil && cifs {
		return nil
	}
	return syncFile(f)
}

// Recovery authenticates every surviving group before sending any signal. A
// persisted deadline prevents worker restarts from renewing or resending TERM.
func gracefulRecoveredGroups(st *workerState, clock Clock, persist func() error, memoryFiles ...memoryFS) error {
	var memory *memoryAttempt
	if st.Cgroup != "" {
		if filepath.Base(st.Cgroup) != "attempt-"+st.Identity {
			return errors.New("mismatched attempt cgroup custody")
		}
		if _, err := os.Stat(st.Cgroup); err == nil {
			var fs memoryFS = osMemoryFS{}
			if len(memoryFiles) > 0 {
				fs = memoryFiles[0]
			}
			memory = &memoryAttempt{fs: fs, path: st.Cgroup}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	for group, births := range st.Groups {
		members, err := inspectWorkerGroup(group, clock)
		if err != nil {
			return err
		}
		owned := len(members) == 0
		for _, pid := range members {
			if births[pid] == "" {
				continue
			}
			birth, err := processBirth(pid)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			owned = owned || birth == births[pid]
		}
		if !owned {
			return errors.New("attempt process group identity unconfirmed; release pending")
		}
	}
	first := st.StopAt == nil
	if first {
		deadline := clock.Now().Add(acceleratorStopGrace(st.StopGrace))
		st.StopAt = &deadline
		if err := persist(); err != nil {
			return err
		}
	}
	// TERM is idempotent. A crash after deadline persistence but before signal
	// dispatch must not let cancellation recovery skip helper TERM entirely.
	if first || st.UserCancel {
		groups := map[int]bool{}
		for group := range st.Groups {
			groups[group] = true
			if err := signalWorkerGroup(group, syscall.SIGTERM); err != nil {
				return err
			}
		}
		if err := memory.termOutsideGroups(groups); err != nil {
			return err
		}
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for clock.Now().Before(*st.StopAt) {
		alive, err := memory.populated()
		if err != nil {
			return err
		}
		for group := range st.Groups {
			members, err := workerGroupMembers(group)
			if err != nil {
				return err
			}
			alive = alive || len(members) > 0
		}
		if !alive {
			return nil
		}
		<-tick.C
	}
	return nil
}

func gracefulRecoveredGroup(group int, clock Clock, deadline **time.Time, grace time.Duration, persist func() error, memories ...*memoryAttempt) error {
	var memory *memoryAttempt
	if len(memories) > 0 {
		memory = memories[0]
	}
	groups := map[int]bool{}
	if group > 0 {
		groups[group] = true
	}
	if *deadline == nil {
		at := clock.Now().Add(acceleratorStopGrace(grace))
		*deadline = &at
		if err := persist(); err != nil {
			return err
		}
		if group > 0 {
			if err := signalWorkerGroup(group, syscall.SIGTERM); err != nil {
				return err
			}
		}
		if err := memory.termOutsideGroups(groups); err != nil {
			return err
		}
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for clock.Now().Before(**deadline) {
		var members []int
		if group > 0 {
			var err error
			members, err = workerGroupMembers(group)
			if err != nil {
				return err
			}
		}
		outside, err := memory.outsideGroups(groups, false)
		if err != nil {
			return err
		}
		if len(members) == 0 && !outside {
			return nil
		}
		<-tick.C
	}
	return nil
}
