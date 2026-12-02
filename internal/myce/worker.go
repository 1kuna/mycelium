package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Ordinary builds use the real NAS preparation; package fixtures replace it
// before workers start. A worker override still exercises storage faults.
var workerCheckpointPrepare = prepareCheckpoint

// StateDir holds the worker lock, execution identity, logs and pending results.
// An empty StateDir uses the current user's cache, keyed by queue and machine.
type Worker struct {
	JoiningNetwork       *JoiningNetworkStatus
	custodianMemoryStop  bool
	compactNativeLaunch  bool            // Queue capability from check-in, inherited by the attempt owner.
	launchTiming         *launchRecorder // Set only on the attempt runner copy.
	cleanupFS            workerDataFS    // nil uses the real filesystem; tests inject unlink/sync faults.
	ephemeralProbe       func() error    // test-only capability seam; production always probes the kernel.
	storageHealth        *hostHealthMonitor
	hygieneCollector     *workerHygieneCollector
	HostHealthSource     func(context.Context) (HostHealthReading, error)
	diskBudgetWire       *workerDiskBudgetWire
	ownerFreezeWire      *atomic.Bool
	toolReport           *workerToolReport // Serial check-in negotiation, shared by value copies.
	nasInspection        *workerNASInspection
	storageObserver      *storageObserver
	hostMemorySamples    map[attemptKey]hostMemorySample
	DiskProbe            func(string) (DiskReading, error)
	diskSampler          *workerDiskSampler
	diskBudget           *workerDiskBudget
	compilerCache        *workerCompilerCache
	rootMonitor          *workerRootMonitor
	MountRoots           func(context.Context) ([]string, error)
	AcceleratorStopGrace time.Duration
	Enrollment           bool
	DeviceSettings       []DeviceInstall

	// Set only by the installed-service command path, never ordinary join.
	ServiceConfig *ServiceConfig
	// Internal installed-service entry point; never inherited by payloads.
	Custodian string
	fleet     *workerFleetRuntime

	FaultProcessSource      func(map[int]string) ([]int, error)
	FaultHostSource         func() (map[string]string, []string)
	SignalEvidenceSource    func(SignalCapture) *SignalEvidence
	DeviceFaultSource       DeviceFaultSource
	DeviceHealthProbe       DeviceHealthProbe
	DeviceHealthReportProbe DeviceHealthReportProbe
	DeviceFaultMatchers     map[string]DeviceFaultMatcher
	faults                  *deviceQuarantine
	faultSince              time.Time       // Worker start, the ordinary kernel scan cutoff (#595).
	faultTakeover           []teardownMark  // Recent durable receipts of recovered custodians.
	faultPending            []KernelLogLine // Matched faults too recent to rule out teardown.
	faultTeardowns          map[string][]time.Time
	faultRecovery           map[string]deviceRecoveryObservation
	faultHealth             map[string]deviceHealthObservation
	faultRejected           map[string]deviceHealthObservation
	faultHealthAfter        time.Time // A monitoring gap invalidates older in-flight health readings.
	faultHealthDue          map[string]deviceHealthDue
	InventoryProbe          func(context.Context) ([]MachineDevice, error)
	CPUIsolationProbe       func(context.Context) error
	cpuRuntimeProbe         *MachineProbe // Runtime/OS seam; tests still exercise real verification rules.
	selectedDevice          *MachineDevice
	selectedDevices         []MachineDevice // Every card of a multi-card attempt.
	cpuIsolation            bool
	inventoryAllowance      []string
	inventoryReason         string
	// Synthetic harness seam; nil keeps physical native GPU resolution.
	nativeGPUDeviceProbe func(Worker, map[string]string) ([]string, error)

	DailyUse       bool
	Laptop         bool
	Desktop        bool
	OwnerSignals   OwnerSignalSource
	sleepSource    workerSleepSource
	power          *workerPower
	awake          *workerAwake
	availability   *availabilityMonitor
	FileCacheRoot  string
	FileCacheLimit int64
	fileCache      *FileCache
	sharedInputs   *SharedInputCache
	modelSnapshots *SharedInputCache // Budgeted by CacheLimit, not FileCacheLimit.
	modelIndex     *modelSnapshotIndex
	// Model hub for declared snapshots this host lacks; empty uses HF_ENDPOINT,
	// else the public hub.
	ModelHubURL             string
	fileCheckpoints         bool
	ExtensionRoot           string
	JobFileRoot             string
	extensionFingerprint    string
	RequireMemoryCeilings   bool
	jointMemoryCommand      func(context.Context, ...string) error // Test seam for the native manager.
	memoryCeilings          *memoryCeilings
	sharedExecutionCeilings *memoryCeilings
	sharedCPUDev            bool
	devEnvironmentSizing    bool // Dev session: size the environment cache from need (#1540).
	SharedPressureSource    func(context.Context) (SharedHostPressure, error)
	processMemory           *processMemoryProbe                   // Without cgroups only.
	cudaMemoryQuery         func(context.Context) ([]byte, error) // Nil queries the driver; tests inject readings.
	MemorySwapMaxBytes      int64
	GPUTelemetryHelper      string // Operator-owned optional read-only telemetry executable.
	nativeListenerProbe     func(port string, group int) error

	LogRetention time.Duration
	// Zero uses DefaultExtensionRetention; negative keeps every registration.
	ExtensionRetention time.Duration
	Unit               string

	SuperviseProcess bool
	// Restart ends a foreground worker the way an installed service stop does:
	// commands stop, result publication stops, and unpublished results stay in
	// the attempt spool for the restarted worker's same session (#2166). Run's
	// stop context requests planned leave while the queue remains responsive.
	Restart context.Context

	checkpointPrepare func(Job) (string, error) // Filesystem fault seam.
	checkpointRemove  func(string) error        // Refused-copy cleanup fault seam.
	control           *processControl
	cancelStart       context.CancelFunc
	controlLatency    *workerControlLatency
	launchCtx         context.Context // Exact attempt/preparation owner; cancels handshake waits.
	serviceStop       context.Context // Local shutdown cancels observation/I/O, not durable cleanup.
	batchAdmission    func(context.Context, HostLaunch) error
	// The worker ledger without one attempt: others' charges and pending growth.
	hostChargesExcept     func(attemptKey) (charge, pending float64)
	stopAdmission         func()
	DeviceBinding         string
	EnvironmentSourceRoot string
	EnvironmentRoot       string
	EnvironmentLimit      int64
	environmentCache      *EnvironmentCache
	environmentSizeLimit  func(string) (int64, error) // Test seam for cache filesystem headroom.
	environmentRun        func(context.Context, []string, string, []string, io.Writer, io.Writer) error
	// Test seams for deterministic filesystem faults and audited fake engines.
	beforeModelCopy      func(context.Context)
	modelEngine          func(Model) Engine
	CopyParallel         int
	CacheRoot, ModelRoot string
	// Operator-owned local runtime/model grants; never derived from run.env.
	NativeReadRoots             []string
	NativeExecuteRoots          []string
	nativeMetricCgroups         []string // Trusted attempt-member cgroups only.
	nativeSharedInputs          []string // Verified executable shared inputs, never authored paths.
	nativeModelInputs           []string // Verified model data: reads only, including custom-code sources.
	nativeEphemeral             bool
	nativeCI                    bool // Current attempt declared isolation: ci (#1298).
	CacheLimit                  int64
	SecretRoot                  string
	ModelConfig                 ModelConfig
	ModelListen, ModelAdvertise string
	Client                      Client
	Machine                     Machine
	Interval                    time.Duration
	Clock                       Clock
	StateDir                    string
	CheckpointRoot              string
	HostMemorySource            MemorySource
	hostRawMemorySource         MemorySource
	HostMemoryReserveGB         float64
	MemorySource                MemorySource
	MemoryMeasured              bool
	FixedAcceleratorMemory      bool
	batchMemory                 *atomic.Uint64
	custodianIsolation          func(string) (string, error)        // Test seam for native manager membership only.
	custodianAbsent             func(context.Context, string) error // Test seam for exact native manager absence.
	custodianBirth              func(int) (string, error)           // Test seam for exact detached helper identity.
}
type workerFinish struct {
	result Result
	err    error
}
type process struct {
	clock            Clock
	shadowMemory     shadowFootprintSampler
	custodian        *attemptCustodian
	cancelStart      context.CancelFunc // Immutable; cancel before taking a launch-held mutex.
	stopAdmission    func()
	resources        *resourceObserver
	saveStopIntent   func(*time.Time, bool) error
	savePriorityStop func(*PriorityPreemption) error
	priorityStop     *PriorityPreemption
	outcome          memberOutcome
	exitObservation  nativeExitObservation
	saveOutcome      func(memberOutcome) error
	saveCustody      func() error
	refreshCustody   func() error
	custodyAt        time.Time

	machine            string
	native             *nativeGroup
	memory             *memoryAttempt // Plain command cgroup; carries live device samples.
	rssMemory          atomic.Pointer[processResidentSample]
	mu                 sync.Mutex
	job                Job
	cmd                *exec.Cmd
	birth              string // Recorded at launch; never adopt a subsequently reused PID.
	done               chan workerFinish
	checkpointStopDir  string
	stopAt             *time.Time
	stopped            bool
	polite             bool
	ownerFreezePending bool
	ownerActiveSince   time.Time
	ownerFrozen        bool
	ownerStop          string
	moveReason         MoveReason
	moveSave           bool
	xpu                bool
	stopGroup          bool
	userCancel         bool
	shutdown           bool // Tags delivered service stops, including checkpoint handlers exiting zero.
	stopGrace          time.Duration
	killed             bool
	// Injected-clock time of the first stop request: teardown evidence (#595).
	stopRequested time.Time
}

// Save exact-attempt intent before delivery. Result goroutines read only the
// process copy under p.mu; restart recovery reads the durable worker/daemon copy.
func (p *process) recordPriorityStop(s *workerStore, stop *PriorityPreemption) error {
	if stop == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if s != nil {
		s.state.PriorityStop = stop
		if err := s.save(); err != nil {
			return err
		}
	}
	if p.priorityStop != nil {
		return nil
	}
	if s == nil {
		if p.savePriorityStop == nil {
			return errors.New("priority stop receipt unavailable")
		}
		if err := p.savePriorityStop(stop); err != nil {
			return err
		}
	}
	p.priorityStop = stop
	return nil
}

func (p *process) cancelStarting() {
	if p.cancelStart != nil {
		p.cancelStart()
	}
}

// workerStop is one stop of a local process. Queue directives, local moves,
// owner return, wall time and service shutdown all deliver through deliver.
type workerStop struct {
	grace      time.Duration
	kill       bool
	userCancel bool
	save       bool       // ask a local_files job to save at its next safe point
	reason     MoveReason // the move cause; "" without save is a plain stop
	service    bool       // the worker service is shutting down, not this attempt
}

func (p *process) deliver(now time.Time, s workerStop) {
	if s.service && p.custodian != nil {
		return // The service owns the connection, not this detached execution.
	}
	p.cancelStarting()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deliverLocked(now, s)
}

func (p *process) localMoveGrace() time.Duration {
	if g := measuredMoveGrace(&p.job); g > 0 {
		return g
	}
	if p.job.Spec.Resumable || !p.job.Spec.Needs.cpuOnly() {
		return legacyMoveControlWindow
	}
	return 0
}

func (p *process) deliverLocked(now time.Time, s workerStop) {
	if p.stopAdmission != nil {
		p.stopAdmission()
	}
	grace, kill := s.grace, s.kill
	if p.xpu && (s.userCancel || p.userCancel) {
		// A cancel is not a stop group, so stopLocked's accelerator grace does
		// not cover it. An XPU kernel has no safe point we can prove: give it
		// the full stop grace from the first request, however short a later
		// deadline is.
		first := now
		if !p.stopRequested.IsZero() {
			first = p.stopRequested
		}
		grace = max(grace, first.Add(StopGrace).Sub(now))
		kill = kill && grace <= 0
	}
	if s.service || s.userCancel || s.reason == "" && !s.save {
		p.shutdown = p.shutdown || s.service
		p.userCancel = p.userCancel || s.userCancel
		p.moveReason, p.moveSave = "", false
		p.stopGroup = (s.service || p.job.ID != "") && !p.job.Spec.Needs.cpuOnly() && !p.userCancel
		p.stopLocked(now, grace, kill && !s.service)
		return
	}
	if p.userCancel {
		return
	}
	if s.reason != "" {
		p.moveReason = s.reason
	}
	p.polite = p.polite || s.reason == moveUnavailable
	p.stopGroup = p.ownerStop == ownerPressureStop || p.job.ID != "" && !p.job.Spec.Needs.cpuOnly()
	save := s.save && p.job.Spec.localFiles() && (p.custodian == nil || p.custodian.snapshot().SaveAndExit)
	p.moveSave = save
	if save {
		kill = false
		if p.custodian == nil && !p.stopped {
			measured, err := p.recordCheckpointStop()
			if err != nil {
				return // Retry before TERM so the final save cannot race publication.
			}
			grace = measured
			if grace == 0 {
				grace = measuredMoveGrace(&p.job)
			}
		}
		// The first save has no measured cost yet. Let the checkpoint
		// helper exit cooperatively; upload after exit is outside this grace.
		if grace <= 0 || p.custodian != nil {
			grace = checkpointExitGrace
		} else {
			// SaveSeconds measures local I/O. TERM still has to reach a safe
			// boundary, and the preceding save's ack can arrive on a separate
			// control turn. Allow one poll window before charging that I/O time.
			grace = min(grace, math.MaxInt64-workerEventPollWindow) + workerEventPollWindow
		}
		if p.stopped {
			return // The first delivery owns the grace, including an unmeasured save.
		}
	}
	// A planned XPU move may ask the payload to save at its own safe point.
	// We have no kernel-idle proof that could authorize a forced kill.
	if p.xpu {
		grace, kill = checkpointExitGrace, false
	}
	p.stopLocked(now, grace, kill)
}

func (p *process) enforceGrace(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopAt != nil && !now.Before(*p.stopAt) {
		p.stopLocked(now, 0, true)
	}
}

// Refresh escaper custody while the attempt runs, so a setsid child whose
// parent exits before the stop is still known by birth (#1322). The cadence
// matches the Darwin CPU tree sample; each refresh is one ps inventory.
func (p *process) refreshEscapers(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refreshCustody == nil || p.killed || now.Sub(p.custodyAt) < attemptStorageSamplePeriod {
		return
	}
	p.custodyAt = now
	_ = p.refreshCustody() // A failed refresh keeps the prior custody; stop rechecks.
}

func (p *process) stopLocked(now time.Time, grace time.Duration, kill bool) {
	if p.custodian != nil {
		p.custodian.stopLocked(p, now, grace, kill)
		return
	}
	if p.stopAdmission != nil {
		p.stopAdmission()
	}
	if p.stopRequested.IsZero() {
		p.stopRequested = now
	}
	immediateMemoryKill := kill && (p.outcome.RSSLimit.pool() != "" || p.ownerStop == ownerPressureStop)
	if grace >= 0 && !immediateMemoryKill && !p.moveSave && (p.stopGroup || p.native != nil && !p.job.Spec.Needs.cpuOnly()) {
		if kill {
			grace = p.stopGrace
		}
		grace = min(acceleratorStopGrace(grace), acceleratorStopGrace(p.stopGrace))
		deadline := now.Add(grace)
		if p.stopped && p.stopAt != nil && p.stopAt.Before(deadline) {
			deadline = *p.stopAt
		}
		grace = max(0, deadline.Sub(now))
		kill = grace == 0
	}

	if grace >= 0 && p.saveStopIntent != nil && !p.job.Spec.Needs.cpuOnly() {
		deadline := now.Add(grace)
		if p.stopAt != nil && p.stopAt.Before(deadline) {
			deadline = *p.stopAt
		}
		_ = p.saveStopIntent(&deadline, p.userCancel)
	}
	if !kill && !p.resumeOwnerLocked() {
		return // Keep the stop pending until the owned tree can receive TERM.
	}
	if p.native != nil {
		p.native.stopLocked(now, grace, kill)
		return
	}
	if p.cmd == nil {
		return
	}
	if kill {
		if !p.killed {
			p.killed = p.signalLocked(syscall.SIGKILL)
		}
		return
	}
	deadline := now.Add(grace)
	if grace >= 0 && (p.stopAt != nil && deadline.Before(*p.stopAt) || p.stopped && p.stopAt == nil) {
		p.stopAt = &deadline
	}
	if !p.stopped {
		if !p.signalLocked(syscall.SIGTERM) {
			return
		}
		if grace >= 0 {
			p.stopAt = &deadline
		}
		p.stopped = true
	}
}

// A helper may exit before main (or main before a helper) after group TERM.
// Neither exit authorizes cleanup KILL before the shared injected-clock deadline.
func (p *process) waitStopGrace(clock Clock, group, anchor int) {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		p.mu.Lock()
		waiting := p.stopGroup && p.stopped && !p.killed && p.stopAt != nil
		p.mu.Unlock()
		if !waiting {
			return
		}
		members, err := workerGroupMembers(group)
		populated, populationErr := false, error(nil)
		if p.native != nil {
			populated, populationErr = p.native.memory.outsideGroups(map[int]bool{group: true}, false)
		}
		if err == nil && populationErr == nil && !populated && (len(members) == 0 || len(members) == 1 && members[0] == anchor) {
			return
		}
		p.enforceGrace(clock.Now())
		<-tick.C
	}
}

func (p *process) signalLocked(signal syscall.Signal) bool {
	return p.signalLockedUsing(signal, func(delivered func()) error {
		return signalWorkerSession(p.cmd.Process.Pid, signal, delivered)
	})
}

func (p *process) signalLockedUsing(signal syscall.Signal, deliver func(func()) error) bool {
	p.exitObservation.mu.Lock()
	defer p.exitObservation.mu.Unlock()
	if p.exitObservation.exit != nil {
		p.outcome.Exit = p.exitObservation.exit
	}
	exited := p.outcome.Exit != nil
	if exited && !p.stopGroup {
		return true
	}
	if p.saveCustody != nil {
		if err := p.saveCustody(); err != nil {
			return false
		}
	}
	err := deliver(func() {
		if !exited {
			p.recordSignalLocked(signal)
		}
	})
	return err == nil
}

func (p *process) recordSignalLocked(signal syscall.Signal) {
	clock := p.clock
	if clock == nil {
		clock = RealClock{}
	}
	at := clock.Now().UTC()
	name := "TERM"
	if signal == syscall.SIGKILL {
		name = "KILL"
	}
	next := p.outcome
	next.Signals = append(append([]deliveredSignal(nil), next.Signals...), deliveredSignal{Signal: name, At: at, Shutdown: p.shutdown, OwnerStop: p.ownerStop, BeforeExit: true})
	if p.saveOutcome != nil && p.saveOutcome(next) == nil {
		p.outcome = next
	}
}

var errWorkerMemory = errors.New("free memory unavailable or insufficient")

var errWorkerCheckpoint = errors.New("checkpoint storage unavailable")

var errWorkerReleasePending = errors.New("command release unconfirmed")

type stagedInputs struct {
	directory string
	at        time.Time
}

func (w Worker) startContext(ctx context.Context, s *workerStore, j Job) (startedProcess *process, startErr error) {
	w.acceptMemoryOffer(&j)
	timing := s.launchRecorder(w.Clock)
	w.launchTiming = timing
	timing.enter(launchStaging)
	launchCtx, cancel := context.WithCancel(ctx)
	w.launchCtx, w.cancelStart = launchCtx, cancel
	// Input/checkpoint copies outlive a pending start observation. Their ctx
	// remains the preparation owner's; only this call's handshakes are retired
	// when it returns without a process.
	defer func() {
		if startedProcess == nil {
			cancel()
		}
	}()
	// Start preparation can pause and retry without advancing the attempt.
	j.ExecutionEvidence = s.startExecutionEvidence(j)
	defer func() {
		if startErr != nil {
			startErr = &executionEvidenceError{startErr, safeExecutionEvidence(j.ExecutionEvidence, j.Attempt)}
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.waitCheckpointPreparation(ctx); err != nil {
		return nil, err
	}
	if j.Spec.ephemeral() {
		if _, err := w.checkEphemeralSupport(); err != nil {
			return nil, s.startFailure(j, launchRefused, err)
		}
	}
	if j.Spec.Priority == "production" && j.Spec.StartBy == nil {
		return nil, errors.New("queue start-gate protocol mismatch: production assignment has no start_by; upgrade queue and workers together")
	}
	// Early admission refusals can be checked without an opened attempt store.
	var recorder *stagingRecorder
	if s != nil && w.Clock != nil {
		if s.staging == nil || s.stagingKey != (attemptKey{job: j.ID, attempt: j.Attempt, session: j.Session}) {
			s.stagingKey = attemptKey{job: j.ID, attempt: j.Attempt, session: j.Session}
			value := StagingTimings{StartedAt: w.Clock.Now()}
			if j.StagingTimings != nil {
				value = *j.StagingTimings
			}
			s.staging = &stagingRecorder{clock: w.Clock, value: value}
		}
		recorder = s.staging
	}
	ctx = context.WithValue(ctx, stagingRecorderKey{}, recorder)
	defer func() {
		snapshot := recorder.snapshot()
		if s != nil && s.state.Job != nil {
			s.state.Job.StagingTimings = snapshot
		}
	}()
	phaseDone := stagingMeasure(ctx, stagePreflight)
	defer func() { phaseDone(startErr) }()
	if err := w.verifyDevice(); err != nil {
		return nil, s.startFailure(j, launchRefused, err)
	}
	if j.Spec.Needs.cpuOnly() {
		w.Machine.GPU, w.Machine.Device, w.DeviceBinding = "cpu", "0", ""
	}
	if !j.Spec.extensionJob() {
		if err := lowerExecution(&j.Spec); err != nil {
			return nil, err
		}
	}
	if err := w.checkAvailability(); err != nil {
		return nil, err
	}
	if err := w.checkJobRAM(ctx, j); err != nil {
		return nil, s.recordMemoryWait(j, err)
	}
	phaseDone(nil)
	phaseDone = stagingMeasure(ctx, stageRoots)
	w.Machine.UnavailableRoots = w.sampleStorageRoots(ctx, s.state.CheckpointRoot)
	if reason := w.storageRootReason(&j); reason != "" {
		return nil, s.startFailure(j, launchRefused, errors.New(reason))
	}
	phaseDone(nil)
	phaseDone = stagingMeasure(ctx, stageExtensionEnvironment)
	extensionEnv, extensionRelease, extensionErr := w.prepareExtensionExecution(&j)
	if extensionErr != nil {
		return nil, s.startFailure(j, environmentFailed, extensionErr)
	}
	extensionStarted := false
	defer func() {
		if !extensionStarted && extensionRelease != nil {
			extensionRelease()
		}
	}()
	if err := checkContainerCommands(j.Spec.Run); err != nil {
		return nil, s.startFailureAt(j, launchRefused, err, w.Clock.Now())
	}
	if err := s.warnNativeIsolation(&j); err != nil {
		return nil, err
	}
	phaseDone(nil)
	phaseDone = stagingMeasure(ctx, stageSharedInputs)
	if err := w.prepareModelSnapshotResume(ctx, s, &j); err != nil {
		var missing *ModelSnapshotResumeMissing
		if errors.As(err, &missing) {
			return nil, s.startFailureAt(j, launchRefused, err, w.Clock.Now())
		}
		return nil, err
	}
	sharedEnv, sharedRelease, sharedErr := w.acquireSharedInputs(context.WithValue(context.WithValue(ctx, sharedInputOwnerKey{}, s), inputTransferRecoveryKey{}, &s.inputTransferRecovering), j)
	if sharedErr != nil {
		var missing *ModelSnapshotResumeMissing
		if errors.As(sharedErr, &missing) {
			return nil, s.startFailureAt(j, launchRefused, sharedErr, w.Clock.Now())
		}
		if errors.Is(sharedErr, errCheckpointIOPending) {
			return nil, fmt.Errorf("%w: shared input copy pending", errWorkerCheckpoint)
		}
		return nil, w.stagingFailure(s, j, sharedErr)
	}
	phaseDone(nil)
	phaseDone = stagingMeasure(ctx, stageCompiler)
	compilerPath, compilerRelease, compilerErr := w.compilerCache.acquire(ctx, s, j)
	if compilerErr != nil {
		sharedRelease()
		return nil, compilerErr
	}
	phaseDone(nil)
	phaseDone = func(error) {}
	inputRelease := sharedRelease
	sharedRelease = func() { compilerRelease(); inputRelease() }
	s.sharedRelease = sharedRelease
	w.nativeInputPaths(j, sharedEnv)
	sharedStarted := false
	defer func() {
		if !sharedStarted && !errors.Is(startErr, errWorkerReleasePending) {
			sharedRelease()
		}
	}()
	executionWorkdir := j.Spec.Run.Workdir
	value := j
	staged, err := s.extensionFiles.runBounded(ctx, attemptCheckpoint(j), func() (stagedInputs, error) {
		// Keep the slot until the filesystem call really returns, even after
		// this attempt has released. Two copies inside one stage remain allowed.
		if s.inputStaging != nil && !s.inputStaging.CompareAndSwap(false, true) {
			return stagedInputs{}, errCheckpointIOPending
		}
		if s.inputStaging != nil {
			defer s.inputStaging.Store(false)
		}
		finish := stagingMeasure(ctx, stageFiles)
		staged, err := captureStagedInputs(w.Clock, func() (string, error) {
			transferCtx := context.WithValue(ctx, inputTransferRecoveryKey{}, &s.inputTransferRecovering)
			err := w.prepareExtensionFilesContext(transferCtx, &value, s.dir)
			return value.Spec.Run.Workdir, err
		})
		finish(err)
		if err == nil {
			recorder.complete(staged.at)
		}
		return staged, err
	}, false)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		if errors.Is(err, errCheckpointIOPending) || errors.Is(err, errCheckpointIOTimeout) {
			return nil, fmt.Errorf("%w: input copy pending", errWorkerCheckpoint)
		}
		return nil, w.stagingFailure(s, j, err)
	}
	j.StagingTimings = recorder.snapshot()
	j.Spec.Run.Workdir = staged.directory
	// Timestamp the actual asynchronous completion, not the retry that
	// consumes it. Preserve the first completion across later start retries.
	if saved := s.state.Job; saved != nil && saved.ID == j.ID && saved.Attempt == j.Attempt && saved.Session == j.Session {
		retainInputsStagedAt(saved, &staged.at)
		j.InputsStagedAt = saved.InputsStagedAt
	} else {
		retainInputsStagedAt(&j, &staged.at)
	}

	timing.enter(launchPrechecks)
	executionWork := j.Spec.Run.Workdir
	j.stagedWork = executionWork
	if err := checkPayloadMachOLinkage(ctx, machineTarget(&w.Machine), executionWork); err != nil {
		return nil, err
	}
	executionWorkdir, extensionErr = privateNativeExtension(&j, extensionEnv, executionWork, executionWorkdir)
	if extensionErr != nil {
		return nil, s.startFailure(j, environmentFailed, extensionErr)
	}
	if executionWorkdir != "" {
		j.Spec.Run.Workdir = executionWorkdir
	}
	if err := os.MkdirAll(filepath.Dir(applicationProgressFile(s.dir, j)), 0700); err != nil {
		return nil, err
	}
	ceilingBytes, ceilingErr := w.jobCeilingBytes(j)
	if ceilingErr != nil {
		return nil, ceilingErr
	}
	if pooledMemory(&j) {
		pools := memoryPools(&j)
		if card := pools.Card; measuredCardOffer(pools, w.Machine.GPU) {
			cards := w.boundCards()
			if len(cards) == 0 {
				return nil, s.recordMemoryWait(j, checkMemoryPool(card.TypicalGB, 0, 0, 0, false))
			}
			for _, d := range cards {
				if err := w.checkMeasuredCard(ctx, d, card.TypicalGB, 0, 0); err != nil {
					return nil, s.recordMemoryWait(j, err)
				}
			}
		} else if card != nil {
			free, known := 0.0, false
			if w.MemorySource != nil {
				value, err := w.MemorySource(ctx)
				free, known = value, err == nil && validMemoryValue(value)
			}
			if err := checkMemoryPool(card.TypicalGB, free, 0, 0, known); err != nil {
				return nil, s.recordMemoryWait(j, err)
			}
		}
	} else if w.MemorySource != nil {
		free, e := w.MemorySource(context.Background())
		if e != nil || !validMemoryValue(free) || free < j.Spec.Needs.MemoryGB {
			return nil, refuseAdmission("live_gpu_memory", "GiB", j.Spec.Needs.MemoryGB, free, e != nil)
		}
	}
	// An assignment is only an offer. Fence the exact attempt before creating
	// a writable checkpoint copy; keep the final exec/Started gates as well.
	launch := HostLaunch{Machine: w.Machine.ID, Session: s.state.Session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)}
	if !w.compactNativeLaunch || needsCheckpoint(&j) {
		err = w.authorizeLaunch(launch)
	} else {
		err = w.checkLocalBatchAdmission(launch)
	}
	if err != nil {
		return nil, s.startFailure(j, launchRefused, err)
	}
	timing.enter(launchCheckpoint)
	prepare := workerCheckpointPrepare
	if j.FileTransport {
		prepare = func(value Job) (string, error) { return w.prepareFileCheckpoint(value, s.dir) }
	}
	if j.CheckpointMigration {
		prepare = func(value Job) (string, error) { return w.migrateLegacyCheckpoint(w.launchCtx, value, s.dir) }
	}
	if w.checkpointPrepare != nil {
		prepare = w.checkpointPrepare
	}
	var checkpoint string
	if j.Spec.ephemeral() {
		checkpoint = filepath.Join(ephemeralRoot(s.dir, j), "checkpoint")
		err = os.MkdirAll(checkpoint, 0700)
		if err != nil {
			return nil, err
		}
	} else if needsCheckpoint(&j) {
		checkpoint, err = s.nasPrepare.runBounded(ctx, attemptCheckpoint(j), func() (string, error) {
			path, err := prepare(j)
			w.observeStorageError(err)
			return path, err
		}, false)
		if err == nil {
			err = ctx.Err()
		}
		var floor *CheckpointFloorMissing
		var missing *ModelSnapshotResumeMissing
		if errors.As(err, &floor) || errors.As(err, &missing) {
			s.checkpointUnavailable = false
			return nil, s.startFailureAt(j, launchRefused, err, w.Clock.Now())
		}
		// A still-running copy is preparation, not evidence of a failed NAS.
		// The independent root probe fences actual storage stalls.
		s.checkpointUnavailable = err != nil && !errors.Is(err, errCheckpointIOPending) &&
			!errors.Is(err, errCheckpointMirrorPending) && !errors.Is(err, context.Canceled)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errWorkerCheckpoint, err)
		}
		if j.CheckpointMigration {
			j.LegacyCheckpointLayout = checkpointAppLayout(j)
			j.Checkpoint = filepath.Dir(checkpoint)
			j.Spec.CheckpointPolicy, j.FileTransport, j.CheckpointMigration = "local_files", true, false
			converted, err := readFileGeneration(checkpoint)
			if err != nil {
				return nil, err
			}
			if converted.Generation > 0 {
				j.ResumeFiles = &converted
			}
		}
		if j.LegacyCheckpointLayout == "" && j.Spec.localFiles() && j.ResumeFiles != nil {
			// A previous queue can reopen the accepted file generation without
			// knowing the job's additive layout field. Recover it from the save.
			saved, err := readTimedFileGeneration(checkpoint)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", errWorkerCheckpoint, err)
			}
			j.LegacyCheckpointLayout = saved.Checkpoint.LegacyLayout
		}
		if j.LegacyCheckpointLayout != "" {
			checkpoint, err = w.prepareCheckpointApp(ctx, j)
			if err != nil {
				return nil, fmt.Errorf("%w: %v", errWorkerCheckpoint, err)
			}
		}
	} else {
		s.checkpointUnavailable = false
		checkpoint = filepath.Join(s.dir, "checkpoints", j.ID, fmt.Sprintf("attempt-%d", j.Attempt))
		if err = os.MkdirAll(checkpoint, 0700); err != nil {
			return nil, err
		}
	}
	timing.enter(launchEnvironment)
	var environmentPath string
	var release func()
	environmentStarted := false
	defer func() {
		if !environmentStarted && release != nil {
			release()
		}
	}()
	if r, ok := commandEnvironmentRecipe(&j, j.EnvironmentRecipes, &w.Machine); ok {
		if r.BinaryRelative != "" && w.EnvironmentSourceRoot != "" {
			r.Binary = filepath.Join(w.EnvironmentSourceRoot, r.BinaryRelative)
		}
		if w.environmentCache == nil {
			return nil, s.startFailure(j, environmentFailed, errors.New("environment builder unavailable"))
		}
		r.readyOnly = j.CommandDiscovery != nil || j.Spec.extensionJob() || w.Machine.SharedHost != nil
		buildCtx := context.WithValue(ctx, preparationCustodyKey{}, s.retainPreparation)
		j.ExecutionEvidence.EnvironmentPreparation = executionMayHaveRun
		environmentPath, release, err = w.environmentCache.Acquire(withLaunchGate(buildCtx, func(ctx context.Context) error {
			return w.authorizeLaunchContext(ctx, HostLaunch{Machine: w.Machine.ID, Session: s.state.Session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)})
		}), r)
		if err != nil {
			return nil, s.startFailure(j, environmentFailed, err)
		}
	}
	expandExecution(&j.Spec, executionWork, environmentPath, machineTarget(&w.Machine))
	if j.Spec.Run.Workdir == "" {
		j.Spec.Run.Workdir = executionWork
	}
	if err := w.checkJobRAM(ctx, j); err != nil {
		return nil, s.recordMemoryWait(j, err)
	}
	if err := w.checkAvailability(); err != nil {
		return nil, err
	}
	env := jobBaseEnvironment()
	if compilerPath != "" {
		env["GOCACHE"] = compilerPath
	}
	for k, v := range j.Spec.Run.Env {
		env[k] = v
	}
	for k, v := range sharedEnv {
		env[k] = v
	}
	for k, v := range extensionEnv {
		env[k] = v
	}
	if compilerPath != "" && env["GOCACHE"] != compilerPath {
		w.compilerCache.external.Store(true)
	}
	if environmentPath != "" {
		bindEnvironment(env, environmentPath)
		if j.Spec.Run.Workdir == executionWork {
			if err := linkNodeModules(executionWork, environmentPath); err != nil {
				return nil, s.startFailure(j, environmentFailed, err)
			}
		}
	}
	if missing := missingExecutableTools(j.Spec.Needs.Tools, env["PATH"]); len(missing) > 0 {
		return nil, toolMissingError(w.Machine.ID, missing)
	}
	// Resolve before the supervisor so a nonexistent command remains a clear
	// start failure, rather than an unexplained shell exit status.
	command := j.Spec.Run.Command[0]
	if strings.Contains(command, "/") && !filepath.IsAbs(command) {
		command, err = filepath.Abs(filepath.Join(j.Spec.Run.Workdir, command))
		if err != nil {
			return nil, err
		}
	}
	if environmentPath != "" && !strings.Contains(command, "/") {
		for _, bin := range environmentBins(environmentPath) {
			candidate := filepath.Join(bin, command)
			if st, e := os.Stat(candidate); e == nil && st.Mode()&0111 != 0 {
				command = candidate
				break
			}
		}
	}
	command, err = exec.LookPath(command)
	if err != nil {
		return nil, s.startFailure(j, launchFailed, err)
	}
	if strings.Contains(command, "/") && !filepath.IsAbs(command) {
		command, err = filepath.Abs(command)
		if err != nil {
			return nil, err
		}
	}
	if err := w.checkAvailability(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	timing.enter(launchCommandSetup)
	group := len(j.Spec.Run.Sidecars) > 0 || j.Spec.Run.MemoryGB > 0
	reservation := nativeLaunchCustody{ProcessID: ID(), Phase: "reserved"}
	reservation.CustodyID = reservation.ProcessID
	if group {
		reservation.CustodyID = ID()
	}
	logFlags := os.O_EXCL
	if retry := s.nativeLaunchRetry; retry != nil && retry.key == jobKey(j) {
		reservation = retry.custody
		logFlags = os.O_APPEND // The reserved identity already owns this log.
	}
	identity := reservation.ProcessID
	memoryAttempt, err := w.executionCeilings().createAttempt("attempt-"+identity, ceilingBytes, w.MemorySwapMaxBytes, pooledMemory(&j))
	if err != nil {
		return nil, fmt.Errorf("memory ceiling setup: %w", err)
	}
	// Report the actual cgroup limit to the payload.
	if memoryAttempt != nil {
		ceilingBytes = memoryAttempt.bytes
		memoryAttempt.oomScore = attemptOOMScore(j)
		if !j.Spec.Needs.cpuOnly() && memoryPools(&j).RAM.Alone {
			if available, ok := memoryAttempt.hostAvailable(); ok {
				memoryAttempt.availableAtLaunch = &available
			}
		}
	}
	started := false
	defer func() {
		if !started {
			// Startup can fail before the command waiter owns the cgroup.
			// Read its OOM counters before cleanup removes them.
			var exceeded *memoryCeilingExceeded
			if startErr != nil && errors.As(memoryAttempt.localLimitFailure(), &exceeded) {
				startErr = errors.Join(&launchMemoryCeilingError{exceeded, memoryAttempt.peak()}, startErr)
			}
			if err := memoryAttempt.cleanup(w.Clock); err != nil {
				startErr = errors.Join(startErr, fmt.Errorf("%w: %v", errWorkerReleasePending, err))
			}
		}
	}()
	args := []string{"-c", `read gate || exit 125; trap 'wait "$child"; exit $?' TERM; "$@" < /dev/null 5>&- & child=$!; printf '%s\n' "$child" >&5; exec 5>&-; exec 3>&-; wait "$child"; exit $?`, "myce-supervisor-" + identity, command}
	args = append(args, j.Spec.Run.Command[1:]...)
	var readyReader, readyWriter, approvalReader, approvalWriter *os.File
	if j.Spec.StartBy != nil {
		executable, e := os.Executable()
		if e != nil {
			return nil, e
		}
		readyReader, readyWriter, err = os.Pipe()
		if err != nil {
			return nil, err
		}
		defer readyReader.Close()
		defer readyWriter.Close()
		approvalReader, approvalWriter, err = os.Pipe()
		if err != nil {
			return nil, err
		}
		defer approvalReader.Close()
		defer approvalWriter.Close()
		args = append(args[:3], append([]string{executable, "_command-exec"}, args[3:]...)...)
	}
	cmd := exec.Command("/bin/sh", args...)
	if readyWriter != nil {
		cmd.ExtraFiles = []*os.File{readyWriter, approvalReader}
	}
	cmd.Dir = j.Spec.Run.Workdir
	placement := w.Machine
	if j.Spec.Needs.cpuOnly() {
		placement.GPU, placement.Device = "cpu", ""
	}
	bound, e := w.deviceEnvironment()
	if e != nil {
		return nil, e
	}
	for k, v := range bound {
		env[k] = v
	}
	for k, v := range placementEnvironment(placement) {
		env[k] = v
	}
	if ceilingBytes > 0 {
		env["MYCE_MEMORY_LIMIT_BYTES"] = strconv.FormatInt(ceilingBytes, 10)
	} else {
		delete(env, "MYCE_MEMORY_LIMIT_BYTES")
	}
	env["MYCE_PROCESS_ID"] = identity
	env["MYCE_JOB_ID"] = j.ID
	env["MYCE_ATTEMPT"] = strconv.Itoa(j.Attempt)
	env["MYCE_CHECKPOINT_DIR"] = checkpoint
	env["MYCE_CHECKPOINT_NOTIFY"] = checkpointSignalFile(s.dir, j)
	delete(env, "MYCE_CHECKPOINT_PROTOCOL")
	delete(env, "MYCE_CHECKPOINT_INTERRUPTION_SECONDS")
	if j.Spec.localFirst() {
		env["MYCE_CHECKPOINT_PROTOCOL"] = j.Spec.checkpointProtocol()
	}
	switch j.LegacyCheckpointLayout {
	case "local_first":
		env["MYCE_CHECKPOINT_PROTOCOL"] = localFirstProtocol
	case implicitCheckpointLayout:
		delete(env, "MYCE_CHECKPOINT_PROTOCOL")
	}
	if j.Spec.localFiles() && validRate(j.CheckpointInterruptionSeconds) {
		env["MYCE_CHECKPOINT_INTERRUPTION_SECONDS"] = strconv.FormatFloat(j.CheckpointInterruptionSeconds, 'g', -1, 64)
	}
	env["MYCE_PROGRESS_FILE"] = applicationProgressFile(s.dir, j)
	if j.Spec.Program != nil {
		env["MYCE_USAGE_FILE"] = programUsageFile(s.dir, identity)
	} else {
		delete(env, "MYCE_USAGE_FILE")
	}
	delete(env, "MYCE_TOKEN")
	jobCPUEnvironment(env, w.Machine.SharedHost, j.Spec.Needs.cores())
	// TMPDIR is worker-owned, even when run.env or activation supplied one.
	// Keep it with the managed attempt files so existing custody/retention owns it.
	tempSpool := s.dir
	if j.Spec.ephemeral() {
		tempSpool = ""
	} // No untracked short-path aliases.
	tmp, err := attemptTempDir(tempSpool, executionWork)
	if err != nil {
		return nil, err
	}
	env["TMPDIR"], env["TMP"], env["TEMP"] = tmp, tmp, tmp
	scratch := filepath.Join(executionWork, ".scratch")
	if err := os.MkdirAll(scratch, 0700); err != nil {
		return nil, err
	}
	env["MYCE_SCRATCH_DIR"] = scratch
	if err := bindManagedInputs(executionWork, j, sharedEnv, env); err != nil {
		return nil, s.startFailure(j, launchFailed, err)
	}
	if nativeCIRequired(&j) {
		// The worker user's home is hidden from ci jobs; tools that write
		// config and caches under HOME (git, Go, npm, pip) use attempt scratch.
		home := filepath.Join(executionWork, ".home")
		if err := os.MkdirAll(home, 0700); err != nil {
			return nil, err
		}
		env["HOME"] = home
		// Git discovery must not climb into a hidden parent repository (a
		// dotfiles home, say), where a denied read is fatal rather than skipped.
		if env["GIT_CEILING_DIRECTORIES"] == "" {
			env["GIT_CEILING_DIRECTORIES"] = filepath.Dir(executionWork)
		}
	}
	w.storageObserver = w.observeAttemptStorage(j, s.dir, checkpoint, identity, workerStorageMetadata(s))
	s.storageObserver = w.storageObserver
	defer func() {
		if !started {
			w.storageObserver.finish()
		}
	}()
	if os.Getenv(processSessionVariable) != "" {
		env[processSessionVariable] = "1"
	}
	if group {
		p, e := w.startNativeGroup(s, j, reservation, logFlags, memoryAttempt, env, environmentPath, extensionRelease, release)
		if e == nil {
			environmentStarted, extensionStarted, sharedStarted, started = true, true, true, true
		}
		return p, e
	}
	env[processSessionVariable] = "1"
	cmd.Env = environmentList(env)
	cmd.Args = append(slices.Clone(cmd.Args[:4]), sharedHostCommand(environmentCommand(cmd.Args[4:], cmd.Env), w.Machine.SharedHost)...)
	finishSandbox := timing.within(launchSandbox)
	isolateErr := w.isolateNativeAttempt(&j, nil, cmd, s.dir, executionWork, env, nil, true)
	finishSandbox()
	if err := isolateErr; err != nil {
		return nil, s.startFailure(j, launchRefused, reject(nativeIsolationSetup, err))
	}
	timing.enter(launchSupervisor)
	cmd.SysProcAttr = commandProcessAttributes()
	logName := identity + ".log"
	if j.Spec.ephemeral() {
		logName = ephemeralLogName(j)
		if err := os.MkdirAll(filepath.Join(s.dir, filepath.Dir(logName)), 0700); err != nil {
			return nil, err
		}
	}
	output, err := openCommandOutput(s.dir, logName, j.Spec.Logs, logFlags)
	if err != nil {
		return nil, err
	}
	if j.Spec.Logs == "none" {
		logName = ""
	}
	backend := startupDeviceBackend(w, j)
	oomLogOffset := startupLogOffset(output, backend)
	childReader, childWriter, err := os.Pipe()
	if err != nil {
		output.Close()
		return nil, err
	}
	defer childReader.Close()
	defer childWriter.Close()
	cmd.ExtraFiles = []*os.File{readyWriter, approvalReader, childWriter}
	childPID := 0
	signalScope := SignalCapture{StartedAt: w.Clock.Now(), Directory: cmd.Dir}
	if memoryAttempt != nil {
		signalScope.Cgroup = signalCgroup(memoryAttempt.path)
	}
	gateReader, gateWriter, err := os.Pipe()
	if err != nil {
		output.Close()
		return nil, err
	}
	defer gateReader.Close()
	defer gateWriter.Close()
	cmd.Stdin = gateReader
	cmd.Stdout = output
	cmd.Stderr = output
	// Record intent before creating even the gated process. It cannot execute
	// the command until its group identity has been durably recorded.
	assigned := j
	assigned.ExecutionEvidence = nil
	assigned.LaunchTimings = timing.snapshot()
	s.state.Job = &assigned
	s.state.Identity = identity
	s.state.Log = logName
	s.state.Offset = 0
	s.state.Pending = 0
	s.state.Result = nil
	s.state.OperatorStopped = false
	s.state.PID = 0
	s.state.Cgroup = ""
	if memoryAttempt != nil {
		s.state.Cgroup = memoryAttempt.path
	}
	s.state.LaunchPending = true
	s.state.CustodyID = identity
	s.state.Accelerator = !j.Spec.Needs.cpuOnly()
	s.state.StopGrace = acceleratorStopGrace(w.AcceleratorStopGrace)
	s.state.StopAt, s.state.UserCancel = nil, false
	if err = s.save(); err != nil {
		output.Close()
		return nil, err
	}
	if err = w.verifyDevice(); err != nil {
		output.Close()
		return nil, s.startFailure(j, launchRefused, err)
	}
	if w.compactNativeLaunch {
		err = w.reserveInitialNativeLaunch(s, j, launch, reservation)
	} else {
		err = w.reportNativeCustody(j, s.state.Session, identity, reservation.CustodyID, "reserved")
		if err != nil {
			err = s.startFailure(j, launchRefused, err)
		}
	}
	if err != nil {
		output.Close()
		return nil, err
	}
	s.nativeLaunchRetry = nil
	resourceLaunch := w.Clock.Now()
	if err = cmd.Start(); err != nil {
		output.Close()
		return nil, s.startFailure(j, launchFailed, err)
	}
	if readyWriter != nil {
		readyWriter.Close()
	}
	childWriter.Close()
	payloadPossible := false
	abort := func(cause error) error {
		if payloadPossible && !j.Spec.Needs.cpuOnly() {
			var deadline *time.Time
			if stopErr := gracefulRecoveredGroup(cmd.Process.Pid, w.Clock, &deadline, w.AcceleratorStopGrace, func() error {
				return saveWorkerJSON(s.dir, identity+".stop.json", workerState{Identity: identity, Accelerator: !j.Spec.Needs.cpuOnly(), StopAt: deadline})
			}); stopErr != nil {
				return errors.Join(cause, fmt.Errorf("%w: %v", errWorkerReleasePending, stopErr))
			}
		}
		_ = signalWorkerGroup(cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		output.Close()
		if releaseErr := waitWorkerGroup(cmd.Process.Pid, w.Clock); releaseErr != nil {
			return errors.Join(cause, fmt.Errorf("%w: %v", errWorkerReleasePending, releaseErr))
		}
		return cause
	}
	if err = applySharedHostPriority(cmd.Process.Pid, w.Machine.SharedHost); err != nil {
		return nil, abort(err)
	}
	if err = memoryAttempt.attach(cmd.Process.Pid); err != nil {
		return nil, abort(fmt.Errorf("memory ceiling attach: %w", err))
	}
	s.state.PID = cmd.Process.Pid
	s.state.LaunchPending = false
	custody := workerState{Accelerator: !j.Spec.Needs.cpuOnly(), CustodyID: identity, PID: s.state.PID, Identity: identity, StopGrace: s.state.StopGrace}
	{
		// Birth custody also covers session members after their leader exits (#579).
		birth, e := processBirth(cmd.Process.Pid)
		if e != nil {
			return nil, abort(e)
		}
		custody.Groups = map[int]map[int]string{cmd.Process.Pid: {cmd.Process.Pid: birth}}
		if memoryAttempt != nil {
			custody.Cgroup = memoryAttempt.path
		}
	}
	if err = saveWorkerJSON(s.dir, "attempt-"+identity+".json", custody); err != nil {
		return nil, abort(err)
	}
	if err = s.save(); err != nil {
		return nil, abort(err)
	}
	var startCustody *nativeLaunchCustody
	if w.compactNativeLaunch {
		startCustody = &nativeLaunchCustody{ProcessID: identity, CustodyID: identity, Phase: "started", SupervisorPID: cmd.Process.Pid, SupervisorBirth: custody.Groups[cmd.Process.Pid][cmd.Process.Pid]}
	} else if err = w.reportNativeCustody(j, s.state.Session, identity, identity, "started", cmd.Process.Pid); err != nil {
		return nil, abort(s.startFailure(j, launchRefused, err))
	}
	p := &process{checkpointStopDir: s.dir, clock: w.Clock, cancelStart: w.cancelStart, job: j, stopAdmission: w.stopAdmission, stopGrace: w.AcceleratorStopGrace, xpu: w.Machine.GPU == "xpu" && !j.Spec.Needs.cpuOnly(), cmd: cmd, birth: custody.Groups[cmd.Process.Pid][cmd.Process.Pid], done: make(chan workerFinish, 1), savePriorityStop: s.priorityStopRecorder(), memory: memoryAttempt}
	var savedStopAt *time.Time
	var savedUserCancel bool
	p.saveStopIntent = func(deadline *time.Time, userCancel bool) error {
		if savedStopAt != nil && deadline.Equal(*savedStopAt) && savedUserCancel == userCancel {
			return nil
		}
		if err := saveWorkerJSON(s.dir, identity+".stop.json", workerState{Identity: identity, Accelerator: !j.Spec.Needs.cpuOnly(), StopAt: deadline, UserCancel: userCancel}); err != nil {
			return err
		}
		at := *deadline
		savedStopAt, savedUserCancel = &at, userCancel
		return nil
	}
	p.saveCustody = func() error {
		if err := recordWorkerGroup(&custody, cmd.Process.Pid); err != nil {
			return err
		}
		return saveWorkerJSON(s.dir, "attempt-"+identity+".json", custody)
	}
	if memoryAttempt == nil {
		// Without a cgroup, an escaper is reachable only while it is still a
		// descendant (#1322): record the live tree on the attempt's own cadence.
		p.refreshCustody = func() error {
			group := cmd.Process.Pid
			saved := maps.Clone(custody.Groups[group])
			current := workerState{}
			if err := recordWorkerGroup(&current, group); err != nil {
				return err
			}
			next := current.Groups[group]
			next[group] = saved[group]
			if maps.Equal(saved, next) {
				return nil
			}
			custody.Groups[group] = next
			return saveWorkerJSON(s.dir, "attempt-"+identity+".json", custody)
		}
	}
	p.saveOutcome = func(facts memberOutcome) error { return saveWorkerJSON(s.dir, identity+".outcome.json", facts) }
	if w.control != nil {
		w.control.set(p)
	}
	if j.Spec.StartBy == nil {
		if err = w.authorizeStartWithCustody(j, s.state.Session, startCustody, s.dir); err != nil {
			return nil, abort(s.startFailure(j, launchRefused, err))
		}
	}
	timing.enter(launchPayload)
	commandStartedAt := w.Clock.Now()
	payloadStartedAt := commandStartedAt
	payloadPossible = true
	if readyReader == nil {
		j.ExecutionEvidence.Main = executionMayHaveRun
	}
	if _, err = gateWriter.Write([]byte("start\n")); err != nil {
		return nil, abort(err)
	}
	if readyReader == nil {
		timing.finish(launchGateReleased)
	}
	// The shell's wait status cannot distinguish a signal from exit(139).
	// Retain the actual child PID, then require a matching kernel/core record
	// before calling a shell-reported status a confirmed signal.
	_ = childReader.SetReadDeadline(time.Now().Add(2 * time.Second))
	if raw, e := io.ReadAll(io.LimitReader(childReader, 32)); e == nil {
		childPID, _ = strconv.Atoi(strings.TrimSpace(string(raw)))
		signalScope.PID = childPID
		signalScope.Birth, _ = processBirth(childPID)
		if commandNamespaceLauncher(cmd) {
			signalScope.PID = 0
			signalScope.Birth = ""
		}
	}
	if readyReader != nil {
		// Before Started, the owner can cancel the attempt and the queue
		// fences its absolute start deadline. Use the existing startup
		// budget to bound a hung local helper even during a disconnect.
		budget := ProductionStartTimeout
		if window := startCapacityBudget(&j); window > 0 {
			budget = min(budget, window)
		}
		readyContext, cancelReady := context.WithTimeout(launchCtx, budget)
		readyErr := readCommandReady(readyContext, readyReader)
		cancelReady()
		if readyErr != nil {
			return nil, abort(fmt.Errorf("command start gate unavailable: %w", readyErr))
		}
		err = w.authorizeStartWithCustody(j, s.state.Session, startCustody, s.dir)
		if err == nil {
			// Queue waiting must not consume the local exec-receipt I/O budget.
			_ = readyReader.SetReadDeadline(time.Now().Add(2 * time.Second))
			j.ExecutionEvidence.Main = executionMayHaveRun
			payloadStartedAt = w.Clock.Now()
			_, err = approvalWriter.Write([]byte("S"))
		}
		approvalWriter.Close()
		// A refused hand-off is an ordinary failed attempt; the payload remains gated.
		if err == nil {
			receipt, e := io.ReadAll(io.LimitReader(readyReader, 4096))
			if e != nil || len(receipt) > 0 {
				if e != nil {
					return nil, abort(s.startFailure(j, launchFailed, fmt.Errorf("command exec receipt: %w", e)))
				}
				return nil, abort(s.startFailure(j, launchFailed, errors.New(string(receipt))))
			}
			timing.finish(launchExecConfirmed)
		} else {
			timing.finish("")
		}
	}
	launchErr := err
	if launchErr != nil {
		launchErr = s.startFailure(j, launchRefused, launchErr)
		var recorded *recordedStartError
		if errors.As(launchErr, &recorded) {
			p.mu.Lock()
			p.outcome.Infrastructure = recorded.facts.Infrastructure
			p.mu.Unlock()
		}
	}
	result := Result{LaunchTimings: timing.snapshot(), ExecutionEvidence: safeExecutionEvidence(j.ExecutionEvidence, j.Attempt), InputsStagedAt: j.InputsStagedAt, StagingTimings: s.staging.snapshot(), Machine: w.Machine.ID, Session: s.state.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}}
	environmentStarted = true
	extensionStarted = true
	sharedStarted = true
	started = true
	if memoryAttempt != nil {
		memoryAttempt.payloadStartedAt = payloadStartedAt
	}
	p.resources = w.observeResources(p, memoryAttempt, resourceLaunch)
	finishMemory := w.observeAttemptMemory(memoryAttempt, j, func() []int { return []int{cmd.Process.Pid} }, p)
	finishDisk := w.watchPayloadDisk(p, s.dir)
	go func() {
		if extensionRelease != nil {
			defer extensionRelease()
		}
		if release != nil {
			defer release()
		}
		waitErr := cmd.Wait()
		observed := p.exitObservation.observe(cmd, w.Clock)
		diskStop := finishDisk()
		var checkpointStorage *CheckpointStorageEvidence
		var startupOOM string
		if observed.Status != 0 {
			checkpointStorage = w.checkpointFailure(checkpoint, commandStartedAt, w.Clock.Now())
			if launchErr == nil {
				startupOOM = startupDeviceOOMLog(output, oomLogOffset, backend, payloadStartedAt, observed)
			}
		}
		observationErr := collectPublishedExit(observed, func(exit *memberExit) error {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.outcome.Exit = exit
			p.outcome.CheckpointStorage = checkpointStorage
			p.outcome.StartupDeviceOOM = startupOOM
			return p.saveOutcome(p.outcome)
		}, func(exit *memberExit) { w.captureSignalEvidencePID(childPID, cmd.Dir, exit, true, signalScope) })
		if !j.Spec.Needs.cpuOnly() {
			p.deliver(w.Clock.Now(), workerStop{grace: acceleratorStopGrace(w.AcceleratorStopGrace)})
		}
		p.waitStopGrace(w.Clock, cmd.Process.Pid, 0)
		p.mu.Lock()
		result.Forced = p.killed
		p.mu.Unlock()
		// Descendants must not outlive the command or append to delivered output.
		p.mu.Lock()
		custodyErr := p.saveCustody()
		p.mu.Unlock()
		groupErr := errors.Join(custodyErr, signalWorkerGroup(cmd.Process.Pid, syscall.SIGKILL), waitWorkerGroup(cmd.Process.Pid, w.Clock))
		peak := withExitMaxRSS(finishMemory(), cmd.ProcessState)
		result.Resources = p.resources.finish()
		result.Resources = withExitCPU(result.Resources, cmd.ProcessState)
		oomErr := memoryAttempt.failure()
		var exceeded *memoryCeilingExceeded
		if pooledMemory(&j) && errors.As(oomErr, &exceeded) && memoryAttempt.localLimitFailure() == nil {
			oomErr = errMemoryPoolExhausted
		}
		groupErr = errors.Join(groupErr, memoryAttempt.cleanup(w.Clock))
		result.MemoryPeak = peak
		result.ReleasePending = groupErr != nil
		if !result.ReleasePending {
			s.releaseSharedInputs()
		}
		syncErr := syncCommandOutput(output)
		closeErr := output.Close()
		// Payload success is independent of physical release. Uncertain cleanup
		// retains custody while normal output checks and publication proceed.
		result.Success = oomErr == nil && launchErr == nil && waitErr == nil && syncErr == nil && closeErr == nil
		if j.Spec.Program != nil {
			collectProgramUsage(&result, cmd.ProcessState, programUsageFile(s.dir, identity))
			result.OutOfMemory = result.OutOfMemory || (oomErr != nil && strings.HasPrefix(ceilingDiagnostic(oomErr.Error(), ""), "exceeded its "))
		}
		if errors.Is(oomErr, errMemoryPoolExhausted) {
			result.ExecutionCause = &RuntimeCause{Operation: "command", Class: "memory_pressure"}
			result.Interrupted = true
		} else if oomErr != nil {
			result.ExecutionCause = &RuntimeCause{Operation: "command", Class: "resource_limit"}
		} else if launchErr != nil {
			result.ExecutionCause = runtimeDiagnostic(runtimeErrorFor("launch", launchErr))
			if errors.Is(launchErr, errWorkerMemory) {
				// Started authorizes the exec gate; a later local comparison can
				// still refuse without main ever running. Match early/group starts.
				result.ExecutionCause = &RuntimeCause{Operation: "launch", Class: "resource_limit"}
			}
		} else if waitErr != nil {
			result.ExecutionCause = runtimeDiagnostic(runtimeErrorFor("command", waitErr))
		}
		if groupErr != nil {
			result.CleanupCause = runtimeDiagnostic(runtimeErrorFor("process_group", groupErr))
		} else if syncErr != nil || closeErr != nil {
			result.CleanupCause = runtimeDiagnostic(runtimeErrorFor("persist", errors.Join(syncErr, closeErr)))
		}
		if observed.Status == 0 && result.ExecutionCause == nil && (syncErr != nil || closeErr != nil) {
			result = finalizationResult(result, "log_persistence", "", errors.Join(syncErr, closeErr), true)
			zero := 0
			result.ExecutionCause.Finalization.CommandExitCode = &zero
		}
		if oomErr != nil {
			result.Error = oomErr.Error()
		} else if launchErr != nil {
			result.Error = "command start hand-off: " + launchErr.Error()
		} else if waitErr != nil {
			result.Error = nativeAttemptError(j, waitErr.Error())
		} else if groupErr != nil {
			result.Error = "cleanup uncertain: " + groupErr.Error()
		} else if syncErr != nil {
			result.Error = syncErr.Error()
		} else if closeErr != nil {
			result.Error = closeErr.Error()
		}
		p.mu.Lock()
		result.PoliteStop = p.polite
		facts := p.outcome
		var commandExit *memberExit
		if launchErr == nil && cmd.ProcessState != nil {
			commandExit = observed
		}
		result.StopTimeline = commandStopTimeline(facts.Signals, commandExit)
		if launchErr != nil {
			facts.Exit = &memberExit{Status: 1, ObservedAt: observed.ObservedAt}
			facts.Signals = nil
		}
		result = classifyAttemptOutcome(result, attemptCause{
			PriorityStop:  p.priorityStop,
			memberOutcome: facts,
			OutOfMemory:   result.OutOfMemory || oomErr != nil && strings.HasPrefix(ceilingDiagnostic(oomErr.Error(), ""), "exceeded its "),
		})
		p.mu.Unlock()
		if result.Success {
			if e := w.publishExtensionFiles(j, executionWork, s.dir); e != nil {
				result = finalizationResult(result, "output_publication", "", e, true)
			}
		}
		result.StoragePeak = w.storageObserver.finish()
		result = withPayloadDiskPressure(result, diskStop)
		// Persist independently of the reconnect loop, which may be in a network
		// request when the command finishes. Restart replays this exact session.
		saveErr := errors.Join(observationErr, saveWorkerJSON(s.dir, identity+".result.json", result))
		p.done <- workerFinish{result: result, err: saveErr}
	}()
	return p, nil
}

func (w Worker) replay(ctx context.Context, s *workerStore) error {
	return w.replayWithProgress(ctx, s, nil)
}

// Keep the existing durable 16 KiB offset records; amortize their round trips
// and SQLite commits over sixteen records. Worst-case JSON escaping is 6x the
// 256 KiB text plus small record envelopes. Memory admission may split a batch.
const logReplayRecordSize = 16 << 10
const logReplayBatchRecords = 16
const logReplayBatchSize = logReplayRecordSize * logReplayBatchRecords

type logBatch struct {
	Chunks []LogChunk `json:"chunks"`
}

func (w Worker) replayWithProgress(ctx context.Context, s *workerStore, acknowledged func()) error {
	if s.state.Log == "" {
		return nil
	}
	f, err := os.Open(filepath.Join(s.dir, s.state.Log))
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	// Persist each chunk boundary before upload, so lost acknowledgements
	// replay identical bytes at the same offset even if the output grows.
	limit := info.Size()
	if s.state.Offset >= limit {
		return nil
	}
	buf := make([]byte, logReplayBatchSize)
	batchRecords, legacy := logReplayBatchRecords, false
	for s.state.Offset < limit {
		n := s.state.Pending
		if n == 0 {
			n = int(min(int64(len(buf)), limit-s.state.Offset))
			s.state.Pending = n
			if err = s.save(); err != nil {
				return err
			}
		}
		// A retained pending batch may already be committed. Split only at its
		// original record boundaries, never coalesce with newly appended bytes.
		n = min(n, batchRecords*logReplayRecordSize)
		if _, err = f.ReadAt(buf[:n], s.state.Offset); err != nil {
			return err
		}
		r := Result{Machine: w.Machine.ID, Session: s.state.Session, Execution: Execution{ID: s.state.Job.ID, Attempt: s.state.Job.Attempt}}
		batch := logBatch{}
		for at := 0; at < n; at += logReplayRecordSize {
			end := min(n, at+logReplayRecordSize)
			batch.Chunks = append(batch.Chunks, LogChunk{Result: r, Offset: s.state.Offset + int64(at) + 1, Text: string(buf[at:end])})
		}
		if legacy || n <= logReplayRecordSize {
			err = w.Client.Call(ctx, "POST", "/api/workers/log", batch.Chunks[0], nil)
		} else {
			err = w.Client.Call(ctx, "POST", "/api/workers/log-batch", batch, nil)
		}
		var api *HTTPError
		if errors.As(err, &api) {
			if !legacy && api.Status == 404 {
				legacy, batchRecords = true, 1 // Adjacent queue has no batch route.
				continue
			}
			if api.Status == 413 && api.Code == "request_too_large" && len(batch.Chunks) > 1 {
				batchRecords = max(1, len(batch.Chunks)/2)
				continue // Same records/offsets, even after a previous lost ACK.
			}
		}
		if err != nil {
			return err
		}
		s.state.Offset += int64(n)
		s.state.Pending -= n
		if err = s.save(); err != nil {
			return err
		}
		if acknowledged != nil {
			acknowledged()
		}
	}
	return nil
}
func (w Worker) Run(stop context.Context) error {
	if w.Custodian != "" {
		return w.runCustodian(stop, custodianDescendantCheck)
	}
	w.Client.inventoryWire = &atomic.Bool{}
	w.Client.inventoryWire.Store(true)
	w.Client.publicationWire = &atomic.Bool{}
	w.Client.publicationWire.Store(true)
	w.Client.faultWire = &atomic.Bool{}
	w.Client.stopTimelineWire = &atomic.Bool{}
	w.Client.stagingWire = &atomic.Bool{}
	w.Client.launchTimingWire = &atomic.Bool{}
	w.Client.hostRAMGateWire = &atomic.Bool{}
	w.Client.memoryShadowWire = &atomic.Bool{}
	w.Client.memoryStopWire = &atomic.Bool{}
	w.Client.measuredLinuxRAM = &atomic.Bool{}
	w.Client.sharedWire = &atomic.Bool{}
	var stopLocally context.CancelFunc
	if w.ServiceConfig != nil {
		w.serviceStop = stop
	} else if w.Restart != nil {
		w.serviceStop, stopLocally = context.WithCancel(w.Restart)
		defer stopLocally()
		// serviceStop is done before the merged stop is, so the attempt loop
		// never mistakes a restart for a leave and sends a leaving check-in.
		merged, cancel := context.WithCancel(stop)
		defer cancel()
		defer context.AfterFunc(w.serviceStop, cancel)()
		stop = merged
	}
	w.launchCtx = stop
	w.controlLatency = &workerControlLatency{}
	w.toolReport = &workerToolReport{}
	w.ownerFreezeWire = &atomic.Bool{}
	w.diskBudgetWire = &workerDiskBudgetWire{}
	if w.rootMonitor == nil {
		w.rootMonitor = &workerRootMonitor{expected: map[string]string{}}
	}
	if err := ValidateDeviceSettings(w.DeviceSettings); err != nil {
		return err
	}
	if _, err := deviceAllowance(w.Machine.Device); err != nil {
		return err
	}
	if _, err := deviceAllowance(w.DeviceBinding); err != nil {
		return err
	}
	if w.Interval <= 0 {
		w.Interval = time.Second
	}
	if w.Clock == nil {
		w.Clock = RealClock{}
	}
	if w.Machine.MaxJobs < 0 {
		return errors.New("max-jobs must be nonnegative")
	}
	if w.Machine.ID == "" || !validGPU(w.Machine.GPU) || !validMemoryValue(w.Machine.FreeMemoryGB) {
		return errors.New("worker requires a name, GPU platform and finite nonnegative memory budget")
	}
	w.initMemoryCeilings()
	if err := w.requireMemoryCeilings(); err != nil {
		return err
	}
	w.checkNativeSeqpacketStartup()
	s, err := w.openStore()
	if err != nil {
		return err
	}
	defer s.close()
	if err = w.initAttemptRuntime(stop, s); err != nil {
		return err
	}
	if w.Machine.CapabilityProfile == nil {
		probeCtx, cancel := context.WithTimeout(stop, 5*time.Second)
		profile := workerProfileProbe().Detect(probeCtx, w.Machine, s.dir, w.Clock.Now())
		cancel()
		applyFixedAcceleratorMemory(&profile, w.Machine, w.FixedAcceleratorMemory)
		w.Machine.CapabilityProfile = &profile
	}

	if err = w.environmentCache.Cleanup(context.Background()); err != nil {
		return err
	}
	environments := &environmentRuntime{authorize: w.authorizeLaunchContext, dir: s.dir, cache: w.environmentCache, reports: map[string]EnvironmentReport{}}
	if err = environments.restore(); err != nil {
		return err
	}
	defer environments.stop()
	if w.CheckpointRoot != "" {
		root, e := filepath.Abs(w.CheckpointRoot)
		if e != nil {
			return e
		}
		s.state.CheckpointRoot = root
	}
	stores, err := s.attemptStores()
	if err != nil {
		return err
	}
	w.reconcileFinishedCompilerPins(stop, s, stores)
	if len(stores) > 0 {
		w.Machine.Session = s.state.Session
	} else {
		if !s.state.Fresh || s.state.Session == "" {
			s.state = workerState{Session: ID(), PreviousSession: s.state.Session, Fresh: true, CheckpointRoot: s.state.CheckpointRoot}
		}
		w.Machine.Session = s.state.Session
	}
	if err = s.save(); err != nil {
		return err
	}
	if err = w.initInventory(stop, s); err != nil {
		return err
	}
	if err = w.initDeviceFaults(stop, s, stores...); err != nil {
		return err
	}
	if err = w.prepareEnrollment(stop, s); err != nil {
		return err
	}
	w.fleet = w.newFleetRuntime()
	// Startup may rotate an idle session after exact orphan recovery. The first
	// queue checkin binds the recovered session before admission.
	if err = validateModels(w.ModelConfig); err != nil {
		return err
	}
	if w.MemorySource == nil {
		w.MemorySource, _ = NewMemorySource("fake", w.Machine.FreeMemoryGB, 0)
	}
	if w.Machine.HostID == "" {
		w.Machine.HostID, _ = os.Hostname()
		if w.Machine.HostID == "" {
			return errors.New("worker requires physical host identity")
		}
	}
	if w.Machine.GPU == "cpu" {
		w.Machine.HostMemoryMeasured = true
	}
	if !validMemoryValue(w.HostMemoryReserveGB) {
		return errors.New("host memory reserve must be finite and nonnegative")
	}
	if w.HostMemorySource == nil {
		w.hostRawMemorySource, err = workerHostMemorySource(0)
		if err != nil {
			return err
		}
		raw, reserve := w.hostRawMemorySource, w.HostMemoryReserveGB
		w.HostMemorySource = func(ctx context.Context) (float64, error) { n, e := raw(ctx); return max(0, n-reserve), e }
	}
	if _, err := MemoryCeilingConfig(w.Machine.HostMemoryBudgetGB, w.Machine.MemoryCeilingSlackGB, w.MemorySwapMaxBytes); err != nil {
		return err
	}
	log.Print(w.Machine.MemoryEnforcement)
	w.Machine.HostMemoryMeasured = true
	w.batchMemory = &atomic.Uint64{}
	if s.state.Job != nil {
		w.batchMemory.Store(math.Float64bits(s.state.Job.Spec.Needs.MemoryGB))
	}
	if w.ExtensionRetention == 0 {
		w.ExtensionRetention = DefaultExtensionRetention
	}
	if w.LogRetention == 0 {
		w.LogRetention = DefaultLogRetention
	}
	if w.LogRetention < 0 {
		return errors.New("log-retention must be positive")
	}
	retentionCtx, retentionCancel := context.WithCancel(stop)
	type retentionRequest struct {
		now   time.Time
		share workerCacheShare
	}
	retentionRequests := make(chan retentionRequest, 1)
	retentionDone := make(chan struct{})
	w.hygieneCollector = &workerHygieneCollector{w: w}
	go func() {
		defer close(retentionDone)
		var lastRetentionErr string
		for {
			select {
			case <-retentionCtx.Done():
				return
			case request := <-retentionRequests:
				w.hygieneCollector.collect(retentionCtx, request.share)
				// Repeat a persistent error only when it changes, not every minute.
				if e := w.retainWorkerFiles(retentionCtx, s.dir, request.now); e == nil {
					lastRetentionErr = ""
				} else if e.Error() != lastRetentionErr {
					lastRetentionErr = e.Error()
					log.Printf("worker retention: %v", e)
				}
			}
		}
	}()
	defer func() { retentionCancel(); <-retentionDone }()
	requestRetention := func(now time.Time, share workerCacheShare) {
		select {
		case retentionRequests <- retentionRequest{now: now, share: share}:
		default:
		}
	}

	w.availability = newAvailabilityMonitor(w.Clock, w.DailyUse, w.Laptop, w.Desktop)
	if w.OwnerSignals == nil {
		w.OwnerSignals = workerOwnerSignals
	}
	w.awake = &workerAwake{stop: stop, availability: w.availability}
	if workerAwakeSource != nil {
		w.awake.set = workerAwakeSource()
	}
	closeSleep, err := w.watchSleep(stop, s.dir)
	if err != nil {
		return err
	}
	defer closeSleep()
	availabilityCtx, availabilityCancel := context.WithCancel(context.Background())
	if w.serviceStop != nil {
		stopAvailability := context.AfterFunc(w.serviceStop, availabilityCancel)
		defer stopAvailability()
	}
	availabilityDone := make(chan struct{})
	w.availability.lane.timing = probeTiming{base: hostProbeControlPeriod(w.Interval), cores: w.Machine.EffectiveCPUCores}
	go func() {
		defer close(availabilityDone)
		w.availability.run(availabilityCtx, w.OwnerSignals, w.awake.refresh)
	}()
	defer func() { availabilityCancel(); <-availabilityDone; w.awake.permit(false) }()
	// All worker copies, including the model runtime and launch closures, must
	// capture the same live health owner before any model plan can be accepted.
	health, err := startWorkerHealth(availabilityCtx, w, s)
	if err != nil {
		return err
	}
	w.storageHealth = health
	defer func() { availabilityCancel(); health.wait() }()
	rt, err := startModels(w, s.dir)
	if err != nil {
		return err
	}
	// Payload policy protects the actual listener port, including a configured
	// non-loopback alias and an ephemeral ModelListen port.
	w.ModelListen = strings.TrimPrefix(rt.url, "http://")
	rt.authorize = w.authorizeLaunchContext
	modelAvailabilityDone := make(chan struct{})
	go func() {
		defer close(modelAvailabilityDone)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-availabilityCtx.Done():
				return
			case <-tick.C:
				rt.withdrawLocalAvailability()
			}
		}
	}()
	defer func() {
		availabilityCancel()
		<-modelAvailabilityDone

		if e := rt.close(); e != nil {
			log.Printf("model engine cleanup: %v", e)
		}
	}()
	if w.SuperviseProcess {
		closePrune, err := w.diskBudget.serveCachePrune(stop, s.dir)
		if err != nil {
			log.Printf("worker cache prune endpoint: %v", err)
		} else {
			defer closePrune()
		}
	}
	rawMemory := w.MemorySource
	// Native reports already include loaded allocations. Configured budgets need
	// our own resident-model reservations deducted immediately before a start.
	w.MemorySource = func(ctx context.Context) (float64, error) {
		free, e := rawMemory(ctx)
		reports, used := rt.report()
		if w.MemoryMeasured {
			used = 0
			for _, report := range reports {
				if report.State == "loading" {
					if model, ok := w.localModelBudget(report); ok {
						used += model.MemoryGB
					}
				}
			}
		}
		free = max(0, free-used)
		return free, e
	}
	probeCtx, cancel := context.WithTimeout(stop, 15*time.Second)
	w.extensionFingerprint, _ = ExtensionFingerprint(probeCtx, w.Machine.GPU, w.Machine.Device)
	cancel()
	w.Machine.ExtensionFingerprint = w.extensionFingerprint
	probeCtx, cancel = context.WithTimeout(stop, 15*time.Second)
	w.Machine.CPUExtensionFingerprint, _ = ExtensionFingerprint(probeCtx, "cpu", "")
	cancel()
	return w.runAttempts(stop, stopLocally, s, stores, rt, environments, rawMemory, requestRetention)
}

func (w Worker) String() string {
	return fmt.Sprintf("%s (%s, %.1f GB)", w.Machine.ID, w.Machine.GPU, w.Machine.FreeMemoryGB)
}

func (w Worker) checkJobRAM(ctx context.Context, j Job) error {
	w.acceptMemoryOffer(&j)
	return w.checkJobRAMWithReservations(ctx, j, 0, 0)
}

func (w Worker) checkJobRAMWithReservations(ctx context.Context, j Job, held, pending float64) error {
	pools := memoryPools(&j)
	free, known := 0.0, w.hostRawMemorySource != nil || w.HostMemorySource != nil
	if known {
		_, raw, err := w.sampleHostMemory(ctx)
		free, known = raw, err == nil && validMemoryValue(raw)
	}
	return (HostRAMGate{RawGB: free, HeldGB: held, PendingGB: pending}).check(&w.Machine, pools, known)
}
