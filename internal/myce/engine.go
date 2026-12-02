package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

func cleanupRecordedProcesses(dir, pattern string, clock Clock) error {
	files, e := filepath.Glob(filepath.Join(dir, pattern))
	if e != nil {
		return e
	}
	for _, p := range files {
		data, e := os.ReadFile(p)
		if e != nil {
			return e
		}
		var st workerState
		if e = decodeWorkerJSON(data, &st); e != nil {
			return e
		}
		// Legacy command/engine records do not identify their device. Drain
		// conservatively; new records explicitly preserve known CPU custody.
		var fields map[string]json.RawMessage
		if e = json.Unmarshal(data, &fields); e != nil {
			return e
		}
		if _, known := fields["accelerator"]; !known {
			st.Accelerator = true
		}
		s := workerStore{dir: dir, stateName: filepath.Base(p), state: st}
		if e = s.cleanupOrphan(clock); e != nil {
			return e
		}
		st = s.state
		st.PID = 0
		st.LaunchPending = false
		if e = saveWorkerJSON(dir, filepath.Base(p), st); e != nil {
			return e
		}
	}
	return nil
}

// modelRuntime is a worker's per-device batch runtime: launch admission, the
// host RAM ledger and attempt supervisors. Its name is from the catalog model
// engines it also ran until MY-69 removed them.
type modelRuntime struct {
	worker                 *Worker
	batchJobs              []Job
	batchSupervisors       map[attemptKey]*attemptSupervisor
	admissionMu            sync.Mutex // Coherent stop publication and final accounting; no I/O.
	batchHostMemorySamples map[attemptKey]hostMemorySample
	hostLedger             atomic.Pointer[hostLedger]
	poolHostMemorySource   MemorySource
	verifyDevice           func() error
	deviceEnv              map[string]string
	authorize              func(context.Context, HostLaunch) error
	availability           *availabilityMonitor
	admissionBlocked       bool
	requireMemoryCeilings  bool
	memoryCeilings         *memoryCeilings
	memoryMachine          Machine
	memorySwapMaxBytes     int64

	mu                    sync.Mutex
	session, dir          string
	clock                 Clock
	wg                    sync.WaitGroup
	closing               bool
	hostMemorySource      MemorySource
	unifiedMemory         bool
	memorySource          MemorySource
	memoryMeasured        bool
	batchMemory           *atomic.Uint64
	environmentCache      *EnvironmentCache
	environmentSourceRoot string
	device, platform      string
	machine               string
	secretRoot            string
}

func startModels(w Worker, dir string) (*modelRuntime, error) {
	// Drain engine processes recorded by the previous release's catalog
	// models; nothing records them now.
	if e := cleanupRecordedProcesses(dir, "engine-*.json", w.Clock); e != nil {
		return nil, e
	}
	rt := &modelRuntime{availability: w.availability, session: w.Machine.Session, dir: dir, clock: w.Clock}
	if w.diskBudget != nil {
		root := w.CacheRoot
		if root == "" {
			root = filepath.Join(dir, "model-cache")
		}
		if _, err := os.Stat(root); err == nil {
			w.diskBudget.add(diskBudgetRoot{name: "models", path: root, candidates: retiredModelCacheCandidates(root)})
		}
	}
	rt.worker = &w
	rt.secretRoot = w.SecretRoot
	rt.device, rt.platform = w.Machine.Device, w.Machine.GPU
	if w.Machine.GPU == "cpu" {
		bound := w
		bound.cpuIsolation = true
		rt.verifyDevice = bound.verifyDevice
		rt.deviceEnv, _ = bound.deviceEnvironment()
	}
	for _, d := range w.Machine.Devices {
		if d.ID == w.Machine.Device {
			bound := w
			bound.selectedDevice = &d
			bound.DeviceBinding = d.Selector
			rt.verifyDevice = bound.verifyDevice
			rt.deviceEnv, _ = bound.deviceEnvironment()
			break
		}
	}
	rt.machine = w.Machine.ID
	rt.environmentCache = w.environmentCache
	rt.environmentSourceRoot = w.EnvironmentSourceRoot
	rt.memoryCeilings, rt.memoryMachine, rt.memorySwapMaxBytes = w.memoryCeilings, w.Machine, w.MemorySwapMaxBytes
	rt.requireMemoryCeilings = w.RequireMemoryCeilings
	if w.HostMemorySource != nil || w.hostRawMemorySource != nil {
		rt.poolHostMemorySource = func(ctx context.Context) (float64, error) {
			_, raw, err := w.sampleHostMemory(ctx)
			return raw, err
		}
	}
	if w.HostMemorySource != nil {
		rt.hostMemorySource = func(ctx context.Context) (float64, error) {
			rt.mu.Lock()
			machine := rt.memoryMachine
			rt.mu.Unlock()
			bound := w
			bound.Machine = machine
			return bound.sharedHostLiveMemory(ctx)
		}
	}
	rt.unifiedMemory = w.Machine.UnifiedMemory
	rt.memorySource = w.MemorySource
	rt.memoryMeasured = w.MemoryMeasured
	rt.batchMemory = w.batchMemory
	return rt, nil
}

// All blocking sensors run before this exact-attempt accounting snapshot.
// Call with rt.mu and rt.admissionMu held. Stop publication shares this ledger;
// actor reads never acquire process/control locks or perform receipt I/O.

// hostLedger is this worker's ledger as launch admission computes it: what
// each live attempt is charged, and the part of that not yet resident. Published under rt.mu wherever its inputs change.
type hostLedger struct {
	charge, pending float64
	cores           int
	attempts        map[attemptKey][2]float64
}

// Call with rt.mu held.
func (rt *modelRuntime) publishHostLedgerLocked() {
	now := time.Time{}
	if rt.clock != nil {
		now = rt.clock.Now()
	}
	l := &hostLedger{attempts: map[attemptKey][2]float64{}}
	for _, j := range rt.batchJobs {
		if a := rt.batchSupervisors[jobKey(j)]; a != nil {
			j = a.admissionJob()
		}
		if j.ReleaseConfirmed {
			continue
		}
		owner := allocationMachine(&rt.memoryMachine, j.AllocatedDevices)
		sample := rt.batchHostMemorySamples[jobKey(j)]
		c, p := attemptRAMCommitment(&j, owner, sample, now, hostNeed(owner, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB))
		l.cores += frozenCPUCharge(&j)
		l.charge, l.pending, l.attempts[jobKey(j)] = l.charge+c, l.pending+p, [2]float64{c, p}
	}
	rt.hostLedger.Store(l)
}

// hostChargesExcept is the published ledger without one attempt: what every
// other attempt is charged, and the part of that not yet resident.
func (rt *modelRuntime) hostChargesExcept(key attemptKey) (charge, pending float64) {
	l := rt.hostLedger.Load()
	if l == nil {
		return 0, 0
	}
	own := l.attempts[key]
	return max(0, l.charge-own[0]), max(0, l.pending-own[1])
}

// Queue authorization can outlast preparation or any sensor read. Revalidate
// the exact local reservation after those reads and before releasing a batch.

type nativeStartupMemory struct {
	physicalRoomGB float64
	residentGB     float64
}

func (rt *modelRuntime) checkBatchLaunchMemory(ctx context.Context, launch HostLaunch) error {
	attempt, err := strconv.Atoi(launch.Attempt)
	key := attemptKey{launch.Key, attempt, launch.Session}
	rt.mu.Lock()
	actor := rt.batchSupervisors[key]
	rt.mu.Unlock()
	free, known := 0.0, false
	if rt.poolHostMemorySource != nil {
		var probeErr error
		free, probeErr = rt.poolHostMemorySource(ctx)
		known = probeErr == nil && validMemoryValue(free)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.admissionMu.Lock()
	defer rt.admissionMu.Unlock()
	if err != nil || actor == nil || rt.batchSupervisors[key] != actor || launch.Machine != rt.machine || actor.admissionJob().State == "stopping" || actor.admissionJob().ReleaseConfirmed {
		return fmt.Errorf("%w: batch admission custody changed", errWorkerMemory)
	}
	job := actor.job
	if !pooledMemory(&job) {
		Worker{Machine: rt.memoryMachine}.acceptMemoryOffer(&job)
	}
	pools := memoryPools(&job)
	if pools.MeasuredRAM && machineTarget(&rt.memoryMachine).OS == "darwin" {
		for peerKey, peer := range rt.batchSupervisors {
			if peerKey != key && !peer.admissionReleased.Load() && (darwinFloorRAM(&pools) || darwinFloorRAM(peer.job.Memory)) {
				return checkMemoryPool(pools.launchRAMGB(), 0, pools.KeepGB, 0, false)
			}
		}
	}
	if ledger := rt.hostLedger.Load(); ledger != nil {
		if capacity, reason := cpuCapacity(&rt.memoryMachine); reason == "" && ledger.cores > capacity {
			return refuseAdmission("aggregate_cpu_allowance", "cores", float64(ledger.cores), float64(capacity), false)
		}
	}
	held, pending := rt.hostChargesExcept(key)
	gate := HostRAMGate{RawGB: free, HeldGB: held, PendingGB: pending}
	refusal := gate.check(&rt.memoryMachine, pools, known)
	if pools.MeasuredRAM {
		return refusal
	}
	resident := launch.NativeResidentGB
	measured := resident != nil && validMemoryValue(*resident)
	room := gate.physicalRoom(pools.KeepGB)
	if launch.NativeStartup == "first_member" {
		actor.nativeStartupRAM = nil
		if refusal == nil && measured {
			actor.nativeStartupRAM = &nativeStartupMemory{physicalRoomGB: room, residentGB: *resident}
		}
	}
	if d, ok := refusal.(*admissionError); ok && known && measured && launch.NativeStartup == "continuation" &&
		actor.nativeStartupRAM != nil && d.detail.Required > room {
		// Charge only startup growth supported by both the exact cgroup
		// and the decline in physical room after pending peer growth.
		first := actor.nativeStartupRAM
		d.detail.StartupGB = max(0, min(first.physicalRoomGB-room, *resident-first.residentGB))
	}
	return refusal
}

func (rt *modelRuntime) close() error {
	rt.mu.Lock()
	rt.closing = true
	rt.mu.Unlock()
	rt.wg.Wait()
	return nil
}
