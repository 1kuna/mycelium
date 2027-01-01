package worker

import (
	"archive/tar"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/procenv"
	"mycelium/v7/room"
)

// attempt is one exact attempt this worker holds. Its goroutine (life) owns
// the launch path, the process wait and the finish; the loop changes it only
// through haltLocked, releaseLocked and abandonLocked.
type attempt struct {
	pipelineFault *contract.Cause // protected by worker.mu
	ref           contract.AttemptRef
	launch        contract.Launch
	priority      string // the job's, as its tree is served now
	dirs          contract.AttemptDirs
	xpu           bool // cooperative: never killed for a planned stop, never frozen

	ctx        context.Context // ends when the attempt is let go (stale, sleep, release)
	cancel     context.CancelFunc
	launchCtx  context.Context // also ends on a stop before the command starts
	stopLaunch context.CancelFunc
	exited     chan struct{} // closed when the process tree is gone
	released   chan struct{} // closed when the queue acknowledged the result or refusal

	// Used only by the life goroutine.
	wall    <-chan time.Time
	pub     Publisher
	pubStop context.CancelFunc
	pubDone chan struct{}
	spool   *spool
	envKeys []string // holds acquired by this worker process
	replay  bool     // a pre-start record recovered from another worker
	promise *diskPromise

	// Guarded by worker.mu.
	writing         chan struct{} // non-nil while a replicated record is being synced
	rec             record
	phase           contract.AttemptPhase
	deviceUse       deviceUse
	beside          besideUse
	mainAt          *time.Time     // when the command itself began (Process.Started); nil until it has
	firstRunReport  *time.Duration // command age in this worker's first running report
	cause           *contract.Cause
	refusalLog      []byte
	proc            contract.Process
	supervisor      contract.Process // suspended launch or environment step charged to this grant
	refusedSequence uint64
	refused         *contract.Refusal
	dropped         string // how dropping file cache for this launch went; "" didn't try
	stop            *stopReq
	mayMove         bool          // NodeConfig.MovesJobs
	stays           string        // why its last save failed for good: it can't leave this machine
	killing         bool          // a stop has an outstanding drain
	filesStay       bool          // see contract.AttemptReport
	held            string        // the same
	background      bool          // the tree yields to the owner, or to what outranks it: see backgroundRule
	keeps           float64       // cores that its processes may still use as before
	changing        bool          // it is on its way there, or back
	unsure          bool          // the last change failed or was only now made, or an earlier worker made it
	waitedBefore    time.Duration // for a processor, under earlier workers
	waitedKept      time.Duration // and in all, as the next one will find it
	cores           float64
	coreLog         coreLog
	coresAt, cpuAt  time.Time
	cpu             float64
	reading         contract.AttemptReading
	progress        *contract.ProgressReport
	saveProgress    contract.SaveProgress
	saveAdvancedAt  time.Time
	quiet           quiet
	check           quiet // of the extension's check that runs now
	checking        bool
	checkpoint      *contract.FileCheckpoint
	saveRefusal     string
	cleanupSince    time.Time // private installer still owns this grant after cancellation
	cleanupPending  *env.BuildCleanupPending
	settled         bool // the queue has the result
	discard         bool // the queue explicitly released a refused or abandoned grant
	cleaning        bool // end has begun: nothing reads the attempt's files any more
	letGo           bool // stale, slept or released while held: clean, then forget
	keepReport      bool // report "released" until a check-in acknowledges it
	releaseOnce     sync.Once
	recoveredHold   func() // environment hold while an unadopted tree may still exist

	recoveryCustodies []contract.Custody
}

func (w *worker) newAttempt(l contract.Launch, rec record) *attempt {
	a := &attempt{
		ref:      l.Ref,
		launch:   l,
		priority: l.Priority,
		dirs:     rec.Dirs,
		xpu:      l.Variant.Target.Platform == "xpu",
		exited:   make(chan struct{}),
		released: make(chan struct{}),
		rec:      rec,
		phase:    contract.PhaseStaging,
		mayMove:  w.cfg.Node.MovesJobs,
	}
	a.ctx, a.cancel = context.WithCancel(w.ctx)
	launchCtx := files.WithWriteOwner(a.ctx, a.ref)
	if l.Class != "production" {
		launchCtx = files.WithSpare(launchCtx)
	}
	a.launchCtx, a.stopLaunch = context.WithCancel(launchCtx)
	return a
}

func (a *attempt) report() contract.AttemptReport {
	at := a.mainStarted()
	r := contract.AttemptReport{Ref: a.ref, Phase: a.phase, Stopping: a.stop != nil, Started: at != nil, StartedAt: at, Cause: a.cause,
		Refused: a.refused, RefusalLog: a.refusalLog, ApplicationProgress: a.progress}
	if r.Cause == nil && a.saveRefusal != "" && a.phase == contract.PhaseRunning {
		r.Cause = &contract.Cause{Class: "host", Operation: "checkpoint", Code: contract.CauseCheckpointRefused, Reason: a.saveRefusal}
	}
	r.CanMove, r.StaysWhy = a.leaving()
	if a.live() && a.stop == nil {
		r.Priority = cmp.Or(a.priority, "normal")
	}
	// The first check-in after adoption can be the last chance to reclaim
	// a grant before the queue offers its replacement.
	if p, ok := a.proc.(interface{ LiveTree() bool }); ok && a.live() {
		r.LiveTree = p.LiveTree()
	}
	if a.stop != nil {
		r.StopKind, r.MemoryAtStop = a.stop.cause, a.stop.reading
		r.SaveProgress = a.saveProgress
	}
	if a.phase == contract.PhaseRefused && a.cause.ReservationSuperseded() {
		r.RefusedSequence = a.refusedSequence
	}
	r.PrivateData, r.FilesStay = a.rec.PrivateData, a.filesStay
	if a.phase == contract.PhaseExited {
		r.Held = a.held[:min(len(a.held), 300)]
	}
	r.LaunchProofSHA256 = a.rec.LaunchProofSHA256
	r.EnvironmentView = a.rec.EnvironmentView
	if a.phase == contract.PhaseReleased {
		r.Deletion = a.rec.Deletion
	} else {
		r.Checkpoint = a.checkpoint
	}
	return r
}

// mainStarted is when the command itself began: the runtime's record,
// which follows any sidecars' readiness, or the delivered result's. Caller
// holds w.mu.
func (a *attempt) mainStarted() *time.Time {
	if a.mainAt == nil && a.proc != nil {
		if t, ok := a.proc.Started(); ok {
			a.mainAt = &t
		}
	}
	return a.mainAt
}

// live reports whether the attempt still holds a process tree the worker controls.
func (a *attempt) live() bool {
	return a.proc != nil && !a.letGo && a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased
}

// inGuest is whether a machine that may save jobs whole runs this one in a
// guest. A queue from before Spec.Stays set SavesWhole for all of these too, and
// a job it launched can start again from its record. Go by SavesWhole alone once
// no such queue is left.
func inGuest(l *contract.Launch, devices []contract.Device) bool {
	return l.SavesWhole && !l.Variant.Network && !l.Variant.Sidecars && len(devices)+len(l.Variant.SidecarEnvironments) == 0 && l.Extension == nil && !l.Check
}

// moves reports a job that runs whole in a guest, which can freeze it.
func (a *attempt) moves() bool {
	p, ok := a.proc.(interface{ Moves() bool })
	return ok && p.Moves()
}

// savesSomething reports an attempt that may leave a save behind.
func (a *attempt) savesSomething() bool { return a.launch.Resumable || a.launch.SavesWhole }

// leaving says how this attempt's work can leave this machine, and if it can't, why.
func (a *attempt) leaving() (move, why string) {
	switch {
	case !a.live() || !a.mayMove:
		return "", ""
	case a.stays != "":
		return "", a.stays
	case a.moves():
		return contract.MoveProgram, ""
	case a.launch.Resumable:
		return contract.MoveSaves, ""
	case a.launch.NoRetainedData:
		return "", "this machine keeps nothing of its jobs"
	}
	return "", cmp.Or(a.launch.StaysWhy, "it runs directly on this machine and keeps no saves")
}

// stuck reports a killed setup step that only the kernel still holds.
func (a *attempt) stuck() bool { return a.cleanupPending != nil && a.cleanupPending.Stuck() }

// tree is the process tree whose memory a probe charges to the attempt: its
// command, or the setup step running before it.
func (a *attempt) tree() contract.Process {
	if a.live() {
		return a.proc
	}
	return a.supervisor
}

// deviceUse counts the union of overlapping process lifetimes, excluding
// staging, result publication and time spent waiting for a launch permit.
// Changes happen under worker.mu at process start, adoption and exact exit.
type deviceUse struct {
	active, observed, uncertain bool
	peers                       int
	since                       time.Time
	overlap                     time.Duration
}

func (w *worker) beginDeviceUse(a *attempt, observed bool) {
	if len(a.launch.Devices) == 0 || a.launch.WholeDevices {
		return
	}
	w.retireDeviceUses()
	_, timed := a.proc.(treeTiming)
	a.deviceUse = deviceUse{active: true, observed: len(a.launch.Devices) == 1, uncertain: !observed || !timed}
	w.changeDevicePeers(a, 1, w.clock.Now())
}

// Only runtimes that expose exit before log drain can establish sharing.
// An adopted tree can already be gone when its handle is returned.
type treeTiming interface {
	TreeExitAt() time.Time
}

// Retire exits in timestamp order before any new start or settlement.
// worker.mu serializes these boundaries. A slow log reader can delay Done
// for several peers, but cannot extend their shared interval.
func (w *worker) retireDeviceUses() {
	type ended struct {
		a  *attempt
		at time.Time
	}
	var exits []ended
	for _, a := range w.attempts {
		if proc, ok := a.proc.(treeTiming); ok && a.deviceUse.active {
			if at := proc.TreeExitAt(); !at.IsZero() {
				exits = append(exits, ended{a, at})
			}
		}
	}
	slices.SortFunc(exits, func(a, b ended) int { return a.at.Compare(b.at) })
	for _, exit := range exits {
		w.endDeviceUse(exit.a, exit.at)
	}
}

func (w *worker) endDeviceUse(a *attempt, at time.Time) {
	w.changeDevicePeers(a, -1, at)
	a.deviceUse.active = false
}

func (w *worker) changeDevicePeers(a *attempt, delta int, now time.Time) {
	for _, peer := range w.attempts {
		if peer == a || !peer.deviceUse.active || !slices.ContainsFunc(a.launch.Devices, func(id string) bool {
			return slices.Contains(peer.launch.Devices, id)
		}) {
			continue
		}
		if a.deviceUse.uncertain || peer.deviceUse.uncertain {
			a.deviceUse.observed, peer.deviceUse.observed = false, false
		}
		for _, use := range []*deviceUse{&a.deviceUse, &peer.deviceUse} {
			if use.peers == 0 {
				use.since = now
			}
			use.peers += delta
			if use.peers == 0 {
				use.overlap += max(0, now.Sub(use.since))
			}
		}
	}
}

// besideUse averages what the rest of the machine did while a tree ran. It
// subtracts the tree's own use from the host's counters, so staging, builds
// and services count as well as other attempts.
type besideUse struct {
	at             time.Time
	cpu            float64
	own, host      uint64
	used           float64 // cores the tree itself used between the last two readings
	seconds, cores float64 // observed time, and busy core-seconds of the others
	bytes          float64
}

func (b *besideUse) observe(s contract.Sample, r contract.AttemptReading, cpus int) {
	if !s.CPUTo.IsZero() && !s.CPUTo.After(b.at) {
		return // the processors have not been measured again since
	}
	next := *b
	next.at, next.cpu, next.own, next.host = s.At, r.CPUSeconds, r.Disk.Bytes(), s.DiskBytes
	if dt := s.At.Sub(b.at).Seconds(); !b.at.IsZero() && dt > 0 && next.host >= b.host {
		next.used = max(0, next.cpu-b.cpu) / dt
		next.seconds += dt
		next.cores += max(0, (float64(cpus)-s.FreeCPUs+s.BuildCPUs)*dt-(next.cpu-b.cpu))
		next.bytes += max(0, float64(next.host-b.host)-float64(next.own-min(next.own, b.own)))
	}
	*b = next
}

func (b *besideUse) load() *contract.Load {
	if b.seconds == 0 {
		return nil
	}
	return &contract.Load{Cores: b.cores / b.seconds, DiskBytesPerSecond: b.bytes / b.seconds}
}

func privateLaunch(l *contract.Launch) {
	l.NoRetainedData = true
	l.WorkerData = contract.WorkerDataEphemeral
	l.RetainEnvironment, l.CacheOnly = false, false
}

// keepsEnvironment reports that l's environment goes to this machine's cache
// although the rest of its files are deleted with it.
func (w *worker) keepsEnvironment(l *contract.Launch) bool {
	return l.KeepEnvironment && w.cfg.Node.StorageRole != contract.NoRetainedData
}

// startLocked takes a start directive. The custody record is written before
// anything else so a crash at any later point leaves something to clean.
func (w *worker) startLocked(l contract.Launch) {
	if l.NoRetainedData || w.noRetainedData || !w.inventory.RetainsData(l.InteractiveReserveGB) {
		privateLaunch(&l)
	}
	rec := record{Ref: l.Ref, Session: w.session, Launch: l, Pin: l.Pin, Granted: w.clock.Now(),
		PrivateData:          l.WorkerData == contract.WorkerDataEphemeral,
		PrivateInstallerLogs: true, ShieldsWheelCache: w.shieldsWheelCache}
	name, ok := attemptName(l.Ref)
	if ok {
		rec.Dirs = attemptDirs(w.cfg.Node.StateRoot, name)
		if _, unresolved := w.orphanHolds[rec.Dirs.Root]; unresolved {
			return
		}
	}
	a := w.newAttempt(l, rec)
	w.attempts[l.Ref] = a
	w.wg.Add(1)
	if !ok {
		a.cause = &contract.Cause{Operation: "start", Class: "host", Code: "attempt_identity_invalid"}
	} else if w.setupUsedLocked() > max(w.setupLimitLocked(), w.setupOffered) {
		// The queue granted this within the limit it was told. A reading that
		// went stale since only lowers what the next check-in offers.
		a.cause = &contract.Cause{Operation: "staging", Class: "host", Code: contract.CauseSetupBusy}
	} else if err := w.writeRecordLocked(a, rec); err != nil {
		log.Printf("worker: %s: custody record: %v", name, err)
		cause := &contract.Cause{Operation: "start", Class: "host", Code: "custody_unwritable"}
		a.cause = cmp.Or(cause.Headroom(err), cause)
	} else {
		go w.life(a)
		return
	}
	if a.cause.Code == contract.CauseDiskHeadroom {
		a.refused = diskRefusal(w.sample, nil)
		w.requestSample()
	}
	a.phase = contract.PhaseRefused
	go func() {
		defer w.wg.Done()
		w.finishAttempt(a, nil)
	}()
}

// life is the attempt's whole path: launch, run, settle, deliver, release,
// clean. At shutdown supervise handles any tree still running.
func (w *worker) life(a *attempt) {
	defer w.wg.Done()
	res := a.rec.Result
	launched := func() {}
	if res == nil && a.proc == nil {
		launched = w.claim(&a.launch)
	}
	defer launched()
	if a.replay && !w.prepareReplay(a) {
		return
	}
	// A pre-start record can be replayed once the first full check-in
	// reconciles it. A stale reply cancels it before this session can run.
	if res == nil && a.proc == nil && w.awaitBound(a.ctx) {
		ready := w.awaitLaunch(a.launchCtx)
		if a.ctx.Err() == nil && (ready || a.launchCtx.Err() != nil) {
			res = w.launch(a)
		}
	}
	launched()
	if res == nil && a.proc != nil {
		supervise := w.supervise
		if a.launch.Pipeline != nil {
			supervise = w.supervisePipeline
		}
		exit, ok := supervise(a)
		if !ok {
			return
		}
		a.endPromise()
		res = w.settle(a, exit)
	}
	a.endPromise()
	w.finishAttempt(a, res)
}

func (w *worker) finishAttempt(a *attempt, res *contract.AttemptResult) {
	if res != nil {
		var receipt string
		var recorded bool
		if p, ok := a.proc.(interface{ ExitReceipt() string }); ok {
			receipt = p.ExitReceipt()
		}
		if !w.retryCustody(a, func() error {
			w.lockRecord(a)
			defer w.mu.Unlock()
			if a.rec.Result != nil {
				return nil
			}
			rec := a.rec
			rec.Result, rec.ExitReceipt = res, receipt
			if err := w.writeRecordLocked(a, rec); err != nil {
				if w.cfg.Cluster != "" || receipt != "" {
					return err
				}
				log.Printf("worker: %v: custody record: %v", a.ref, err)
			} else {
				recorded = true
			}
			a.rec.Result, a.rec.ExitReceipt = res, receipt
			return nil
		}) {
			return
		}
		// PhaseExited and the fresh sample free compute independently of
		// Complete. Keep the files before this job can resume, once recovery
		// can deliver the recorded result without publishing the save again.
		requeues := res.Outcome == contract.OutcomePlanned || res.Outcome == contract.OutcomeHostFault
		if recorded && requeues && a.launch.Resumable && !a.rec.PrivateData && !a.launch.NoRetainedData &&
			a.launch.WorkerData != contract.WorkerDataEphemeral {
			if keeper, ok := a.pub.(interface{ Retain(context.Context) }); ok {
				keeper.Retain(a.ctx)
			}
		}
		w.deliver(a, *res)
		w.mu.Lock()
		receipt = a.rec.ExitReceipt
		w.mu.Unlock()
		if runner, ok := w.cfg.Runner.(interface {
			AcknowledgeExit(context.Context, string) error
		}); ok && receipt != "" {
			if !w.retryCustody(a, func() error { return runner.AcknowledgeExit(w.ctx, receipt) }) {
				return
			}
		}
	}
	if w.ctx.Err() != nil {
		return
	}
	select {
	case <-a.released:
	case <-a.ctx.Done():
	}
	if w.ctx.Err() == nil {
		w.end(a)
	}
}

// prepareEnvironment tries an attempt-owned view before ordinary preparation.
// The same launch request governs the fallback, including cache-only grants.
func (w *worker) prepareEnvironment(a *attempt, req contract.EnvRequest) (_ contract.Activation, err error) {
	defer func() {
		var pending *env.BuildCleanupPending
		if errors.As(err, &pending) {
			w.waitInstallerExit(a, pending)
		}
	}()
	shared := w.sharedHost(a)
	req.SharedHost = shared
	w.mu.Lock()
	ownerHere := w.sample.Owner.Personal && w.sample.Owner.OwnerHere
	w.mu.Unlock()
	req.PrepareStep = func(spec *contract.ProcessSpec) func() {
		if shared {
			// Priority is independent of prewarm's CPU-only environment.
			// Qualification must keep the grant's devices and sidecars.
			spec.Background = true
			if !a.launch.RAMProbe {
				spec.MemoryLimit = a.launch.MemoryLimit
			}
		}
		w.freeRoom(a.launchCtx, a)
		spec.Background = spec.Background || ownerHere
		spec.Record = func(contract.Custody) error { return w.admitStart(a) }
		if a.launch.CheckOnly { // the check is this job's command
			spec.Record = func(contract.Custody) error {
				if err := w.admitStart(a); err != nil {
					return err
				}
				return w.stillInContact()
			}
			spec.StartBefore = w.contactEnds
			spec.AuthorizeStart = func(handoff func() error) error {
				if err := w.awaitContact(a.launchCtx, a.ref); err != nil {
					return err
				}
				return handoff()
			}
		}
		done := w.trackSupervisor(a, spec)
		w.mu.Lock()
		a.check, a.checking, a.reading.SetupQuiet = quiet{}, spec.Check, 0
		w.mu.Unlock()
		return func() {
			w.mu.Lock()
			a.checking = false
			w.mu.Unlock()
			done()
		}
	}
	if w.keepsEnvironment(&a.launch) {
		return w.cfg.Envs.Prepare(a.launchCtx, req)
	}
	if a.launch.NoRetainedData {
		req.AttemptOnly = true
		return w.cfg.Envs.Prepare(a.launchCtx, req)
	}
	if req.Lent && runtime.GOOS == "linux" { // the overlay other jobs here get is made in their own sandbox, which a guest doesn't have
		req.PrivateRoot = ""
		return w.cfg.Envs.Prepare(a.launchCtx, req)
	}
	req.ViewFailed = func(reason string) { w.withdrawWheelViews(a.launchCtx, reason) }
	req.RecordReusedImageView = func(key string) error {
		w.lockRecord(a)
		defer w.mu.Unlock()
		a.rec.ImageViews = appendUnique(a.rec.ImageViews, []string{key})
		return w.writeRecordLocked(a, a.rec)
	}
	if a.launch.Variant.UsesIsolatedImages() || a.launch.Variant.UsesWheelImages() || req.Recipe.IsolatedImage() || req.Recipe.LockedWheels() {
		views := environmentViewsRoot(a.dirs)
		if err := removeAttemptTree(views); err != nil {
			reason := "the worker could not clear the previous environment view"
			return contract.Activation{ViewReason: reason}, env.LaunchFallbackFailure(err, reason, req.ViewFailed)
		}
		if runtime.GOOS == "linux" {
			root := w.imageCopyRoot(a.dirs.Root)
			req.ImageCopyRoot = root
			req.ResetImageCopies = sync.OnceValue(func() error { return removeAttemptTree(root) })
		}
		req.ViewRoot = filepath.Join(views, "main")
		req.RecordPublicEnvironment = func(key string) error {
			w.lockRecord(a)
			defer w.mu.Unlock()
			if !slices.Contains(a.rec.RetainedImages, key) {
				a.rec.RetainedImages = append(slices.Clone(a.rec.RetainedImages), key)
			}
			return w.writeRecordLocked(a, a.rec)
		}
		return w.cfg.Envs.Prepare(a.launchCtx, req)
	}
	reason := "the worker data policy uses an ordinary environment"
	switch {
	case req.Extension != nil || req.Check || req.Recipe.LockFile == "":
		reason = ""
		if req.PrivateRoot != "" {
			reason = privateInstallReason(a.launch.Variant)
		}
	case a.rec.PrivateData && !req.ForceImageCopy:
		view := req
		view.ViewRoot = filepath.Join(a.dirs.Scratch, "environment-view")
		if err := removeAttemptTree(view.ViewRoot); err != nil {
			return contract.Activation{}, err
		}
		view.RecordPublicEnvironment = func(key string) error {
			w.lockRecord(a)
			defer w.mu.Unlock()
			a.rec.PublicEnvironment = key
			return w.writeRecordLocked(a, a.rec)
		}
		if req.Recipe.Backend == "pixi" {
			req.RecordPublicEnvironment = view.RecordPublicEnvironment
		}
		act, err := w.cfg.Envs.Prepare(a.launchCtx, view)
		if err == nil {
			if act.View == nil && req.PrivateRoot == "" {
				return act, nil // shared preparation used the ordinary activation
			}
			ownsView := act.Dir == view.ViewRoot ||
				act.Overlay != nil && act.Overlay.Root == view.ViewRoot && act.Overlay.Image == act.Dir
			if act.View == nil || !ownsView {
				act.CloseViews()
				w.cfg.Envs.Release(act.HeldKeys...)
				return contract.Activation{}, errors.New("public environment did not return an attempt-owned view")
			}
			return act, nil
		}
		w.cfg.Envs.Release(act.HeldKeys...)
		if a.launchCtx.Err() != nil {
			return contract.Activation{}, a.launchCtx.Err()
		}
		reason = env.WheelImageReason(err)
		if reason == "" {
			return contract.Activation{}, err
		}
	}
	// An attempt-owned install reports the reason while it runs.
	if req.PrivateRoot != "" && reason != "" {
		w.lockRecord(a)
		a.rec.EnvironmentView = &contract.EnvironmentView{Reason: reason}
		err := w.writeRecordLocked(a, a.rec)
		w.mu.Unlock()
		if err != nil {
			return contract.Activation{}, err
		}
		w.poke()
	}
	act, err := w.cfg.Envs.Prepare(a.launchCtx, req)
	if reason != "" {
		act.ViewReason = reason
	}
	return act, err
}

// Keep the attempt and its reservation through a delayed installer stop.
// Shutdown leaves the installer journal for the successor to settle.
func (w *worker) waitInstallerExit(a *attempt, pending *env.BuildCleanupPending) {
	w.mu.Lock()
	pending.FinishStage(w.ctx, w.clock, w.period)
	a.cleanupSince, a.cleanupPending = w.clock.Now(), pending
	w.mu.Unlock()
	w.poke()
	select {
	case <-w.ctx.Done():
		return
	case <-pending.KillReturned:
	}
	w.poke()
	select {
	case <-w.ctx.Done():
		return
	case <-pending.Exited:
	}
	w.mu.Lock()
	a.cleanupSince, a.cleanupPending = time.Time{}, nil
	w.mu.Unlock()
	w.poke()
}

// launch stages, prepares and starts the command. It returns a result only
// for a stop that arrived before the command began; otherwise the attempt
// is running (a.proc set), refused, or let go.
func (w *worker) launch(a *attempt) *contract.AttemptResult {
	l := &a.launch
	// A resumed attempt may choose a view after its previous worker fell
	// back to an attempt-local install. Settle the old writer first.
	if a.rec.PrivateData && !w.settlePrivateInstall(a) {
		return nil
	}
	if res, stopped := w.interrupted(a); stopped {
		return res
	}
	if l.Variant.Form != nil && l.Variant.Form.Kind == contract.FormGPU {
		cause := &contract.Cause{Operation: "launch", Class: "form", Code: contract.CauseFormRefused,
			Reason: "automatic GPU translation has been retired"}
		return w.refuse(a, cause, nil)
	}
	// A replay can encounter a tighter limit than the original grant.
	w.mu.Lock()
	// The adaptive window controls new custody. A smaller window must
	// not discard staging already admitted, including recovered attempts.
	cap := w.cfg.Node.SetupPermits
	admitted := w.attempts[a.ref] == a && a.phase == contract.PhaseStaging && (cap == 0 || w.setupUsedLocked() <= cap)
	w.mu.Unlock()
	if !admitted {
		return w.refuse(a, &contract.Cause{Operation: "staging", Class: "host", Code: contract.CauseSetupBusy}, nil)
	}
	if l.RAMProbe {
		w.mu.Lock()
		eligible := w.inventory.EnforcesRAMProbe(l.Variant)
		w.mu.Unlock()
		if !eligible || l.MemoryLimit == 0 || l.MemoryLimit != l.Expected["ram"] || len(l.Devices) > 0 ||
			len(l.Sidecars) > 0 || l.Extension != nil || l.Pipeline != nil || l.SavesWhole || l.Class == "production" || l.Class == "interactive" {
			return w.refuse(a, &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseRAMProbeUnavailable}, nil)
		}
	}
	devices, cause := w.devicesFor(a)
	if cause != nil {
		return w.refuse(a, cause, nil)
	}
	if err := makeDirs(a.dirs); err != nil {
		return w.refuse(a, &contract.Cause{Operation: "staging", Class: "host", Code: "attempt_dirs"}, err)
	}
	if l.Pipeline != nil {
		if err := os.MkdirAll(filepath.Join(a.dirs.Root, pipelineDir), 0o700); err != nil {
			return w.refuse(a, &contract.Cause{Operation: "staging", Class: "host", Code: "attempt_dirs"}, err)
		}
	}
	if err := w.promiseDisk(a); err != nil {
		return w.refuse(a, &contract.Cause{Operation: "staging", Class: "storage_full", Code: contract.CauseDiskHeadroom}, err)
	}
	w.mu.Lock()
	rec := a.rec
	w.mu.Unlock()
	sp, err := openAttemptSpool(rec)
	if err != nil {
		return w.refuse(a, &contract.Cause{Operation: "staging", Class: "host", Code: "attempt_dirs"}, err)
	}
	w.mu.Lock()
	a.spool = sp
	w.mu.Unlock()
	var staged uint64
	var findings []error
	if a.savesSomething() {
		a.pub = w.cfg.Publish(a.ref, a.dirs.Checkpoint, w.session)
		n, err := w.restore(a)
		if err != nil {
			findings = append(findings, err)
		}
		staged += n
	}
	st, err := w.cfg.Stager.Stage(a.launchCtx, *l, a.dirs.Work)
	if err != nil {
		findings = append(findings, err)
	}
	staged += st.Bytes
	if len(st.SharedModels) > 0 {
		w.lockRecord(a)
		a.rec.SharedModels = st.SharedModels
		err := w.writeRecordLocked(a, a.rec)
		w.mu.Unlock()
		if err != nil {
			findings = append(findings, err)
		}
	}
	staging := w.clock.Now().Sub(a.rec.Granted)
	wd, ok := workdir(a.dirs.Work, l.Workdir)
	if !ok {
		findings = append(findings, badWorkdir(l.Workdir))
	} else if err == nil && l.Workdir != "" && !filepath.IsAbs(l.Workdir) {
		info, err := os.Stat(wd)
		switch {
		case os.IsNotExist(err), err == nil && !info.IsDir():
			findings = append(findings, badWorkdir(l.Workdir))
		case err != nil:
			findings = append(findings, err)
		}
	}
	if err := errors.Join(findings...); err != nil {
		return w.refuse(a, causeOf(err, "staging_failed"), err)
	}
	phases := contract.SetupPhases{SlowestInput: st.SlowestInput}
	result, lateViewErr := w.prepareAndStart(a, st, staged, staging, wd, devices, "", &phases)
	if lateViewErr == nil {
		return result
	}
	if res, stopped := w.interrupted(a); stopped {
		return res
	}
	reason := env.WheelImageReason(lateViewErr)
	w.withdrawWheelViews(a.launchCtx, reason)
	w.lockRecord(a)
	a.rec.ImageViews = nil
	a.rec.EnvironmentView = &contract.EnvironmentView{Reason: reason}
	err = w.writeRecordLocked(a, a.rec)
	w.mu.Unlock()
	if err != nil {
		return w.refuseViewFallback(a, "the worker could not record the environment view fallback", err)
	}
	if err := environmentViewsIdle(w.cfg.Runner, a.dirs.Root); err != nil {
		return w.refuseViewFallback(a, "the worker could not verify that the previous environment view is idle", err)
	}
	fmt.Fprintf(ours{a.spool}, "environment: %s; retrying launch preparation\n", reason)
	result, _ = w.prepareAndStart(a, st, staged, staging, wd, devices, reason, &phases)
	return result
}

// prepareAndStart returns a retry signal only for a failed view attachment
// before its process began. The caller can switch activation without staging again.
func (w *worker) prepareAndStart(a *attempt, st contract.Staged, staged uint64, staging time.Duration, wd string, devices []contract.Device, fallbackReason string, phases *contract.SetupPhases) (*contract.AttemptResult, error) {
	if res, stopped := w.interrupted(a); stopped {
		return res, nil
	}
	l := &a.launch
	// One environment for the attempt's command and for the check that gates
	// it (#2909): procenv.Attempt around whichever activation each runs in.
	form, err := installForm(l, a.dirs)
	if err != nil {
		cause := &contract.Cause{Operation: "staging", Class: "host", Code: "attempt_dirs"}
		var changed *contract.CauseError
		if errors.As(err, &changed) {
			cause = &changed.Cause
		}
		return w.refuse(a, cause, err), nil
	}
	attemptEnv := func(act contract.Activation, inputs map[string]string) (map[string]string, env.ToolActivation) {
		job := procenv.Attempt(w.environ, l, a.dirs, act, inputs, devices, w.cfg.Node.Host)
		form(job)
		toolActivation := w.tools.Activate(job, l.Variant.Tools, l.Variant.ToolHints...)
		env.HideOtherSYCL(job, l.Env, act, l.Variant.Tools)
		if tmp := w.shortTemp(a.dirs.Tmp); tmp != a.dirs.Tmp {
			job["TMPDIR"], job["TMP"], job["TEMP"] = tmp, tmp, tmp
		}
		return job, toolActivation
	}
	// A check that runs before an ordinary job's command keeps that job's
	// models but never sees its inputs: the verdict is reused for later jobs
	// on this machine. A check job's own inputs are its declared check data.
	checkInputs := st.Env
	if !l.CheckOnly {
		checkInputs = maps.Clone(st.Env)
		maps.DeleteFunc(checkInputs, func(k, _ string) bool { return !strings.HasPrefix(k, contract.EnvModelPrefix) })
	}
	checkEnv := func(act contract.Activation) map[string]string {
		job, _ := attemptEnv(act, checkInputs)
		return job
	}
	var act contract.Activation
	var logs io.Writer = a.spool
	if l.Logs == "none" {
		logs = io.Discard
	}
	npm := npmRecipe(l)
	if l.Variant.Environment != nil || l.Extension != nil || l.Check {
		w.setPhase(a, contract.PhasePreparing)
		w.mu.Lock()
		host := w.inventory.Fingerprint
		w.mu.Unlock()
		req := contract.EnvRequest{Target: l.Variant.Target, Form: l.Variant.Form, Extension: l.Extension, Check: l.Check, Devices: devices, CacheOnly: l.CacheOnly,
			HostFingerprint: host, Args: l.Args, Logs: logs, PrivateOutput: l.Logs == "none", JobEnv: checkEnv, Isolation: l.Variant.Isolation, OOMScoreAdj: l.OOMScoreAdj,
			QualificationRoot: qualificationRoot(a.dirs), SidecarRecipes: l.Variant.SidecarEnvironments,
			ViewLeaseRoot:  a.dirs.Root,
			ForceImageCopy: fallbackReason != "",
			Lent:           inGuest(l, devices), // a frozen job knows it by the name it had when lent
			NoGPUServer:    l.NoGPUServer,
			Share:          contract.Share(l.Class, l.Priority)}
		if a.rec.PrivateData && !l.RetainEnvironment && !w.keepsEnvironment(l) {
			req.PrivateRoot = privateEnvironmentRoot(a.dirs)
			if npm != nil {
				req.PrivateRoot = privateNPMRoot(a.dirs)
			}
		}
		if l.CheckOnly {
			req.Recheck, req.CheckTimeout = true, l.WallTime // a check job's wall time bounds the check command
		}
		if l.Variant.Environment != nil {
			req.Recipe = *l.Variant.Environment
		}
		began := w.clock.Now()
		phase, phaseAt := "", began
		req.BuildPhase = func(next string) {
			if phase == next {
				return
			}
			now := w.clock.Now()
			elapsed := max(0, now.Sub(phaseAt))
			switch phase {
			case "wait":
				phases.Environment.Wait += elapsed
			case "install":
				phases.Environment.Install += elapsed
			case "activate":
				phases.Environment.Activate += elapsed
			case "publish":
				phases.Environment.Publish += elapsed
			}
			phase, phaseAt = next, now
		}
		act, err = w.prepareEnvironment(a, req)
		req.BuildPhase("")
		defer act.CloseViews()
		a.envKeys = append(a.envKeys, act.HeldKeys...)
		if res, stopped := w.interrupted(a); stopped {
			return res, nil
		}
		if fallbackReason == "" && act.ViewStartFailed && errors.Is(err, contract.ErrPublicViewUnavailable) {
			return nil, err
		}
		view := act.View
		if reason := cmp.Or(fallbackReason, act.ViewReason, env.WheelImageReason(err)); reason != "" {
			var reported contract.EnvironmentView
			if act.View != nil {
				reported = *act.View
			}
			reported.Reason = reason
			view = &reported
		}
		w.mu.Lock()
		a.rec.EnvironmentView = view
		w.mu.Unlock()
		if err != nil {
			if errors.Is(err, contract.ErrPublicViewUnavailable) {
				reason := cmp.Or(fallbackReason, env.WheelImageReason(err))
				return w.refuseViewFallback(a, reason, err), nil
			}
			if lost := causeOf(err, ""); lost.Code == contract.CauseContactLost || lost.Operation == "qualification" && lost.Class == "host" {
				return w.refuse(a, lost, err), nil // the check never began or the machine ended it, so it has no verdict
			}
			if errors.Is(err, env.ErrQualification) && a.launchCtx.Err() == nil {
				if l.CheckOnly {
					return w.checked(a, began, err), nil
				}
				return w.refuse(a, &contract.Cause{Operation: "qualification", Class: "host", Code: contract.CauseQualificationFailed,
					Reason: "the extension qualification check failed on this route. Fix the extension or the machine, then run myce extension check"}, err), nil
			}
			cause := causeOf(err, contract.CauseEnvironmentBuildFailed)
			return w.refuse(a, environmentFailure(cause, err, l.Logs != "none"), err), nil
		}
		if l.CheckOnly {
			return w.checked(a, began, nil), nil
		}
	}
	npmRoot := act.Dir
	if npm != nil {
		if !act.Lent {
			npmRoot, err = npmWorkspaceView(a.launchCtx, w.cfg.Sweeper, a.dirs, npm, act.Dir)
			if res, stopped := w.interrupted(a); stopped {
				return res, nil
			}
		}
		if err == nil {
			err = linkNPMModules(a.dirs.Work, l.Workdir, npm.LockFile, npmRoot, act.Lent)
		}
		if err != nil {
			return w.refuse(a, environmentFailure(causeOf(err, contract.CauseEnvironmentBuildFailed), err, l.Logs != "none"), err), nil
		}
		if npmRoot != act.Dir {
			act.Env = maps.Clone(act.Env)
			old := filepath.Join(act.Dir, "node_modules")
			modules := filepath.Join(npmRoot, "node_modules")
			act.Env["NODE_PATH"] = modules
			act.Env["PATH"] = strings.Replace(act.Env["PATH"], filepath.Join(old, ".bin"), filepath.Join(modules, ".bin"), 1)
		}
	}
	command, sidecars := l.Command, l.Sidecars
	if act.Command != nil {
		command, sidecars = act.Command, act.Sidecars
	}
	jobEnv, toolActivation := attemptEnv(act, st.Env)
	spec := contract.ProcessSpec{
		Target:          l.Variant.Target,
		Ref:             a.ref,
		Dirs:            a.dirs,
		Collects:        collects(l),
		Command:         command,
		Workdir:         wd,
		Env:             jobEnv,
		Sidecars:        sidecars,
		Devices:         devices,
		GPUServer:       !l.NoGPUServer && w.sharedCUDA(a) && contract.UsesGPUServer(l.Class, l.WholeDevices),
		Cores:           l.Cores,
		Threads:         l.Threads,
		OOMScoreAdj:     l.OOMScoreAdj,
		MemoryLimit:     l.MemoryLimit,
		RAMProbe:        l.RAMProbe,
		Isolation:       l.Variant.Isolation,
		Network:         l.Variant.Network,
		EnvironmentLoan: act.Loan,
		ReadRoots:       append(withRoot(w.cfg.Node.ReadRoots, act.Dir), act.SidecarRoots...),
		ExecRoots:       append(withRoot(w.cfg.Node.ExecRoots, act.Dir), act.SidecarRoots...),
		EnvOverlay:      act.Overlay,
		SidecarOverlays: act.SidecarOverlays,
		PreserveScratch: workerUsesScratch(l),
		ImageCopies:     act.ImageCopies,
		Background:      w.sharedHost(a),
		Production:      l.Class == "production",
		Share:           contract.Share(l.Class, l.Priority),
		Logs:            logs,
		DiscardOutput:   l.Logs == "none",
		LogAt:           a.spool.length() - a.spool.base,

		PrivateData:  a.rec.PrivateData,
		PlainPayload: l.Extension == nil,
		InputPaths:   slices.Sorted(maps.Values(st.Env)),
		EnvironmentStatus: func(status contract.EnvironmentView) {
			w.mu.Lock()
			view := a.rec.EnvironmentView
			if view == nil {
				view = &contract.EnvironmentView{}
			} else {
				copy := *view
				view = &copy
			}
			view.TemporaryMethod = status.Method
			view.TemporaryReason = status.Reason
			view.NPMReason = status.NPMReason
			a.rec.EnvironmentView = view
			w.mu.Unlock()
		},

		ManageSidecarStop: len(sidecars) > 0,
	}
	if inGuest(l, devices) {
		spec.Save = a.dirs.Checkpoint
	}
	// Only the first executable of a plain, frozen eval can be witnessed
	// before any payload has had a chance to change its files or environment.
	if l.Class == "eval" && st.Eval != nil && spec.Isolation == "sandboxed" &&
		l.Extension == nil && l.Variant.Environment == nil && len(l.Env) == 0 && wd == a.dirs.Work &&
		len(sidecars) == 1 && sidecars[0].Readiness != nil && len(sidecars[0].Env) == 0 {
		w.mu.Lock()
		inventory, session := w.inventory.Fingerprint, a.rec.Session
		w.mu.Unlock()
		spec.Eval = st.Eval
		spec.Eval.Machine, spec.Eval.Inventory = w.cfg.Node.Host, inventory
		spec.Eval.SessionSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte(session)))
	}
	if act.Overlay != nil || len(act.SidecarOverlays) > 0 {
		// The overlay's one writable view is mounted over its lower path.
		spec.ReadOnly = []string{filepath.Join(w.cfg.Node.CacheRoot, "environments")}
	}
	if l.RetainEnvironment && act.View == nil {
		cache := filepath.Join(w.cfg.Node.CacheRoot, "environments")
		// Unix sandboxes grant only the interpreter selected by each environment.
		if runtime.GOOS == "windows" || spec.Isolation == "" || spec.Isolation == "unsandboxed" {
			python := filepath.Join(cache, "python")
			spec.ReadRoots = withRoot(spec.ReadRoots, python)
			spec.ExecRoots = withRoot(spec.ExecRoots, python)
		}
		spec.ReadOnly = []string{cache}
		if !slices.Contains(act.ImageCopies, act.Dir) {
			spec.ReadOnly = append(spec.ReadOnly, act.Dir)
		}
	}
	if act.ExtensionRoot != "" {
		spec.ReadRoots = withRoot(spec.ReadRoots, act.ExtensionRoot)
	}
	if npm != nil {
		spec.ReadOnly = append(spec.ReadOnly, act.Dir)
		if npmRoot != act.Dir {
			spec.ReadOnly = append(spec.ReadOnly, npmRoot)
			spec.ReadRoots = append(spec.ReadRoots, npmRoot)
			spec.ExecRoots = append(spec.ExecRoots, npmRoot)
		}
		if runtime.GOOS == "linux" && !spec.Production && l.Class != "deadline" && !act.Lent && !inGuest(l, devices) {
			spec.NPMModules = filepath.Join(npmRoot, "node_modules")
		}
	}
	// Staged inputs can outlive an attempt. Bind opt-in interactive relays
	// to this specific launch without returning the proof to the queue.
	var launchDigest string
	if l.Class == "interactive" && len(sidecars) > 0 && l.Env[contract.EnvAttemptProof] == "required" {
		proof := rand.Text()
		spec.Env[contract.EnvAttemptProof] = proof
		launchDigest = fmt.Sprintf("%x", sha256.Sum256([]byte(proof)))
	}
	// The job runs only once its custody is on disk, so a restart at any
	// point either finds the tree to adopt or knows no job process ran.
	spec.Record = func(c contract.Custody) error {
		now := w.clock.Now()
		w.lockRecord(a)
		a.rec.Custody, a.rec.StartedAt, a.rec.Setup, a.rec.Staging, a.rec.Staged = &c, now, now.Sub(a.rec.Granted), staging, staged
		a.rec.EnvironmentHolds = localEnvironmentHolds(a.envKeys, act)
		a.rec.SetupPhases = *phases
		a.rec.LaunchProofSHA256 = launchDigest
		a.rec.ShieldsWheelCache = w.shieldsWheelCache
		a.rec.LogBase = a.spool.length() // the tree's output follows; nothing of it runs yet
		rec := a.rec
		err := w.writeRecordLocked(a, rec)
		w.mu.Unlock()
		if err != nil {
			return err
		}
		if err := writeEnvironmentHoldReceipt(rec); err != nil {
			log.Printf("worker: %v: environment hold receipt: %v", rec.Ref, err)
		}
		if err := w.admitStart(a); err != nil {
			return err
		}
		if l.StartBy != nil && !w.clock.Now().Before(*l.StartBy) {
			return startDeadlineExceeded
		}
		// The write can outlast contact. Waiting here would hold startMu, which
		// the check-in loop takes to upgrade, so hand the start back instead.
		return w.stillInContact()
	}
	if res, stopped := w.interrupted(a); stopped {
		return res, nil
	}
	startCtx := a.launchCtx
	if l.StartBy != nil {
		remaining := l.StartBy.Sub(w.clock.Now())
		if remaining <= 0 {
			return w.refuse(a, &startDeadlineExceeded.Cause, nil), nil
		}
		var cancel context.CancelFunc
		startCtx, cancel = context.WithTimeoutCause(startCtx, remaining, startDeadlineExceeded)
		defer cancel()
	}
	// An upgrade can proceed while a supervisor prepares. Hold the launch
	// lock only while recording custody and giving the supervisor authority.
	spec.AuthorizeStart = func(handoff func() error) error {
		if err := w.awaitContact(startCtx, a.ref); err != nil {
			return err
		}
		w.startMu.Lock()
		defer w.startMu.Unlock()
		if w.leavingLocked() {
			return errLaunchReexec
		}
		if err := context.Cause(startCtx); err != nil {
			return err
		}
		if l.StartBy != nil && w.clock.Now().After(*l.StartBy) {
			return startDeadlineExceeded
		}
		return handoff()
	}
	spec.StartBefore = w.contactEnds
	w.freeRoom(startCtx, a)
	if a.promise != nil {
		a.promise.base = attemptBytes(a.dirs)
		w.mu.Lock()
		a.rec.DiskBase = a.promise.base
		w.mu.Unlock()
	}
	proc, untrack, err := w.startSupervisor(startCtx, a, spec, toolActivation)
	if err != nil {
		if errors.Is(err, errLaunchReexec) {
			return nil, nil // the next process can replay the pre-start record
		}
		if errors.Is(err, startDeadlineExceeded) || context.Cause(startCtx) == startDeadlineExceeded {
			return w.refuse(a, &startDeadlineExceeded.Cause, nil), nil
		}
		if errors.Is(err, contract.ErrImageCopyUnavailable) {
			return w.refuseViewFallback(a, env.ImageCopyUnavailableReason, err), nil
		}
		if errors.Is(err, contract.ErrPublicViewUnavailable) {
			w.mu.Lock()
			unrecorded := a.rec.Custody == nil
			w.mu.Unlock()
			if fallbackReason == "" && proc == nil && unrecorded && (act.Overlay != nil || len(act.SidecarOverlays) > 0) {
				return nil, err
			}
			reason := cmp.Or(fallbackReason, env.WheelImageReason(err))
			return w.refuseViewFallback(a, reason, err), nil
		}
		return w.refuse(a, causeOf(err, "launch_failed"), err), nil
	}
	if a.promise != nil {
		go w.settlePromise(a, a.promise)
	}
	w.mu.Lock()
	a.proc, a.phase = proc, contract.PhaseRunning
	logBase := a.rec.LogBase
	w.beginDeviceUse(a, true)
	w.backgroundRule()
	defer untrack()
	// Read it now: its growth from the start is measured, and memory
	// readings run every detection period from here on.
	w.requestSample()
	if l.WallTime > 0 {
		a.wall = w.clock.After(l.WallTime)
	}
	switch {
	case a.letGo:
		w.stopTreeLocked(a, stopReq{})
	case a.stop != nil: // arrived while the command was being started
		pending := *a.stop
		a.stop = nil
		w.haltLocked(a, pending)
	}
	w.mu.Unlock()
	a.spool.setLogProcess(proc, logBase)
	w.poke()
	return nil, nil
}

// Try the real process allocation again when the OS reports exhaustion
// before creating a supervisor. Keep the grant and let its context govern
// cancellation, including an explicit owner start deadline.
func (w *worker) startSupervisor(ctx context.Context, a *attempt, spec contract.ProcessSpec, activation env.ToolActivation) (contract.Process, func(), error) {
	l := &a.launch
	reported := false
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, nil, err
		}
		w.startMu.Lock()
		reexec := w.leavingLocked()
		w.startMu.Unlock()
		if reexec {
			return nil, nil, errLaunchReexec
		}
		// A compiler or interpreter can change during staging or a long
		// process-capacity wait. Publish the new inventory before refusing.
		if activation.MetalUnavailable() {
			w.probeTools(ctx, env.ToolCheck{Names: []string{"metal"}})
			return nil, nil, &contract.CauseError{Cause: contract.Cause{
				Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged,
				Reason: "Metal Toolchain became unavailable after placement",
			}}
		}
		if l.ComparisonFingerprint != "" {
			w.mu.Lock()
			inv := w.inventory
			w.mu.Unlock()
			if len(l.Variant.Tools) != 0 {
				req := env.ToolCheck{Names: l.Variant.Tools, Verify: true}
				inv = w.probeTools(ctx, req.WithActivation(&activation))
			}
			if inv.ComparisonFingerprint(l.Variant) != l.ComparisonFingerprint {
				return nil, nil, &contract.CauseError{Cause: contract.Cause{
					Operation: "launch", Class: "host", Code: contract.CauseImplementationChanged,
					Reason: "the execution target or its tools changed after placement, resolve the command again",
				}}
			}
			if name := w.tools.PathConflict(spec.Env["PATH"], l.Variant.Tools, &activation); name != "" {
				return nil, nil, &contract.CauseError{Cause: contract.Cause{
					Operation: "launch", Class: "job", Code: "tool_path_conflict",
					Reason: "the job PATH hides the verified " + name + " executable, check run.env and the project lock",
				}}
			}
		}
		untrack := w.trackSupervisor(a, &spec)
		proc, err := w.cfg.Runner.Start(ctx, spec)
		if err == nil {
			return proc, untrack, nil
		}
		untrack()
		var failure *contract.CauseError
		if proc != nil || !errors.As(err, &failure) {
			return proc, nil, err
		}
		switch failure.Cause.Code {
		case contract.CauseProcessCapacity, contract.CauseDescriptorCapacity, contract.CauseSupervisorExecutableBusy:
		default:
			return proc, nil, err
		}
		w.mu.Lock()
		recorded := a.rec.Custody != nil
		w.mu.Unlock()
		if recorded {
			return nil, nil, err
		}
		if !reported {
			if a.launch.Logs != "none" {
				fmt.Fprintln(ours{a.spool}, failure.Cause.Reason)
			}
			reported = true
		}
		select {
		case <-w.clock.After(firstPeriod):
		case <-ctx.Done():
			return nil, nil, context.Cause(ctx)
		}
	}
}

var (
	errLaunchReexec       = errors.New("worker re-exec has begun")
	startDeadlineExceeded = &contract.CauseError{Cause: contract.Cause{
		Operation: "start", Class: "job", Code: "start_deadline_exceeded",
	}}
)

func (w *worker) refuseViewFallback(a *attempt, reason string, err error) *contract.AttemptResult {
	failure := env.LaunchFallbackFailure(err, reason, func(reason string) { w.withdrawWheelViews(a.launchCtx, reason) })
	return w.refuse(a, causeOf(failure, contract.CauseEnvironmentNotReady), failure)
}

// checked ends an extension check job (Launch.CheckOnly) with the check's
// verdict: it ran the variant's check on the granted devices and runs no
// command. A failed check is the job's result, never a host fault to retry.
func (w *worker) checked(a *attempt, began time.Time, err error) *contract.AttemptResult {
	if res, stopped := w.interrupted(a); stopped {
		return res
	}
	w.mu.Lock()
	a.phase = contract.PhaseExited
	res := w.baseResult(a)
	w.mu.Unlock()
	res.StartedAt, res.Run = &began, w.clock.Now().Sub(began)
	if err != nil {
		fmt.Fprintf(ours{a.spool}, "extension check failed: %v\n", err)
		res.Outcome, res.Cause = contract.OutcomeJobFault, &contract.Cause{Operation: "qualification", Class: "job", Code: contract.CauseQualificationFailed}
		if a.launch.Logs != "none" {
			res.Cause.Reason = err.Error()
		}
		return &res
	}
	fmt.Fprintln(ours{a.spool}, "extension check passed")
	res.Outcome, res.Success = contract.OutcomeAccepted, true
	return &res
}

// interrupted reports a stop or let-go that ended the launch path before the command began.
func (w *worker) interrupted(a *attempt) (*contract.AttemptResult, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if a.letGo || w.ctx.Err() != nil {
		return nil, true
	}
	if a.stop == nil {
		return nil, false
	}
	a.phase = contract.PhaseExited
	outcome, cause := a.stop.outcome(nil)
	res := w.baseResult(a)
	res.Outcome, res.Cause = outcome, cause
	return &res, true
}

// A launch can disprove the last resource sample either before custody or
// in the supervisor. A missing runtime facility also warrants a new inventory.
func (w *worker) refreshAfterLaunchFault(cause *contract.Cause) {
	if cause.Operation != "launch" || cause.Class != "host" {
		return
	}
	if cause.Code == "launch_unavailable" {
		w.mu.Lock()
		w.readInv = true
		w.mu.Unlock()
	}
	w.requestSample()
}

func diskRefusal(sample contract.Sample, err error) *contract.Refusal {
	reading := sample.OutOfDisk("")
	reading.Need = files.RefusedNeed(err)
	for _, volume := range sample.Disk {
		if needed, ok := reading.Need[volume.ID]; ok {
			reading.Reason = "Last disk reading: " + volume.WriteSpace(needed)
			break
		}
	}
	reading.Content, reading.ContentBytes = files.RefusedContent(err)
	if !files.KeptRoom(err) { // the sample may be from before others wrote
		for id := range reading.Need {
			if room, ok := reading.Tried[id]; ok {
				reading.Tried[id] = files.ReservationRoom(err, room)
			}
		}
	}
	return &reading
}

// refuse ends a launch using the evidence at refusal. Flush the public reason
// before reporting the end, since the queue stops accepting logs after that.
func (w *worker) refuse(a *attempt, cause *contract.Cause, err error) *contract.AttemptResult {
	if res, stopped := w.interrupted(a); stopped {
		return res
	}
	pressure := cause.Headroom(err)
	if pressure != nil {
		cause = pressure
	}
	var refused *contract.Refusal
	if cause.Code == contract.CauseDiskHeadroom {
		w.mu.Lock()
		refused = diskRefusal(w.sample, err)
		w.mu.Unlock()
		if refused.Reason != "" {
			withReading := *cause
			withReading.Reason = refused.Reason
			if cause.Reason != "" {
				withReading.Reason = cause.Reason + ". " + refused.Reason
			}
			cause = &withReading
		}
		w.requestSample()
	} else if !cause.ReservationSuperseded() {
		if cause.Code == contract.CauseMemoryHeadroom {
			w.mu.Lock()
			reading := w.sample.WithInteractiveReserve(a.launch.InteractiveReserveGB).OutOfRAM("")
			w.mu.Unlock()
			refused = &reading
		}
		w.refreshAfterLaunchFault(cause)
	}
	if err != nil {
		if a.launch.Logs == "none" {
			log.Printf("worker: %v: launch refused (%s)", a.ref, cmp.Or(cause.DetailCode, cause.Code))
		} else if cause.ReservationSuperseded() {
			log.Printf("worker: %v: %s: %s", a.ref, cause.DetailCode, cause.Reason)
		} else if cause.Operation == "environment" {
			log.Printf("worker: %v: %s: %s; error: %.1024q", a.ref, cause.Code, cause.DetailCode, environmentErrorText(err))
		} else {
			log.Printf("worker: %v: %s: %v", a.ref, cause.Code, err)
		}
	}
	var refusalLog []byte
	if a.launch.Logs != "none" {
		refusalLog = env.QualificationOutput(err)
	}
	if a.spool != nil && a.launch.Logs != "none" && len(refusalLog) == 0 {
		if err != nil {
			if _, tail := env.InstallerEvidence(err); tail != "" {
				fmt.Fprintln(ours{a.spool}, tail)
			}
			var typed *contract.CauseError
			if cause.Operation == "environment" || pressure != nil || errors.As(err, &typed) {
				fmt.Fprintf(ours{a.spool}, "mycelium: launch refused (%s): %s\n", cmp.Or(cause.DetailCode, cause.Code), cmp.Or(cause.Reason, cause.Operation))
			} else {
				fmt.Fprintf(ours{a.spool}, "mycelium: launch refused (%s): %v\n", cause.Code, err)
			}
		}
		if w.awaitBound(a.ctx) {
			if err := w.retry(a, func() error { return w.flushAttempt(a.ctx, a, true) }); err != nil && a.ctx.Err() == nil {
				log.Printf("worker: %v: logs before the refusal: %v", a.ref, err)
			}
		}
		if res, stopped := w.interrupted(a); stopped {
			return res
		}
	}
	w.mu.Lock()
	a.phase, a.cause, a.refusalLog, a.refused = contract.PhaseRefused, cause, refusalLog, refused
	var miss *env.CacheMiss
	if errors.As(err, &miss) {
		// Withdraw the stale publication in the same check-in as its
		// refusal. A full sample can advertise it again after publication.
		ready := slices.Clone(w.diskReady)
		w.diskReady = slices.DeleteFunc(ready, func(key string) bool { return key == miss.Key })
		w.probeGeneration++
		w.requestSample()
	}
	// Report the lost capability with the refusal so a replan cannot
	// send this worker the same broken isolated build.
	if cause.Code == contract.CauseIsolatedBuildUnavailable && a.launch.Variant.UsesIsolatedImages() {
		w.withdrawIsolatedBuildsLocked(cause.Reason)
	}
	if cause.ReservationSuperseded() {
		// A heartbeat can race the refresh. Keep proving custody, but
		// do not let an in-flight probe masquerade as post-refusal.
		a.refusedSequence = max(a.refusedSequence, w.sample.Sequence)
		w.probeGeneration++
		w.refreshRAM = true
		w.requestSample()
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()
	w.poke()
	return nil
}

// A tree let go holds resources until it exits (an XPU tree drains cooperatively).
func (a *attempt) holdsResources() bool {
	return a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased && a.phase != contract.PhaseRefused && (!a.letGo || a.proc != nil || !a.cleanupSince.IsZero())
}

// A step has its own runtime identity, but spends its parent grant. Between
// entering Start and seeing the supervisor, a probe cannot pair host free
// with its footprint. Discard that capacity reading and sample again.
func (w *worker) trackSupervisor(a *attempt, spec *contract.ProcessSpec) func() {
	w.mu.Lock()
	w.probeGeneration++
	w.unpaired++
	w.mu.Unlock()
	spec.Observe = func(p contract.Process) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.unpaired--
		a.supervisor = p
		w.requestSample()
	}
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if a.supervisor == nil {
			w.unpaired--
		}
		a.supervisor = nil
		w.probeGeneration++
		w.requestSample()
	}
}

func (w *worker) sharedHost(a *attempt) bool {
	return a.launch.InteractiveReserveGB > 0 || w.cfg.Node.Role == "interactive"
}

// Record calls this with custody on disk and the supervisor still suspended.
// The grant already accounts for its own sample. A successor session starts
// its sequence over, so its readings always supersede inherited grants.
func (w *worker) admitStart(a *attempt) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.attempts[a.ref] != a || a.launchCtx.Err() != nil {
		return context.Canceled
	}
	planned := a.launch.PlannedOn
	// A prewarm can enter cleanup without advancing the sample sequence.
	if w.cleanupRAMLocked() == 0 && !w.sharedHost(a) && planned.Session == w.session && w.sample.Sequence <= planned.Sequence && !w.sharedCUDALocked(a) {
		return nil
	}
	lane, _ := w.inventory.Lane(a.launch.Variant.Target)
	mv := w.memoryViewLocked(w.sample.WithInteractiveReserve(a.launch.InteractiveReserveGB))
	if reason, short := room.Refuses(&mv, lane.RAMPool, a.launch.Devices, w.clock.Now()); reason != "" {
		log.Printf("worker: %v: launch refused: %s; expected_bytes=%d host_short_bytes=%d %s", a.ref, reason, a.launch.Expected["ram"], short, w.ramEvidence(&mv))
		return w.refuseRAMLocked(a, reason)
	}
	return nil
}

func (w *worker) sharedCUDA(a *attempt) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sharedCUDALocked(a)
}

func (w *worker) sharedCUDALocked(a *attempt) bool {
	return !a.launch.WholeDevices && slices.ContainsFunc(w.inventory.Devices, func(d contract.Device) bool {
		return d.UnifiedCUDA() && slices.Contains(a.launch.Devices, d.ID)
	})
}

func (w *worker) refuseRAMLocked(a *attempt, reason string) error {
	a.refusedSequence = w.sample.Sequence
	cause := contract.ErrLaunchRAM.Cause
	cause.Reason = reason
	if a.dropped != "" {
		cause.DetailCode = contract.DetailCacheNotFreed
		cause.Reason += a.dropped
		// Something fills that room as fast as a drop makes it, or drops fail.
		w.noDropsUntil = w.clock.Now().Add(noDrops)
		w.sample.Pools = w.withoutDropsLocked(w.sample.Pools)
	}
	return &contract.CauseError{Cause: cause, Err: contract.ErrLaunchRAM}
}

// noDrops is how long a drop that didn't let its launch start rules out others.
const noDrops = 10 * time.Minute

// withoutDropsLocked is pools with no cache to drop while drops don't help, so
// that the planner doesn't offer launches that need one. The caller holds w.mu.
func (w *worker) withoutDropsLocked(pools []contract.Pool) []contract.Pool {
	if !w.clock.Now().Before(w.noDropsUntil) {
		return pools
	}
	pools = slices.Clone(pools)
	for i := range pools {
		pools[i].ReleasableBytes = 0
	}
	return pools
}

// freeRoom has the machine's clean file cache dropped when a shared CUDA launch
// fits only then. CUDA has failed to allocate over cache the kernel counted as
// available (#3788), so admitStart then judges only what a new reading shows
// free. Running programs have to read their files again, so it happens for
// nothing less.
func (w *worker) freeRoom(ctx context.Context, a *attempt) {
	if !w.sharedCUDA(a) {
		return
	}
	w.mu.Lock()
	a.dropped = "" // an earlier step's drop says nothing about this one
	w.mu.Unlock()
	need := func() (short, cache, free uint64) {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, pl := range w.sample.Pools {
			if pl.Name == "ram" {
				cache, free = pl.ReleasableBytes, pl.FreeBytes-min(pl.FreeBytes, pl.ReclaimableBytes)
			}
		}
		mv := w.memoryViewLocked(w.sample.WithInteractiveReserve(a.launch.InteractiveReserveGB))
		return room.Short(&mv, a.launch.Devices, w.clock.Now()), cache, free
	}
	helps := func() bool { short, cache, _ := need(); return short > 0 && short <= cache }
	if !helps() {
		return
	}
	// Launches that wait together share one drop: the new reading shows its
	// room. Cache can fill that again while a launch still stages its files.
	w.dropping.Lock()
	defer w.dropping.Unlock()
	w.readMemory(ctx)
	if !helps() || ctx.Err() != nil {
		return
	}
	_, promised, before := need()
	began := w.clock.Now()
	err := w.cfg.Prober.DropCache(ctx)
	w.readMemory(ctx)
	short, _, after := need()
	w.mu.Lock()
	a.dropped = " after the worker dropped file cache"
	if err != nil {
		a.dropped = " and the worker could not drop file cache"
	}
	w.mu.Unlock()
	log.Printf("worker: %v: dropped file cache for a shared CUDA launch in %s: promised_bytes=%d gained_bytes=%d still_short_bytes=%d error=%v",
		a.ref, w.clock.Now().Sub(began).Round(time.Millisecond), promised, int64(after)-int64(before), short, err)
}

// readMemory waits for a reading that began after the call.
func (w *worker) readMemory(ctx context.Context) {
	w.mu.Lock()
	last := w.sample.Sequence
	w.mu.Unlock()
	for ctx.Err() == nil {
		w.observe(ctx, false)
		w.mu.Lock()
		read := w.sample.Sequence != last
		w.mu.Unlock()
		if read {
			return
		}
		select { // another launch is between its reading and its process
		case <-w.clock.After(firstPeriod):
		case <-ctx.Done():
		}
	}
}

// memoryViewLocked charges a reading with every attempt this worker holds, each
// at what it counts for. Cache the worker could still drop counts as in use: a
// launch needs what is free now. The caller holds w.mu.
func (w *worker) memoryViewLocked(s contract.Sample) contract.MachineView {
	s.Pools = slices.Clone(s.Pools)
	for i := range s.Pools {
		s.Pools[i].ReleasableBytes = 0
	}
	s.Relieves = true
	mv := contract.MachineView{Sample: s, Inventory: w.inventory, BuildRAM: w.cleanupRAMLocked()}
	atLeast := func(peak uint64, need map[string]uint64) map[string]uint64 {
		if peak > need["ram"] {
			if need = maps.Clone(need); need == nil {
				need = map[string]uint64{}
			}
			need["ram"] = peak
		}
		return need
	}
	for ref, held := range w.attempts {
		if !held.holdsResources() {
			continue
		}
		a, peak := contract.RunningAttempt{Ref: ref, Class: held.launch.Class, Devices: held.launch.Devices}, held.reading.HighWater["ram"]
		if a.Expected = atLeast(peak, held.launch.Expected); w.counts[ref] != nil {
			a.Known = atLeast(peak, w.counts[ref])
		}
		mv.Running = append(mv.Running, a)
	}
	return mv
}

// ramEvidence records the reading behind a memory decision and the room it
// left, so a later review doesn't have to infer either.
func (w *worker) ramEvidence(mv *contract.MachineView) string {
	return mv.Sample.RAMEvidence(room.RAM(mv, w.clock.Now()), len(mv.Running))
}

// devicesFor resolves the launch's devices against this machine's inventory
// and refuses a device that is gone, faulted, or held by another live
// attempt it can't share by the planner's own rule (contract.SharesDevice).
func (w *worker) devicesFor(a *attempt) ([]contract.Device, *contract.Cause) {
	w.mu.Lock()
	defer w.mu.Unlock()
	held := map[string]bool{}
	for _, other := range w.attempts {
		if other != a && other.holdsResources() &&
			!contract.SharesDevice(other.launch.WholeDevices, a.launch.WholeDevices) {
			for _, id := range other.launch.Devices {
				held[id] = true
			}
		}
	}
	var out []contract.Device
	for _, id := range a.launch.Devices {
		i := slicesIndex(w.inventory.Devices, id)
		if i < 0 || w.inventory.Devices[i].Fault != "" {
			return nil, &contract.Cause{Operation: "launch", Class: "host", Code: "device_unavailable"}
		}
		if identities := a.launch.DeviceIdentities; identities != nil {
			if expected, ok := identities[id]; !ok || expected != w.inventory.Devices[i].Identity {
				return nil, &contract.Cause{Operation: "launch", Class: "host", Code: "device_unavailable"}
			}
		}
		if held[id] {
			return nil, &contract.Cause{Operation: "launch", Class: "host", Code: "device_busy"}
		}
		out = append(out, w.inventory.Devices[i])
	}
	return out, nil
}

func slicesIndex(devices []contract.Device, id string) int {
	for i, d := range devices {
		if d.ID == id {
			return i
		}
	}
	return -1
}

// supervise waits for the tree to exit while the checkpoint publisher runs
// beside it, and applies the job's own wall time. It returns false at
// worker shutdown when the next worker will adopt the tree.
func (w *worker) supervise(a *attempt) (contract.Exit, bool) {
	if a.savesSomething() {
		if a.pub == nil { // adopted after a restart: publish beside the running tree again
			a.pub = w.cfg.Publish(a.ref, a.dirs.Checkpoint, w.session)
		}
		var ctx context.Context
		ctx, a.pubStop = context.WithCancel(a.ctx)
		a.pubDone = make(chan struct{})
		go func() {
			defer close(a.pubDone)
			if !w.awaitBound(ctx) {
				return
			}
			var first time.Time
			ctx = files.WithCheckpointRefusal(ctx, func(api *contract.APIError) {
				message := ""
				if api == nil {
					first = time.Time{}
				} else {
					now := w.clock.Now()
					if first.IsZero() {
						first = now
					}
					if now.Sub(first) < time.Minute {
						return
					}
					message = api.Message
				}
				w.mu.Lock()
				changed := a.saveRefusal != message
				a.saveRefusal = message
				w.mu.Unlock()
				if changed {
					w.poke()
				}
			})
			if err := a.pub.Run(ctx); err != nil && ctx.Err() == nil {
				log.Printf("worker: %v: checkpoint publisher: %v", a.ref, err)
			}
		}()
	}
	done := a.proc.Done()
	sidecars, _ := a.proc.(interface{ SidecarFailure() (string, bool) })
	var sidecarPoll <-chan time.Time
	if sidecars != nil {
		if _, managed := sidecars.SidecarFailure(); managed {
			sidecarPoll = w.clock.After(firstPeriod)
		}
	}
	for {
		select {
		case exit := <-done:
			return exit, true
		case <-sidecarPoll:
			sidecarPoll = nil
			reason, _ := sidecars.SidecarFailure()
			if reason != "" {
				w.mu.Lock()
				if a.live() && a.stop == nil {
					stop := stopReq{cause: contract.StopSidecar, reason: reason, save: a.launch.Resumable}
					if !stop.save {
						stop.grace = contract.SidecarStopGrace
					}
					w.haltLocked(a, stop)
					w.mu.Unlock()
					continue
				}
				w.mu.Unlock()
			}
			sidecarPoll = w.clock.After(firstPeriod)
		case <-a.wall:
			a.wall = nil
			w.mu.Lock()
			// The limit is for its own run, not for the time that work ahead
			// of it had the processors.
			if left := a.launch.WallTime + a.reading.Waited - w.clock.Now().Sub(a.rec.StartedAt); left > 0 {
				a.wall = w.clock.After(left)
			} else {
				w.haltLocked(a, stopReq{wall: true, save: a.launch.Resumable, reason: fmt.Sprintf("the job was still running at its wall time limit of %v", a.launch.WallTime)})
			}
			w.mu.Unlock()
		case <-w.ctx.Done():
			if w.cfg.Disposable {
				// The dev session removes the custody directory as soon as
				// workers return. Even a start racing shutdown reaches here.
				w.mu.Lock()
				if a.live() {
					w.stopTreeLocked(a, stopReq{grace: 10 * time.Second})
				}
				w.mu.Unlock()
				return <-done, true
			}
			if a.pubStop != nil {
				a.pubStop()
				// The successor will publish from this same checkpoint directory.
				<-a.pubDone
			}
			w.mu.Lock()
			waited := a.reading.Waited
			w.mu.Unlock()
			keepWaited(a.dirs, waited)
			return contract.Exit{}, false
		}
	}
}

// settle turns an exit into a result: publish the final save, then collect
// and upload outputs (or keep_on_failure files). The result is recorded in
// custody before delivery so a restart still sends it.
func (w *worker) settle(a *attempt, exit contract.Exit) *contract.AttemptResult {
	w.mu.Lock()
	if exit.PutAway && a.stop == nil { // the stop that asked for it was taken back before it was done
		a.stop = &stopReq{cause: contract.StopLeave, save: true}
	}
	end := exit.At
	if end.IsZero() {
		end = w.clock.Now()
	}
	if a.deviceUse.active {
		w.retireDeviceUses()
		if a.deviceUse.active {
			w.endDeviceUse(a, end)
		}
	}
	w.mu.Unlock()
	w.recordStop(a)
	close(a.exited)
	if a.pubStop != nil {
		a.pubStop()
		<-a.pubDone
	}
	w.mu.Lock()
	a.phase = contract.PhaseExited
	w.freeCoresLocked(a, end)
	w.checkExitCPULocked()
	w.backgroundRule()
	// Sample again with the exited tree out of the process list.
	w.requestSample()
	stop := a.rec.Stopped
	if stop != nil && stop.Kind == contract.StopSidecar &&
		(exit.OOM || exit.MemoryLimitHit || exit.DiskFull || exit.Cause != nil && exit.Cause.Code == contract.CauseGPUServerLost) {
		// A kernel resource failure or loss of the GPU server can also
		// explain the sidecar's death. Preserve that independent evidence.
		stop = nil
	}
	reading, pipelineFault, beside := a.reading, a.pipelineFault, a.beside.load()
	var ramAtExit *contract.Refusal
	if exit.OOM || exit.Cause != nil && exit.Cause.Code == contract.CauseMemoryHeadroom ||
		pipelineFault != nil && pipelineFault.Code == contract.CauseMemoryHeadroom {
		snapshot := w.sample.WithInteractiveReserve(a.launch.InteractiveReserveGB).OutOfRAM("")
		ramAtExit = &snapshot
	}
	res := w.baseResult(a)
	res.Refused = a.refused
	res.Run = w.clock.Now().Sub(a.rec.StartedAt)
	res.ExitedAt = exit.At
	if res.StartedAt != nil && !exit.MainAt.IsZero() && !exit.MainAt.Before(*res.StartedAt) {
		command := exit.MainAt.Sub(*res.StartedAt)
		res.Command, res.ExitedAt = &command, exit.MainAt
	}
	if a.deviceUse.observed && !a.deviceUse.uncertain && end.After(a.rec.StartedAt) {
		res.Run = end.Sub(a.rec.StartedAt)
		overlap := a.deviceUse.overlap
		res.DeviceOverlap = &overlap
	}
	w.mu.Unlock()
	w.poke()
	if a.ctx.Err() != nil {
		return nil
	}
	// Let a fresh sample free the exited tree's compute while item
	// uploads and deletion receipts still hold result custody.
	if a.launch.Pipeline != nil {
		w.cleanExitedPipeline(a)
	}
	if res.Run > 0 && reading.CPUSeconds > 0 {
		res.CPUCores = reading.CPUSeconds / res.Run.Seconds()
		res.CPU = &contract.CPUUse{Seconds: reading.CPUSeconds, WaitedSeconds: reading.Waited.Seconds()}
	}
	res.Disk, res.Beside = reading.Disk, beside
	if !exit.Signaled {
		code := exit.Code
		res.ExitCode = &code
	}
	if stop == nil && exit.OOM {
		// A kernel kill between samples can leave a zero reading. Keep
		// the high-water for the next grant regardless of who owned the limit.
		peak := res.Peaks["ram"]
		peak.Expected = a.launch.Expected["ram"]
		peak.Bytes, peak.Killed = max(peak.Bytes, exit.RAMPeak), true
		peak.OverE = peak.Bytes > peak.Expected
		res.Peaks["ram"] = peak
	} else if _, read := res.Peaks["ram"]; !read && reading.Ref != a.ref && len(a.launch.Devices) == 0 && stop == nil && exit.RAMPeak > 0 {
		// It ended before it was ever read. What the kernel counted also
		// holds the files it touched, so it is at most this large. That says
		// nothing of a run adopted late in its life, which may have read far
		// more, or of the memory a GPU driver took, which it leaves out.
		res.Peaks["ram"] = contract.PoolPeak{Bytes: exit.RAMPeak, Expected: a.launch.Expected["ram"], Clean: true}
	}
	switch {
	case stop != nil:
		res.Outcome, res.Cause = stop.Outcome, stop.Cause
		res.StopKind, res.MemoryAtStop = stop.Kind, stop.Memory
		if stop.Kind == contract.StopMemory {
			res.MemoryStopAt = w.clock.Now()
		}
	case exit.MemoryLimitHit:
		// The cap applies to the whole tree, including sidecar readiness.
		res.Outcome, res.Cause = contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"}
	case exit.DiskFull || exit.OOM:
		// New supervisors also set the legacy DiskFull flag. Keep their
		// precise launch reason when normalizing a resource exit.
		res.Outcome = contract.OutcomeHostFault
		if c := exit.Cause; c != nil && c.Operation == "launch" && c.Class == "host" {
			res.Cause = c.Headroom(nil)
		}
		if res.Cause == nil {
			launch := contract.Cause{Operation: "launch", Class: "host"}
			res.Cause = launch.Headroom(exit.ResourceError())
		}
		w.refreshAfterLaunchFault(res.Cause)
	case exit.Cause != nil:
		w.refreshAfterLaunchFault(exit.Cause)
		res.Outcome, res.Cause = contract.OutcomeJobFault, exit.Cause
		if exit.Cause.Class == "host" {
			res.Outcome = contract.OutcomeHostFault
		}
	case a.launch.Pipeline != nil && exit.Code == 0 && !exit.Signaled:
		res.Outcome, res.Cause = contract.OutcomeJobFault, &contract.Cause{Operation: "run", Class: "job", Code: "resident_exited", Reason: "keep the resident available until Mycelium requests retirement"}
	case exit.Code == 0 && !exit.Signaled:
		res.Outcome, res.Success = contract.OutcomeAccepted, true
		uploadStarted := w.clock.Now()
		outputs, cached, cause, err := w.uploadOutputs(a)
		res.Upload += w.clock.Now().Sub(uploadStarted)
		switch {
		case a.ctx.Err() != nil:
			return nil
		case err != nil:
			log.Printf("worker: %v: outputs: %v", a.ref, err)
			res.Outcome, res.Success, res.Cause = contract.OutcomeJobFault, false, cause
			if cause.Class == "host" {
				res.Outcome = contract.OutcomeHostFault
			}
		default:
			res.Outputs, res.OutputsCached = outputs, cached
		}
	default: // the command's own failure: r6.77's command_exit cause, which clients read the code from
		res.Outcome, res.Cause = contract.OutcomeJobFault, &contract.Cause{Operation: "command", Class: "command_exit", ExitCode: res.ExitCode}
		if signal := syscall.Signal(exit.Code - 128); exit.Signaled && signal > 0 {
			res.Cause.Code = "command_failed"
			res.Cause.Reason = fmt.Sprintf("the command was ended by signal %d (%v)", signal, signal)
		}
		if !exit.Signaled && a.launch.Logs != "none" {
			if hint := a.spool.commandHint(a.rec.LogBase); hint != "" {
				res.Cause.Code = "command_failed"
				res.Cause.Reason = fmt.Sprintf("the command exited with code %d. The log suggests you %s", exit.Code, hint)
			}
		}
	}
	if res.Cause != nil && res.Cause.Code == contract.CauseMemoryHeadroom {
		res.Refused = ramAtExit
	}
	if stop == nil {
		w.formResult(a, &res)
	}
	if a.pubDone != nil {
		if !w.publishFinal(a, &res) {
			return nil
		}
		if pub, ok := a.pub.(interface{ CheckpointNotices() []string }); ok && a.launch.Resumable {
			res.CheckpointNotices = pub.CheckpointNotices()
		}
	}
	if res.Outcome == contract.OutcomeJobFault {
		var paths []string
		for _, file := range a.launch.KeepOnFailure {
			paths = append(paths, file.Path)
		}
		uploadStarted := w.clock.Now()
		if !w.uploadKept(a, &res, paths) {
			return nil
		}
		res.Upload += w.clock.Now().Sub(uploadStarted)
	}
	if a.ctx.Err() != nil {
		return nil
	}
	if a.spool != nil && a.launch.Logs != "none" && len(res.CheckpointNotices) != 0 {
		if _, err := fmt.Fprint(a.spool, "\n", strings.Join(res.CheckpointNotices, "\n"), "\n"); err != nil {
			log.Printf("worker: %v: checkpoint notice in job log: %v", a.ref, err)
		}
	}
	return &res
}

// recordStop writes down what the stop makes of this exit before anything
// waits on the queue or lets the worker go, so the next worker settles the
// same exit the same way. Without it a job that saved and exited 0 would
// count as finished, and one that was killed as failed.
func (w *worker) recordStop(a *attempt) {
	w.lockRecord(a)
	defer w.mu.Unlock()
	if a.stop == nil || a.rec.Stopped != nil {
		return
	}
	s := &stopped{Kind: a.stop.cause, Memory: a.stop.reading}
	s.Outcome, s.Cause = a.stop.outcome(peaks(a.reading, a.launch.Expected))
	if fault := a.pipelineFault; fault != nil && s.Kind == contract.StopPipeline {
		s.Outcome, s.Cause = contract.OutcomeJobFault, fault
		if fault.Headroom(nil) != nil {
			s.Outcome = contract.OutcomeHostFault
		}
	}
	rec := a.rec
	rec.Stopped = s
	if err := w.writeRecordLocked(a, rec); err != nil {
		log.Printf("worker: %v: record stop: %v", a.ref, err)
	}
	a.rec.Stopped = s
}

// publishFinal publishes the save the job made on its way out, after exit
// and before the result, so the next attempt resumes from it. It returns
// false when the attempt was let go.
//
// Requeued jobs retry a temporarily unreadable save, or publish it on the
// next worker process after a restart. A stalled publication falls back to
// the previous save so the exited attempt can release.
func (w *worker) publishFinal(a *attempt, result *contract.AttemptResult) bool {
	if !w.awaitBound(a.ctx) {
		return false
	}
	ctx := a.ctx
	var blocked *contract.APIError
	publish := func() error {
		return w.finalWithin(a, max(result.Run/2, w.currentPeriod()))
	}
	if a.launch.Resumable {
		limit := max(contract.FirstSaveGrace, 2*a.launch.SaveTime)
		watched, stop := w.watchFinalUpload(ctx, limit)
		defer stop()
		ctx = files.WithCheckpointRefusal(watched, func(api *contract.APIError) { blocked = api })
		publish = func() error { return a.pub.Final(ctx) }
	}
	requeues := result.Outcome == contract.OutcomePlanned || result.Outcome == contract.OutcomeHostFault
	for {
		err := w.retryContext(ctx, a, publish)
		switch {
		case err == nil:
		case errors.Is(err, errNotWorthSending):
			log.Printf("worker: %v: sending its save takes longer than the %v it ran here; it goes on from the save before", a.ref, result.Run.Round(time.Second))
		case errors.Is(context.Cause(ctx), errFinalUploadIdle):
			log.Printf("worker: %v: final save made no progress; going on from the last accepted save", a.ref)
			if requeues && blocked != nil {
				cause := contract.Cause{Operation: "checkpoint", Class: "host", Code: contract.CauseCheckpointRefused}
				if result.Cause != nil {
					cause = *result.Cause
				}
				if cause.DetailCode == "" {
					cause.DetailCode = blocked.Code
				}
				cause.Reason = strings.TrimSpace(cause.Reason + " Final checkpoint was not accepted. " + blocked.Message)
				result.Cause = &cause
			}
		case a.ctx.Err() != nil || refused(err):
			w.giveUp(a, "final checkpoint", err)
			return false
		case errors.Is(err, contract.ErrCheckpointInvalid):
			log.Printf("worker: %v: final checkpoint: %v; resuming from the last accepted save", a.ref, err)
		case !requeues:
			log.Printf("worker: %v: final checkpoint: %v; sending the result", a.ref, err)
		default:
			log.Printf("worker: %v: final checkpoint: %v; keeping it and trying again", a.ref, err)
			w.mu.Lock()
			a.cause = &contract.Cause{Operation: "checkpoint", Class: "host", Code: causePublishPending}
			w.mu.Unlock()
			w.poke()
			select {
			case <-ctx.Done():
				if a.ctx.Err() != nil {
					return false
				}
			case <-w.clock.After(w.currentPeriod()):
			}
			continue
		}
		w.mu.Lock()
		a.cause = nil
		w.mu.Unlock()
		return true
	}
}

var errFinalUploadIdle = errors.New("the final save stopped making progress")

var errNotWorthSending = errors.New("the save is not worth sending")

// finalWithin gives a whole-program save a window while the queue answers.
// If the queue was silent during the window, the worker gives it another.
func (w *worker) finalWithin(a *attempt, limit time.Duration) error {
	ctx, cancel := context.WithCancelCause(a.ctx)
	defer cancel(nil)
	go func() {
		for {
			began := w.clock.Now()
			select {
			case <-ctx.Done():
				return
			case <-w.clock.After(limit):
			}
			if w.answered.Load() > began.UnixNano() {
				cancel(errNotWorthSending)
				return
			}
		}
	}()
	err := a.pub.Final(ctx)
	if err != nil && errors.Is(context.Cause(ctx), errNotWorthSending) {
		return errNotWorthSending
	}
	return err
}

// watchFinalUpload counts new offsets while the worker prepares and sends
// files. While the queue is deciding, check-ins distinguish a live queue
// making second copies from a silent queue.
func (w *worker) watchFinalUpload(parent context.Context, limit time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(parent)
	var mu sync.Mutex
	last := w.clock.Now()
	var publishingSince time.Time
	latest := func() time.Time {
		if !publishingSince.IsZero() {
			heard := time.Unix(0, w.answered.Load())
			if heard.After(publishingSince) && heard.After(last) {
				return heard
			}
		}
		return last
	}
	changed := make(chan struct{}, 1)
	wake := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	offsets := map[string]int64{}
	go func() {
		for {
			mu.Lock()
			wait := limit - w.clock.Now().Sub(latest())
			if wait <= 0 {
				cancel(errFinalUploadIdle)
				mu.Unlock()
				return
			}
			due := w.clock.After(wait)
			mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-due:
			case <-changed:
			}
		}
	}()
	upload := files.WithCheckpointPublishing(ctx, func(active bool) {
		mu.Lock()
		defer mu.Unlock()
		if active {
			publishingSince = w.clock.Now()
		} else {
			last = latest()
			publishingSince = time.Time{}
		}
		wake()
	})
	return files.WithUploadProgress(upload, func(file string, offset int64) {
		mu.Lock()
		defer mu.Unlock()
		if offset > offsets[file] {
			offsets[file], last = offset, w.clock.Now()
		}
	}), func() { cancel(nil) }
}

// causePublishPending: the attempt exited with a save the worker hasn't
// published yet for a local reason; it holds the result until it has.
const causePublishPending = "checkpoint_publish_pending"

// baseResult fills what every result carries. Caller holds w.mu.
func (w *worker) baseResult(a *attempt) contract.AttemptResult {
	return contract.AttemptResult{
		Ref:             a.ref,
		Machine:         w.cfg.Node.Host,
		Session:         w.session,
		Released:        true, // the tree is gone: exit was observed, or it never started
		Setup:           a.rec.Setup,
		Staging:         a.rec.Staging,
		StagedBytes:     a.rec.Staged,
		SetupPhases:     a.rec.SetupPhases,
		Quiet:           a.quiet.longest,
		Peaks:           peaks(a.reading, a.launch.Expected),
		PeakSamples:     a.reading.HighWater,
		StartedAt:       a.mainStarted(),
		EnvironmentView: a.rec.EnvironmentView,
	}
}

// uploadOutputs collects the command's declared outputs and sends them to
// the queue's file store, each from a handle opened beneath the work folder
// (confine), never by a path the job could redirect. Failing to collect is
// the command's fault: the outputs it left break their contract. Failing to
// send is Mycelium's: the file store or the way to it refused for good, so
// the cause is the host's.
func (w *worker) uploadOutputs(a *attempt) (contract.FileManifest, bool, *contract.Cause, error) {
	if len(a.launch.Outputs) == 0 {
		return nil, false, nil, nil
	}
	names, err := w.cfg.Collect(a.dirs.Work, a.launch)
	if err != nil {
		cause, ok := files.CauseOf(err)
		if ok && cause.Class == "host" {
			return nil, false, &cause, err
		}
		if cause.Operation == "output_contract" && cause.Reason != "" {
			cause.Reason = "the command exited with code 0, but its " + cause.Reason
		}
		return nil, false, &contract.Cause{Operation: "outputs", Class: "job", Code: "output_contract", Reason: cause.Reason}, err
	}
	out := contract.FileManifest{}
	cached := a.launch.CacheOutputs && len(names) > 0
	for _, name := range names {
		ref, adopted, err := w.putIn(a, a.dirs.Work, name, a.launch.CacheOutputs)
		switch {
		case jobsFile(err):
			return nil, false, &contract.Cause{Operation: "outputs", Class: "job", Code: "output_contract",
				Reason: fmt.Sprintf("the command exited with code 0, but its output %q was removed or replaced while it was being kept", name)}, err
		case err != nil:
			return nil, false, &contract.Cause{Operation: "outputs", Class: "host", Code: "output_upload"}, err
		}
		out[name] = ref
		cached = cached && adopted
	}
	return out, cached, nil, nil
}

func collects(l *contract.Launch) []string {
	names := slices.Collect(maps.Keys(l.Outputs))
	for _, k := range l.KeepOnFailure {
		names = append(names, filepath.ToSlash(k.Path))
	}
	return names
}

// uploadKept adds diagnostics to the existing failure cause, leaving the
// command's exit code and retry policy intact.
func (w *worker) uploadKept(a *attempt, res *contract.AttemptResult, paths []string) bool {
	kept := contract.FileManifest{}
	var warnings []string
	for _, path := range paths {
		f, err := confine.Open(a.dirs.Work, filepath.ToSlash(path))
		if err != nil && errors.Is(err, fs.ErrNotExist) && res.Kept[path].SHA256 == "" {
			continue // the command never produced this optional file
		}
		var local string
		if err == nil {
			// Older clients can fall back to the last retained attempt.
			// Keep the marker after retries so it masks any earlier archive.
			if a.ref.Attempt == 1 && path == contract.WrittenFiles && a.launch.Outputs[path] != "" &&
				res.Kept[path].SHA256 == "" && emptyReturnedFiles(f) {
				f.Close()
				continue
			}
			var ref contract.FileRef
			ref, _, err = w.putFile(a, f, false)
			if err == nil {
				w.clearKeptReport(a.ref, path)
			} else if a.ctx.Err() == nil && !requestStale(err) {
				local = w.saveKeptReport(a, path, f)
			}
			f.Close()
			if err == nil {
				kept[path] = ref
				continue
			}
		}
		if a.ctx.Err() != nil || requestStale(err) {
			return false
		}
		log.Printf("worker: %v: keep_on_failure %s: %v", a.ref, path, err)
		reason := "could not read the file"
		var api *contract.APIError
		switch {
		case errors.As(err, &api):
			reason = fmt.Sprintf("file storage refused the upload (HTTP %d)", api.Status)
			if status := http.StatusText(api.Status); status != "" {
				reason += ": " + status
			}
		case errors.Is(err, fs.ErrPermission):
			reason = "permission denied"
		case errors.Is(err, confine.ErrNotRegular), errors.Is(err, fs.ErrInvalid):
			reason = "expected a regular file beneath the work directory without symlinks"
		case errors.Is(err, fs.ErrNotExist):
			reason = "the file disappeared before it could be kept"
		}
		warnings = append(warnings, fmt.Sprintf("could not keep %q: %s%s", path, reason, local))
	}
	if len(warnings) > 0 && res.Cause != nil {
		cause := *res.Cause
		if cause.Class == "command_exit" && cause.Code == "" && cause.ExitCode != nil {
			cause.Code = "command_failed"
			cause.Reason = fmt.Sprintf("the command exited with code %d", *cause.ExitCode)
		}
		if cause.Reason != "" {
			warnings = append([]string{cause.Reason}, warnings...)
		}
		cause.Reason = strings.Join(warnings, ". ")
		res.Cause = &cause
	}
	res.Kept = nil
	if len(kept) > 0 {
		res.Kept = kept
	}
	return true
}

// The return wrapper writes a tar even when it found no files. Its empty
// marker carries no diagnostics. Inspect the already-open file without moving
// the offset or touching successful outputs and other keep_on_failure files.
func emptyReturnedFiles(f *os.File) bool {
	info, err := f.Stat()
	if err != nil || info.Size() > 10*1024 { // GNU tar pads its last record to 10 KiB.
		return false
	}
	tr := tar.NewReader(io.NewSectionReader(f, 0, info.Size()))
	marker, err := tr.Next()
	if err != nil || marker.Typeflag != tar.TypeReg || marker.Name != ".myce-left" || marker.Size != 0 {
		return false
	}
	_, err = tr.Next()
	return err == io.EOF
}

// putIn uploads the job's file rel beneath dir from one confined handle,
// retrying the upload as the queue allows.
func (w *worker) putIn(a *attempt, dir, rel string, wanted bool) (contract.FileRef, bool, error) {
	f, err := confine.Open(dir, rel)
	if err != nil {
		return contract.FileRef{}, false, err
	}
	defer f.Close()
	return w.putFile(a, f, wanted)
}

func (w *worker) putFile(a *attempt, f *os.File, wanted bool) (contract.FileRef, bool, error) {
	var ref, adopted contract.FileRef
	if cache, ok := w.cfg.Stager.(interface {
		Adopt(context.Context, *os.File, bool) contract.FileRef
	}); ok && !a.rec.PrivateData && !a.launch.NoRetainedData {
		// The producer's cache is the cheapest place for a second copy.
		adopted = cache.Adopt(a.ctx, f, wanted)
	}
	err := w.retry(a, func() (err error) { ref, err = w.cfg.Transfer.Put(a.ctx, f); return err })
	cached := adopted.SHA256 != "" && adopted == ref
	if info, statErr := f.Stat(); statErr == nil {
		ref.Executable = info.Mode()&0o100 != 0
	}
	return ref, cached, err
}

// jobsFile: the job left no regular file there (missing, a symlink on the
// path, a folder or a special file, or a name that leaves the folder).
func jobsFile(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, confine.ErrNotRegular) || errors.Is(err, fs.ErrInvalid)
}

// deliver sends the attempt's remaining logs, in order, and then its
// result. Offline it waits for the queue, one check-in period at a time.
func (w *worker) deliver(a *attempt, res contract.AttemptResult) {
	if !w.awaitBound(a.ctx) {
		return
	}
	accepted := func() bool {
		w.mu.Lock()
		defer w.mu.Unlock()
		return a.settled
	}
	if accepted() {
		return // recovery check-in already confirmed the transfer
	}
	res.Session = w.session
	if a.spool != nil {
		// Logs go first so they never trail the result, but only the
		// queue's refusal stops delivery: a local spool error never costs
		// the result its outputs.
		err := w.retry(a, func() error {
			if accepted() {
				return nil
			}
			return w.flushAttempt(a.ctx, a, true)
		})
		switch {
		case err == nil:
		case a.rec.PrivateData && requestStale(err):
			w.poke()
			return
		case refused(err) || a.ctx.Err() != nil:
			w.giveUp(a, "logs", err)
			return
		default:
			log.Printf("worker: %v: log spool: %v; sending the result", a.ref, err)
		}
	}
	err := w.retry(a, func() error {
		if accepted() {
			return nil
		}
		if !res.ExitedAt.IsZero() {
			res.AfterExit = max(res.Upload, w.clock.Now().Sub(res.ExitedAt))
		}
		err := w.cfg.API.Complete(a.ctx, res)
		var api *contract.APIError
		if errors.As(err, &api) && (api.Code == contract.CodeFileStoreBusy ||
			api.Code == contract.CodeArtifactUnknown && len(res.Kept) > 0) {
			// Retention is removing bytes the result names: send them
			// again. Content addressing gives the same refs.
			uploadStarted := w.clock.Now()
			defer func() { res.Upload += w.clock.Now().Sub(uploadStarted) }()
			if res.Success {
				if _, _, _, err := w.uploadOutputs(a); err != nil {
					return err
				}
			}
			if len(res.Kept) > 0 {
				previous := res.Kept
				if !w.uploadKept(a, &res, slices.Sorted(maps.Keys(previous))) {
					return context.Canceled
				}
				if !maps.Equal(previous, res.Kept) {
					w.lockRecord(a)
					rec, updated := a.rec, res
					rec.Result = &updated
					if err := w.writeRecordLocked(a, rec); err != nil {
						log.Printf("worker: %v: record updated failure report: %v; sending the result", a.ref, err)
					} else {
						a.rec = rec
					}
					w.mu.Unlock()
				}
			}
			again := *api
			again.Status = http.StatusServiceUnavailable
			return &again
		}
		return err
	})
	if err != nil {
		// The queue may have committed Complete before the reply was lost.
		// Check-in distinguishes that committed transfer from a stale run.
		if a.rec.PrivateData && requestStale(err) {
			w.poke()
			return
		}
		w.giveUp(a, "complete", err)
		return
	}
	w.mu.Lock()
	a.settled = true
	if a.rec.PrivateData {
		w.releaseLocked(a)
	}
	w.mu.Unlock()
}

// retry runs op until it succeeds, the queue refuses it for good, or the
// attempt is let go. Between tries it waits one check-in period: the worker
// is offline, and the next try is the next contact.
func (w *worker) retry(a *attempt, op func() error) error {
	return w.retryContext(a.ctx, a, op)
}

func (w *worker) retryContext(ctx context.Context, a *attempt, op func() error) error {
	for {
		err := op()
		again := err != nil && retryable(err) && ctx.Err() == nil
		w.mu.Lock()
		if a.held = ""; again {
			a.held = err.Error()
		}
		w.mu.Unlock()
		if !again {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

// requestStale handles the in-process sentinel and its HTTP representation.
func requestStale(err error) bool {
	var api *contract.APIError
	return errors.Is(err, contract.ErrStale) ||
		errors.As(err, &api) && api.Code == contract.CodeRequestStale
}

// refused: the queue answered and won't take the request (stale, or any
// other 4xx); asking again won't change it.
func refused(err error) bool {
	if errors.Is(err, contract.ErrStale) {
		return true
	}
	var api *contract.APIError
	return errors.As(err, &api) && api.Status != 0 && !retryable(err)
}

// retryable: a refusal (stale, or any other 4xx the queue answers) won't
// change by asking again, nor will a local file error or an invalid
// checkpoint; a lost connection or a 5xx will.
func retryable(err error) bool {
	if errors.Is(err, contract.ErrStale) || errors.Is(err, context.Canceled) || errors.Is(err, contract.ErrCheckpointInvalid) || errors.Is(err, errSpool) || errors.Is(err, errNotWorthSending) {
		return false
	}
	var api *contract.APIError
	if errors.As(err, &api) {
		return api.Status == 0 || api.Status >= 500 || api.Status == 408 || api.Status == 429
	}
	// A local file error is an open, write or sync (PathError) or a rename
	// (LinkError).
	var pe *fs.PathError
	var le *os.LinkError
	return !errors.As(err, &pe) && !errors.As(err, &le)
}

// giveUp lets go of an attempt the queue no longer owns (stale) or refused
// for good. At shutdown it does nothing: the next worker process carries on.
func (w *worker) giveUp(a *attempt, step string, err error) {
	if w.ctx.Err() != nil || a.ctx.Err() != nil {
		return
	}
	log.Printf("worker: %v: %s: %v; letting go", a.ref, step, err)
	w.mu.Lock()
	w.abandonLocked(a, false)
	w.mu.Unlock()
}

// keepFiles preserves the only local copy when the exit was lost. A check that
// was lost leaves none.
func keepFiles(res *contract.AttemptResult) bool {
	return res != nil && res.Cause != nil && res.Cause.Code == contract.CauseExitUnknown && res.Cause.Operation != "qualification"
}

func privateInstallReason(v contract.Variant) string {
	if r := env.PrivateInstallReason(v.Environment); r != "" {
		return r
	}
	for i := range v.SidecarEnvironments {
		if r := env.PrivateInstallReason(&v.SidecarEnvironments[i]); r != "" {
			return r
		}
	}
	return ""
}

func privateEnvironmentRoot(d contract.AttemptDirs) string {
	return filepath.Join(d.Scratch, "environment")
}

func privateNPMRoot(d contract.AttemptDirs) string {
	// The package tree lives outside the job's writable scratch and work
	// directories but is still removed with an ephemeral attempt.
	return filepath.Join(d.Root, "npm-environment")
}

func (w *worker) privateReplayGrant(a *attempt) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	if a.replay && a.rec.PrivateData && a.rec.Ref == a.ref && a.rec.Custody == nil && a.rec.StartedAt.IsZero() {
		return a.rec.Granted
	}
	return time.Time{}
}

func (w *worker) settlePrivateInstall(a *attempt) bool {
	if a.dirs.Root == "" {
		return true
	}
	replayGrant := w.privateReplayGrant(a)
	return w.retryCustody(a, func() error {
		if err := env.SettlePrivateBuilds(w.ctx, privateEnvironmentRoot(a.dirs), w.cfg.Runner, io.Discard, replayGrant); err != nil {
			return err
		}
		if npmRecipe(&a.launch) != nil {
			return env.SettlePrivateBuilds(w.ctx, privateNPMRoot(a.dirs), w.cfg.Runner, io.Discard, replayGrant)
		}
		return nil
	})
}

// end cleans the attempt after its tree is gone and its result settled or
// refused: directories, logs and custody record. A released attempt is
// reported once more as released; anything else is forgotten at once.
func (w *worker) end(a *attempt) {
	w.lockRecord(a)
	a.cleaning = true
	w.mu.Unlock()
	if a.spool != nil {
		a.spool.send.Lock() // wait out a flush already reading the spool
		a.spool.close()
		a.spool.send.Unlock()
	}
	w.mu.Lock()
	private := a.rec.PrivateData
	noProcess := a.rec.Custody == nil
	accepted := a.settled
	keep := !accepted && (private || a.rec.Custody != nil) || !private && keepFiles(a.rec.Result)
	if a.launch.NoRetainedData && a.discard {
		keep = false
	}
	w.mu.Unlock()
	defer w.cfg.Envs.Release(a.envKeys...)
	if private && noProcess && !w.settlePrivateInstall(a) {
		return
	}
	// The queue accepted the result, or released the attempt knowing it
	// holds none (abandoned or refused): delete with a receipt either way,
	// so every ephemeral attempt the queue lets go ends with proof.
	if private && (accepted || a.discard) {
		w.finishDeletion(a)
		return
	}
	if !w.retryCustody(a, func() error {
		w.lockRecord(a)
		defer w.mu.Unlock()
		if a.dirs.Root == "" || !a.launch.NoRetainedData && !w.custodyProofs && w.cfg.Cluster == "" {
			return nil
		}
		a.keepReport = true
		return w.rememberReleaseLocked(a, keep)
	}) {
		return
	}
	switch {
	case a.dirs.Root == "":
	case keep:
		if !w.retryCustody(a, func() error {
			if err := w.releaseImageCopy(a.dirs.Root); err != nil {
				return err
			}
			return w.preserveAttempt(a.dirs.Root, "exit or result custody unconfirmed")
		}) {
			return
		}
	default:
		if !w.retryCustody(a, func() error { return w.removeReleasedTree(a.dirs.Root) }) {
			return
		}
	}
	w.mu.Lock()
	if !a.rec.Released {
		if err := w.removeRecordLocked(a.ref); err != nil {
			log.Printf("worker: %v: custody record: %v", a.ref, err)
		}
	}
	if a.keepReport {
		a.phase, a.cause, a.checkpoint = contract.PhaseReleased, nil, nil
	} else if w.attempts[a.ref] == a {
		delete(w.attempts, a.ref)
	}
	w.mu.Unlock()
	w.poke()
}

func (w *worker) setPhase(a *attempt, p contract.AttemptPhase) {
	w.mu.Lock()
	a.phase = p
	w.mu.Unlock()
	w.poke()
}

// peaks keeps the RAM peak and the balanced device need for learning. Each
// card is still measured and charged individually. The largest high-water
// times the card count preserves enough space for the largest shard when
// admitting a future balanced split.
func peaks(r contract.AttemptReading, expected map[string]uint64) map[string]contract.PoolPeak {
	out := map[string]contract.PoolPeak{}
	var card contract.PoolPeak
	var cards, seen uint64
	for pool, e := range expected {
		bytes, ok := r.HighWater[pool]
		if pool == "ram" {
			if ok {
				out[pool] = contract.PoolPeak{Bytes: bytes, Expected: e, Clean: r.Clean, OverE: bytes > e}
			}
			continue
		}
		cards++
		card.Expected += min(e, ^uint64(0)-card.Expected)
		if ok {
			card.Bytes = max(card.Bytes, bytes)
			card.OverE = card.OverE || bytes > e
			seen++
		}
	}
	if seen > 0 {
		card.Bytes = min(card.Bytes, ^uint64(0)/cards) * cards
		card.Clean = r.Clean && seen == cards
		out["card"] = card
	}
	return out
}

// causeOf collects public findings and prefers a job fault over a host
// fault, so a temporary error cannot mask a refusal the submitter must fix.
func causeOf(err error, code string) *contract.Cause {
	var first *contract.Cause
	var details []string
	var collect func(error)
	collect = func(err error) {
		if group, ok := err.(interface{ Unwrap() []error }); ok {
			for _, other := range group.Unwrap() {
				collect(other)
			}
			return
		}
		var ce *contract.CauseError
		if !errors.As(err, &ce) {
			return
		}
		c := ce.Cause
		if first == nil || first.LaunchFaultCode() == "" && c.LaunchFaultCode() != "" {
			first = &c
		}
		if fault := c.LaunchFaultCode(); fault != "" {
			details = append(details, fault+": "+cmp.Or(c.Reason, c.Operation))
		}
	}
	collect(err)
	if first == nil {
		return &contract.Cause{Operation: "launch", Class: "host", Code: code}
	}
	if len(details) > 1 {
		first.Reason = strings.Join(details, "\n")
	}
	return first
}

// logs says whether the reason may quote the installer.
func environmentFailure(cause *contract.Cause, err error, logs bool) *contract.Cause {
	if cause.LaunchFaultCode() != "" || cause.Code == contract.CauseFormRefused {
		return cause
	}
	if cause.Code == contract.CauseEnvironmentNotReady {
		// This operation already classified the failure. The underlying
		// error may still identify the resource for local diagnostics.
		cause.Reason = cmp.Or(cause.Reason, "the environment cache is no longer ready")
		return cause
	}
	if headroom := environmentHeadroom(cause, err); headroom != nil {
		return headroom
	}
	if cause.Code == contract.CauseIsolatedBuildUnavailable {
		return cause
	}
	cause.Operation, cause.Code = "environment", contract.CauseEnvironmentBuildFailed
	if cause.DetailCode == "" {
		cause.DetailCode = contract.BuildDiagnosticSetup
	}
	if cause.BuildDiskReservationGrew() {
		cause.Reason = contract.BuildReservationReason
	} else if cause.DetailCode != contract.BuildDiagnosticLockVersion || cause.Reason == "" {
		cause.Reason = contract.BuildDiagnosticReason(cause.DetailCode)
	}
	if exit, _ := env.InstallerEvidence(err); exit != "" {
		cause.Reason += " (" + exit + ")"
	}
	if why := env.ResolverReason(err); logs && why != "" {
		cause.Reason += ": " + why
	}
	return cause
}

func environmentHeadroom(cause *contract.Cause, err error) *contract.Cause {
	c := *cause
	c.Operation = "environment"
	return c.Headroom(err)
}

func environmentErrorText(err error) string {
	var failure *contract.CauseError
	if errors.As(err, &failure) && failure.Err != nil {
		return failure.Err.Error()
	}
	return err.Error()
}

func badWorkdir(path string) error {
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "job", Code: "workdir_invalid",
		Reason: fmt.Sprintf("working directory %q must be a directory inside the staged source", path),
	}}
}

// workdir is the command's folder: the attempt's private work folder, a
// relative folder inside it (a source bundle's subfolder), or an absolute
// folder the environment resolved. A relative path may not leave the folder.
func workdir(work, rel string) (string, bool) {
	switch {
	case rel == "":
		return work, true
	case filepath.IsAbs(rel):
		return rel, true
	}
	return within(work, rel)
}

func withRoot(roots []string, dir string) []string {
	if dir == "" {
		return roots
	}
	return append(append([]string(nil), roots...), dir)
}

// within joins a clean relative path under root, refusing escapes.
func within(root, rel string) (string, bool) {
	if rel == "" || filepath.IsAbs(rel) || !filepath.IsLocal(rel) {
		return "", false
	}
	return filepath.Join(root, rel), true
}
