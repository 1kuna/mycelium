package myce

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Each actor exclusively owns an existing workerStore and its bulk I/O. The
// machine loop only exchanges small snapshots and never waits for preparation,
// checkpoint transfer, log upload or a result acknowledgement.
type attemptSupervisor struct {
	store       *workerStore
	job         Job
	mu          sync.Mutex
	report      AttemptReport
	diagnostics Machine
	directive   AttemptDirective
	worker      Worker
	connected   bool
	released    bool
	finished    bool
	stopping    atomic.Bool // Latched until exact-attempt release, including reconnects.
	admissionMu *sync.Mutex // Shared host ledger; never held for process I/O.
	err         error
	liveness    *attemptLivenessSampler
	wake        chan struct{}
	done        chan struct{}
	recovering  *process
	detached    bool               // Immutable for recovered actors; new actors publish under mu.
	custodian   *attemptCustodian  // Published under mu; owns immutable snapshots.
	preparing   context.CancelFunc // Stops preparation, never abandons a started process.

	admissionBlocked bool
	// Confirmed local cleanup; independent of result delivery.
	admissionReleased atomic.Bool
	nativeStartupRAM  *nativeStartupMemory // Exact first member's reading, under admissionMu.
	publication       *publicationProgress
}

func jobKey(j Job) attemptKey { return attemptKey{j.ID, j.Attempt, j.Session} }
func (a *attemptSupervisor) admissionJob() Job {
	j := a.job // Immutable execution identity; never inspect a process mutex here.
	if a.stopping.Load() {
		j.State = "stopping"
	}
	j.ReleaseConfirmed = a.admissionReleased.Load()
	return j
}
func (a *attemptSupervisor) releaseAdmission() {
	if a.admissionMu != nil {
		a.admissionMu.Lock()
		defer a.admissionMu.Unlock()
	}
	a.admissionReleased.Store(true)
}
func (a *attemptSupervisor) stopAdmission() {
	if a.admissionMu != nil {
		a.admissionMu.Lock()
		defer a.admissionMu.Unlock()
	}
	a.stopping.Store(true)
}
func (a *attemptSupervisor) snapshot() (AttemptReport, Machine, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.report
	if a.liveness != nil {
		r.Liveness = a.liveness.snapshot(a.worker.Clock.Now())
	}
	diagnostics := a.diagnostics
	if a.released && a.publication != nil {
		if progress := a.publication.snapshot(a.job, a.worker.Clock.Now()); progress != nil {
			diagnostics.ResultPublications = []ResultPublication{*progress}
		}
	}
	return r, diagnostics, a.finished, a.err
}

func (w Worker) sampleHeartbeatMemory(ctx context.Context, m *Machine, reports []AttemptReport, actors map[attemptKey]*attemptSupervisor) HostRAMGate {
	for i := range reports {
		// Inventory probes can outlast the original report while the actor
		// keeps sampling. Read its latest exact-attempt memory snapshot, with
		// no process or sensor I/O, before applying the original sample age.
		memory := (*CurrentHostMemory)(nil)
		key := attemptKey{reports[i].ID, reports[i].Attempt, reports[i].Session}
		if a := actors[key]; a != nil {
			a.mu.Lock()
			latest := a.report
			if latest.ID == key.job && latest.Attempt == key.attempt && latest.Session == key.session {
				memory = latest.CurrentHostMemory
				reports[i].memoryShadow = latest.memoryShadow
			}
			a.mu.Unlock()
		}
		// Freeze the independently advancing device sampler before the physical
		// headroom read. Later aging must not fetch newer allocation counters.
		memory = memory.aged(w.Clock.Now())
		if memory != nil {
			memory.deviceSample = nil
		}
		reports[i].CurrentHostMemory = memory
	}
	// Sample physical headroom after the attempt counters. Crediting newer
	// resident memory against older availability would spend its growth twice.
	gate := w.sampleHeartbeatHostMemory(ctx, m, devMemoryGuardPath)
	for i := range reports {
		reports[i].Liveness = reports[i].Liveness.aged(w.Clock.Now())
		reports[i].ApplicationProgress = reports[i].ApplicationProgress.aged(w.Clock.Now())
		reports[i].CurrentHostMemory = reports[i].CurrentHostMemory.aged(w.Clock.Now())
	}
	return gate
}

func (w Worker) sampleHeartbeatHostMemory(ctx context.Context, m *Machine, guardPath string) HostRAMGate {
	// An exclusive read fence pairs the qualification with the physical
	// reading. Dev startup cannot cross it, and an active dev runtime never
	// delays physical pressure sampling.
	var guard *os.File
	var guardErr error
	if m.CapabilityProfile != nil && m.CapabilityProfile.SystemMemoryBytes > 0 {
		guard, guardErr = lockDevMemory(guardPath, syscall.LOCK_EX|syscall.LOCK_NB)
	}
	hostFree, rawAvailable, err := w.sampleHostMemory(ctx)
	if guard != nil {
		guard.Close()
	}
	m.HostAvailableMemoryGB = hostFree
	if err != nil || !validMemoryValue(hostFree) {
		m.HostAvailableMemoryGB = 0
		m.HostMemoryError = "host RAM probe failed"
	}
	m.MemoryObservation = w.hostMemoryObservation(ctx, *m, rawAvailable, err, guardErr != nil)
	gate := HostRAMGate{}
	if m.HostMemoryError != "" || !validMemoryValue(rawAvailable) {
		gate.Unavailable = true
	} else {
		gate.RawGB = rawAvailable
	}
	return gate
}
func (a *attemptSupervisor) update(w Worker, d AttemptDirective, connected, admissionBlocked bool) {
	// A previous-release queue may withdraw a scarce-host yield until the
	// worker asks to deliver it, while the process continues normally.
	if d.Stop && (d.UserCancel || !scarceYieldStop(d.PriorityStop)) {
		a.stopAdmission()
	}
	w.stopAdmission = a.stopAdmission
	a.mu.Lock()
	a.worker, a.directive, a.connected = w, d, connected
	a.admissionBlocked = admissionBlocked
	if d.Stop && a.preparing != nil {
		a.preparing()
	}
	a.mu.Unlock()
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

// A previous-release queue authorizes a scarce-host stop just before delivery;
// the current queue allows the exact attempt it is stopping.
func (a *attemptSupervisor) authorizeYieldStop(ctx context.Context, w Worker) (bool, error) {
	var authorization struct {
		Allowed bool `json:"allowed"`
	}
	identity := Result{Machine: w.Machine.ID, Session: a.job.Session, Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}}
	err := w.Client.Call(ctx, "POST", "/api/workers/yield-stop", identity, &authorization)
	if err == nil && authorization.Allowed {
		// Authorization is durable stop custody, before persistence or signal
		// delivery can block. Reconnect never clears this latch.
		a.stopAdmission()
	}
	return err == nil && authorization.Allowed, err
}

func (a *attemptSupervisor) run(ctx context.Context) {
	defer close(a.done)
	a.mu.Lock()
	initial := a.worker
	a.mu.Unlock()
	ioCtx, cancelIO := context.WithCancel(ctx)
	defer cancelIO()
	if initial.serviceStop != nil {
		stopIO := context.AfterFunc(initial.serviceStop, cancelIO)
		defer stopIO()
	}
	defer initial.control.remove(a.job)
	s := a.store
	record := attemptRecordFor(&a.job, initial.Machine.ID)
	// A short observation retry must not cancel the operation it will consume.
	// Stop cancels this attempt context directly, including between start retries.
	prepareCtx, cancelPreparation := context.WithCancel(ctx)
	defer cancelPreparation()
	if initial.serviceStop != nil {
		stopPreparation := context.AfterFunc(initial.serviceStop, cancelPreparation)
		defer stopPreparation()
	}
	a.mu.Lock()
	a.preparing = cancelPreparation
	if a.directive.Stop {
		cancelPreparation()
	}
	a.mu.Unlock()
	p := a.recovering
	defer func() {
		a.mu.Lock()
		if a.liveness != nil {
			a.liveness.cancel()
		}
		a.mu.Unlock()
	}()
	defer func() {
		if p != nil {
			if p.custodian != nil {
				p.custodian.detach()
				return
			}
			p.deliver(initial.Clock.Now(), workerStop{kill: true})
			wake := time.NewTicker(10 * time.Millisecond)
			defer wake.Stop()
			var f workerFinish
			waiting := true
			for waiting {
				p.enforceGrace(initial.Clock.Now())
				select {
				case f = <-p.done:
					waiting = false
				case <-wake.C:
				}
			}
			if f.err != nil {
				a.mu.Lock()
				a.err = errors.Join(a.err, f.err)
				a.mu.Unlock()
			}
		}
	}()
	tick := time.NewTicker(min(initial.Interval, 100*time.Millisecond))
	defer tick.Stop()
	s.fileFinish.onReady = func() {
		select {
		case a.wake <- struct{}{}:
		default:
		}
	}
	wait := func() {
		select {
		case <-ctx.Done():
		case <-a.wake:
		case <-tick.C:
		}
	}
	finish := func(err error) {
		a.mu.Lock()
		a.diagnostics.FileTransfer = s.state.FileTransfer.fileTransferOutcome
		a.err, a.finished = err, true
		a.mu.Unlock()
	}
	var publicationBackoff retryBackoff
	var publicationRetryAt time.Time
	var publicationStarted time.Time
	// Uploaded bytes the queue accepted are progress, like an acknowledged log
	// batch: a later failure costs only the work since then (#2164).
	retryPublication := func(w Worker, err error) {
		now := w.Clock.Now()
		since := publicationStarted
		if progress := a.publication.uploadProgress(); progress.After(since) {
			since = progress
			publicationBackoff.progress()
		}
		publicationRetryAt = now.Add(publicationBackoff.next(err, now.Sub(since), w.Client.Jitter))
	}
	var preparationRetryAt time.Time
	var releaseSent, launchRefusalLogged bool
	recoveryProgress := a.recovering != nil
	for ctx.Err() == nil {
		a.mu.Lock()
		w, d, connected, admissionBlocked := a.worker, a.directive, a.connected, a.admissionBlocked
		a.mu.Unlock()
		w.Client.Clock = w.Clock
		w.Client = w.Client.WithProgressWatch()
		now := w.Clock.Now()
		if p != nil {
			if p.custodian != nil {
				a.mu.Lock()
				a.detached = true
				a.custodian = p.custodian
				a.mu.Unlock()
				p.custodian.updateStore(s)
			}
			p.enforceGrace(now)
			p.refreshEscapers(now)
			select {
			case f := <-p.done:
				if p.custodian != nil {
					p.custodian.updateStore(s)
				}
				w.control.remove(p.job)
				p = nil
				if f.err != nil {
					finish(fmt.Errorf("persist command result: %w", f.err))
					return
				}
				if !record.ownsResult(&f.result) {
					finish(errors.New("mismatched command result; custody retained"))
					return
				}
				if s.state.OperatorStopped {
					f.result = operatorOutcome(f.result, true)
				}
				f.result, f.err = applyWorkerWallTime(s.dir, a.job, f.result)
				if f.err != nil {
					finish(f.err)
					return
				}
				s.state.Result = &f.result
				if !f.result.ReleasePending {
					s.state.PID = 0
				}
				if err := s.save(); err != nil {
					finish(err)
					return
				}
			default:
			}
		}
		// A failed inventory/cleanup keeps custody, but must not freeze the
		// finished actor until a worker restart. Reuse recovery's exact process
		// identity checks; only confirmed cleanup can clear pending release.
		if s.state.Result != nil && !record.ownsResult(s.state.Result) {
			finish(errors.New("mismatched saved worker result; custody retained"))
			return
		}
		if p == nil && s.state.Result != nil && s.state.Result.ReleasePending && !s.extensionFiles.inFlight() {
			var fs memoryFS = osMemoryFS{}
			if w.memoryCeilings != nil {
				fs = w.memoryCeilings.fs
			}
			if s.cleanupOrphan(w.Clock, fs) == nil {
				if err := s.recordLocalRelease(record); err != nil {
					finish(err)
					return
				}
				if err := s.save(); err != nil {
					finish(err)
					return
				}
			}
		}
		if initial.serviceStop != nil && initial.serviceStop.Err() != nil {
			// Local process cleanup and durable result custody survive queue
			// loss. An unstarted assignment must also remain replayable.
			connected = false
			if p == nil && s.state.Result == nil && s.state.Custodian == "" {
				s.state.InputWriterPending = s.extensionFiles.inFlight() || s.nasPrepare.inFlight()
				cause := s.startFailureAt(a.job, launchRefused, context.Canceled, now)
				result := startFailureOutcome(Result{Machine: w.Machine.ID, Session: a.job.Session, Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, ReleasePending: s.state.InputWriterPending, Error: "worker service stopping before command started"}, cause)
				s.state.Result = &result
				if err := s.save(); err != nil {
					finish(err)
					return
				}
			}
		}
		if connected {
			if p == nil && s.state.Result == nil {
				if d.Stop && s.state.Custodian == "" {
					cause := s.startFailureAt(a.job, launchRefused, errAssignmentWithdrawn, now)
					r := startFailureOutcome(Result{Machine: w.Machine.ID, Session: a.job.Session, Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Error: cause.Error()}, cause)
					r = withStopProvenance(r, d.PriorityStop)
					s.state.Result = &r
				} else if s.state.Custodian != "" || !d.Hold && !admissionBlocked && !now.Before(preparationRetryAt) {
					var err error
					if err = persistUnadoptedCustodianStop(s, a.job, d, now); err == nil {
						p, err = w.startAssignedAttempt(prepareCtx, s, a.job)
					} else {
						err = fmt.Errorf("%w: detached stop persistence pending", errWorkerCheckpoint)
					}
					if s.state.Custodian != "" {
						a.mu.Lock()
						a.detached = true
						a.mu.Unlock()
					}
					if err != nil && !s.nasPrepare.inFlight() && !s.extensionFiles.inFlight() {
						// Finished staging/restore failures must not re-walk NAS at
						// actor speed. Pending copies still get consumed promptly;
						// Failed NAS discovery uses the idle probe interval; this
						// costs delayed recovery instead of repeated share walks.
						delay := w.Interval
						// A local input copy can finish just after returning
						// pending. Its late completion is not a failed NAS
						// preparation and must remain promptly consumable.
						if s.checkpointUnavailable && !a.job.FileTransport && !a.job.Spec.localFirst() {
							delay = max(delay, checkpointMetadataInterval)
						}
						preparationRetryAt = w.Clock.Now().Add(delay)
					}
					s.recordCheckpointConversion(err)
					a.mu.Lock()
					d = a.directive
					a.mu.Unlock()
					if p == nil && d.Stop && s.state.Custodian == "" && !errors.Is(err, errWorkerReleasePending) {
						err = s.startFailureAt(a.job, launchRefused, errAssignmentWithdrawn, now)
					}
					if err != nil && !retryableAttemptStart(err) {
						if initial.serviceStop != nil && initial.serviceStop.Err() != nil && errors.Is(err, context.Canceled) {
							// Cancellation of staging/launch belongs to installed
							// shutdown, not a payload failure. Preserve exact helper
							// and detached-writer custody until cleanup is confirmed.
							err = s.startFailureAt(a.job, launchRefused, err, now)
							if s.extensionFiles.inFlight() || s.nasPrepare.inFlight() {
								s.state.InputWriterPending = true
								err = errors.Join(err, errWorkerReleasePending)
							}
						}
						r := startFailureOutcome(Result{Machine: w.Machine.ID, Session: a.job.Session, Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Error: err.Error(), ExtensionUnavailable: errors.Is(err, errExtensionUnavailable), ReleasePending: errors.Is(err, errWorkerReleasePending)}, err)
						if s.nasPrepare.inFlight() {
							s.state.InputWriterPending, r.ReleasePending = true, true
						}
						r = withStopProvenance(r, d.PriorityStop)
						s.state.Result = &r
					}
				}
				if err := s.save(); err != nil {
					finish(err)
					return
				}
			}
			if p != nil && d.Stop && !d.UserCancel && scarceYieldStop(d.PriorityStop) && s.state.PriorityStop == nil {
				if allowed, e := a.authorizeYieldStop(ioCtx, w); e != nil || !allowed {
					d.Stop = false
				}
			}
			if p != nil && d.Stop {
				if err := p.recordPriorityStop(s, d.PriorityStop); err != nil {
					finish(err)
					return
				}
				p.deliver(now, workerStop{grace: time.Duration(max(0, d.GraceSeconds) * float64(time.Second)), kill: d.Kill, userCancel: d.UserCancel, save: d.SaveAndExit, reason: d.MoveReason})
			}
		}
		activeJob := a.job
		if s.state.Job != nil && s.state.Job.LegacyCheckpointLayout != "" {
			activeJob = *s.state.Job
		}
		if err := enforceWorkerWallTime(s.dir, activeJob, p, now); err != nil {
			finish(err)
			return
		}
		if s.state.Result != nil {
			if !launchRefusalLogged {
				if cause := safeRuntimeCause(s.state.Result.ExecutionCause); cause != nil && cause.LaunchRefusal != "" {
					log.Printf("event=worker_launch_refused job=%s attempt=%d boundary=%s class=%s", a.job.ID, a.job.Attempt, cause.LaunchRefusal, cause.Class)
					launchRefusalLogged = true
				}
			}
			if p == nil && s.nasPrepare.inFlight() {
				s.state.InputWriterPending, s.state.Result.ReleasePending = true, true
				if err := s.save(); err != nil {
					finish(err)
					return
				}
			}
			if s.state.Result.ExecutionEvidence == nil {
				s.state.Result.ExecutionEvidence = safeExecutionEvidence(s.startExecutionEvidence(a.job), a.job.Attempt)
			}
			r, err := applyWorkerWallTime(s.dir, a.job, *s.state.Result)
			if err != nil {
				finish(err)
				return
			}
			s.state.Result = &r
		}
		report := AttemptReport{Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Session: a.job.Session, Started: p != nil && p.started()}

		if report.Started {
			report.OwnerFrozen = p.frozenForOwner()
			a.mu.Lock()
			if a.liveness == nil {
				a.liveness = startAttemptLiveness(ctx, w.Clock, w.Interval, p, s.dir)
			}
			a.mu.Unlock()
		}
		if p != nil && (report.Started || p.native != nil) {
			report.CurrentHostMemory = w.currentAttemptHostMemory(p, a.job, s.state.Cgroup)
			report.memoryShadow = p.shadowMemoryReading()
		}
		if s.state.Job != nil {
			report.InputsStagedAt = s.state.Job.InputsStagedAt
			report.LaunchTimings = s.state.Job.LaunchTimings
			if s.state.Custodian == "" {
				timing := s.launchRecorder(w.Clock)
				if s.state.Result != nil && s.state.Result.LaunchTimings == nil {
					timing.finish("")
				}
				report.LaunchTimings = timing.snapshot()
			}
			report.StagingTimings = s.staging.snapshot()
			if report.StagingTimings == nil {
				report.StagingTimings = s.state.Job.StagingTimings
			}
			if s.state.Result != nil {
				s.state.Result.InputsStagedAt = s.state.Job.InputsStagedAt
				if s.state.Result.LaunchTimings == nil {
					s.state.Result.LaunchTimings = report.LaunchTimings
				} else {
					report.LaunchTimings = s.state.Result.LaunchTimings
				}
				s.state.Result.StagingTimings = report.StagingTimings
			}
		}
		if p != nil {
			report.Resources = p.resourceSnapshot()
		}
		if s.state.Result != nil && s.state.Result.Resources != nil {
			report.Resources = s.state.Result.Resources
		}
		report.ApplicationProgress = readApplicationProgress(s.dir, a.job, w.Clock.Now())
		diagnostics := Machine{CheckpointUnavailable: s.checkpointUnavailable, FileTransferError: s.fileError, FileTransfer: s.state.FileTransfer.fileTransferOutcome}
		if diagnostics.FileTransferError == "" && s.inputTransferRecovering.Load() {
			diagnostics.FileTransferError = inputTransferRecoveringReason
		}
		canRelease := record.readyToRelease(s.state.Result, p != nil)
		if canRelease && !a.admissionReleased.Load() && activeJob.Spec.localFiles() && w.publicationRelease {
			// A transfer retry from the running attempt must not delay its
			// exit receipt. The files still replay through the same owner.
			publicationRetryAt = time.Time{}
		}
		if p == nil && s.state.Result != nil {
			a.publication.resultReady(w.Clock.Now())
		}
		floorRefusal := s.state.Result != nil && s.state.Result.CheckpointFloorMissing != nil
		if floorRefusal {
			report.Progress = -1 // A declined launch has no running checkpoint writer.
		} else if needsCheckpoint(&activeJob) {
			var err error
			report.Progress, err = s.checkpointReport(w, activeJob, recoveryProgress, canRelease)
			if !errors.Is(err, errCheckpointIOPending) {
				recoveryProgress = false
			}
			if report.Started && activeJob.LegacyCheckpointLayout != "" && err != nil && !errors.Is(err, errCheckpointIOPending) {
				s.recordCheckpointConversion(conversionError(report.Progress, "scan", err))
			}
			if !activeJob.Spec.localFirst() {
				w.observeStorageError(err)
			}
			if activeJob.Spec.localFirst() {
				report.LocalCheckpointGeneration = max(0, report.Progress)
			}
			// A scan still waiting on NAS I/O is not a completed storage
			// failure. The independent root probe fences actual root stalls.
			if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, errCheckpointIOPending) {
				diagnostics.CheckpointUnavailable = true
			}
		}
		a.mu.Lock()
		report.fileTransfer = s.state.FileTransfer
		a.report, a.diagnostics = report, diagnostics
		a.released = canRelease && (!a.job.Spec.ephemeral() || s.state.WorkerDataCleanup != nil && s.state.WorkerDataCleanup.State == "complete")
		releasedLocally := a.released
		a.mu.Unlock()
		if releasedLocally {
			a.releaseAdmission()
			w.Client.publication = a.publication
		}
		if a.job.Spec.ephemeral() && canRelease && !s.extensionFiles.inFlight() {
			done, err := w.finishEphemeralAttempt(ioCtx, s, connected)
			if err != nil && s.state.FileTransfer.State == 0 {
				s.noteFilePublicationPending("ephemeral data cleanup or result transfer pending")
			}
			if done {
				a.releaseAdmission()
				finish(nil)
				return
			}
			wait()
			continue
		}
		if connected && !d.Hold && !now.Before(publicationRetryAt) {
			publicationStarted = w.Clock.Now()
			var err error
			resultReady := p == nil && s.state.Result != nil
			if resultReady {
				s.state.Result.fileTransfer = s.state.FileTransfer
			}
			move := resultReady && attemptResultMoves(d, s.state.Result)
			finalFileGeneration := activeJob.Spec.localFiles() && !d.UserCancel
			stopWithoutPublication := d.Stop && d.Kill && !move && !finalFileGeneration
			if canRelease && !releaseSent && w.publicationRelease && finalFileGeneration && !floorRefusal {
				receipt := *s.state.Result
				receipt.PublicationPending = true
				if err := w.ackAttemptRelease(ioCtx, receipt); err != nil {
					retryPublication(w, err)
					wait()
					continue
				}
				releaseSent = true
				a.publication.releaseAcknowledged(w.Clock.Now())
			}
			var resultAcknowledged, discarded bool
			if stopWithoutPublication {
				if canRelease {
					err = w.ackAttemptRelease(ioCtx, *s.state.Result)
					discarded = err == nil
				} else if resultReady {
					err = w.Client.Call(ioCtx, "POST", "/api/workers/complete", s.state.Result, nil)
					if err == nil {
						// Acknowledging the pending report leaves cleanup owed.
						err = errWorkerReleasePending
					}
				}
			} else {
				err = w.replayWithProgress(ioCtx, s, func() {
					// Successful chunks are progress, not the cost of a later
					// failed request. Otherwise a long replay makes one lost
					// acknowledgement impose another replay-length idle pause.
					publicationStarted = w.Clock.Now()
					publicationBackoff.progress()
				})
			}
			if err == nil && !floorRefusal && (!stopWithoutPublication || !resultReady) && (activeJob.storedFileResults() || move && activeJob.Spec.Resumable) {
				w.storageObserver = s.storageObserver
				if resultReady {
					if canRelease && !releaseSent && !move && !finalFileGeneration {
						err = w.ackAttemptRelease(ioCtx, *s.state.Result)
						releaseSent = err == nil
						if releaseSent {
							a.publication.releaseAcknowledged(w.Clock.Now())
						}
						if stale(err) {
							err = nil
						}
					}
					if err == nil && finalFileGeneration && (move || d.SaveAndExit) && !canRelease {
						err = errCheckpointIOPending
					}
					if err == nil && s.fileProgress.inFlight() {
						err = errCheckpointIOPending
						s.noteFilePublicationPending("checkpoint publication pending; local results retained")
					}
					if err == nil {
						value, result := *s.state.Job, *s.state.Result
						metadata := []string{workerStorageMetadata(s), s.state.Identity + ".result.json"}
						logPath := ""
						if s.state.Log != "" {
							logPath = filepath.Join(s.dir, s.state.Log)
						}
						publication, e := s.fileFinish.run(attemptCheckpoint(value), func() (fileResultPublication, error) {
							var publication fileResultPublication
							finished, err := w.finishFileResultContext(ioCtx, value, result, s.dir, &publication.transfer, metadata...)
							if err == nil {
								done := w.Client.publication.begin(w.Clock, "filesystem/failure_diagnostics")
								defer done()
								finished, err = w.finishFailureDiagnostics(value, finished, s.dir, logPath)
							}
							publication.result = finished
							return publication, err
						})
						err = e
						finished := publication.result
						if errors.Is(e, errCheckpointIOPending) {
							publication.transfer.State = fileTransferPending
						}
						if result.ExecutionEvidence != nil && result.ExecutionEvidence.Main == executionNotStarted && publication.transfer.Conversion == nil {
							publication.transfer.Conversion = s.state.FileTransfer.Conversion
						}
						s.recordFilePublication(publication.transfer, "file publication pending; local results retained")
						if e == nil {
							s.state.Result = &finished
							err = s.save()
						} else {
							if !move && !finalFileGeneration && record.ownsResult(&finished) && finished.ExecutionCause != nil && finished.ExecutionCause.Finalization != nil {
								s.state.Result = &finished
								if saveErr := s.save(); saveErr != nil {
									finish(saveErr)
									return
								}
								if record.readyToRelease(&finished, false) {
									// Best effort: the saved cause replays with the next release.
									_ = w.ackAttemptRelease(ioCtx, finished)
								}
							}
						}
					}
				} else if activeJob.FileTransport && report.Started && (report.Progress > s.fileGeneration || activeJob.CheckpointMigration && s.fileGeneration == 0) {
					w.observeRunningFileCheckpoint(ioCtx, s, *s.state.Job)
				}
			}
			if !stopWithoutPublication && err == nil && resultReady && (!move || canRelease) {
				if !record.ownsResult(s.state.Result) {
					finish(errors.New("mismatched publication result; custody retained"))
					return
				}
				s.state.Result.fileTransfer = s.state.FileTransfer
				err = w.Client.Call(ioCtx, "POST", "/api/workers/complete", s.state.Result, nil)
				resultAcknowledged = err == nil
			}
			canRelease = record.readyToRelease(s.state.Result, p != nil)
			if stale(err) && canRelease {
				// A stale log/publication reply says nothing about release. The
				// queue may have lost this copy while staging was still running.
				// Retain its only sender until an exact release is acknowledged.
				err = w.ackAttemptRelease(ioCtx, *s.state.Result)
				discarded = err == nil
			}
			if canRelease && (resultAcknowledged || discarded) {
				if e := w.cleanupRefusedCheckpoint(ioCtx, s); e != nil {
					s.noteFilePublicationPending("refused checkpoint cleanup pending; attempt custody retained")
					retryPublication(w, e)
					wait()
					continue
				}
				// Release callbacks are best effort and may race result delivery.
				// Never retire the durable owner until every cache pin is removed.
				if e := s.releaseAttemptCachePins(); e != nil {
					s.noteFilePublicationPending("cache pin cleanup pending; attempt custody retained")
					wait()
					continue
				}
				if resultAcknowledged {
					published, e := w.publishedAttemptFiles(ioCtx, s.state)
					if e != nil {
						s.noteFilePublicationPending("result confirmation pending; local files retained")
						// Keep custody and replay until the queue can confirm the result.
						wait()
						continue
					}
					s.state.PublishedAttempt = published
				}
				if activeJob.Spec.localFiles() {
					_ = os.Remove(filepath.Join(s.dir, checkpointStopName(activeJob)))
				}
				preparation := s.state.Preparation
				custodian := s.state.Custodian
				result := s.state.Result
				s.state.Job, s.state.Result, s.state.Preparation = nil, nil, ""
				// This branch requires confirmed release and queue acknowledgement.
				// Failed launches may still carry intent or a previously reaped PID.
				s.state.PID, s.state.LaunchPending = 0, false
				if e := s.save(); e != nil {
					finish(e)
					return
				}
				if custodian != "" {
					cleanupCustodian(custodianDir(s.dir), custodian, *result)
				}
				if preparation != "" {
					if e := os.Remove(filepath.Join(s.dir, preparation)); e != nil && !errors.Is(e, os.ErrNotExist) {
						finish(e)
						return
					}
				}
				finish(nil)
				return
			}
			if stale(err) && p != nil {
				p.deliver(now, workerStop{kill: true})
			}
			if err != nil && !errors.Is(err, errCheckpointIOPending) {
				a.publication.failed(err)
				retryPublication(w, err)
			}
		}
		wait()
	}
}

func attemptResultMoves(d AttemptDirective, result *Result) bool {
	return result != nil && !d.UserCancel && (d.MoveReason != "" || result.ownerStopReason() != "")
}

func (w Worker) ackAttemptRelease(ctx context.Context, r Result) error {
	if r.ReleasePending {
		return errWorkerReleasePending
	}
	r.ReleaseOnly, r.OutputRefs = true, nil
	return w.Client.Call(ctx, "POST", "/api/workers/complete", r, nil)
}

func (w Worker) currentAttemptHostMemory(p *process, j Job, cgroup string) *CurrentHostMemory {
	if p.custodian != nil {
		// The detached owner sampled both cgroup and device counters. A new
		// reader of its cgroup has no device sampler and loses that evidence.
		return p.currentProcessHostMemory()
	}
	var memory *memoryAttempt
	switch {
	case p.native != nil:
		memory = p.native.memory
	case p.memory != nil:
		memory = p.memory
	case cgroup != "":
		var fs memoryFS = osMemoryFS{}
		if w.memoryCeilings != nil {
			fs = w.memoryCeilings.fs
		}
		memory = &memoryAttempt{fs: fs, path: cgroup}
	}
	if memory != nil {
		return memory.currentHostMemory(w.Clock)
	}
	if w.reportsProcessSample(j) {
		return p.currentProcessHostMemory()
	}
	return nil
}

func (w Worker) recoverAttempt(s *workerStore) (*process, error) {
	if s.state.Job.Machine != w.Machine.ID {
		return nil, errors.New("saved attempt belongs to another worker")
	}
	if s.state.Custodian != "" {
		return w.adoptCustodian(s)
	}
	if err := s.restorePriorityStop(); err != nil {
		return nil, err
	}
	var fs memoryFS = osMemoryFS{}
	if w.memoryCeilings != nil {
		fs = w.memoryCeilings.fs
	}
	if err := s.recoverResult(w.Machine.ID); err != nil {
		return nil, err
	}
	if err := s.recoverRSSCause(w.Machine.ID); err != nil {
		return nil, err
	}
	if err := s.recoverNativeCause(w.Machine.ID, fs); err != nil {
		return nil, err
	}
	if err := s.cleanupOrphan(w.Clock, fs); err != nil {
		return nil, err
	}
	if err := s.recoverResult(w.Machine.ID); err != nil {
		return nil, err
	}
	if s.state.Result == nil {
		facts := memberOutcome{ObservationLost: true}
		if err := saveWorkerJSON(s.dir, s.state.Identity+".observation-loss.json", facts); err != nil {
			return nil, err
		}
		r := classifyAttemptOutcome(Result{Machine: w.Machine.ID, Session: s.state.Session, Execution: Execution{ID: s.state.Job.ID, Attempt: s.state.Job.Attempt}, Error: "worker restarted; previous process group cleaned up"}, attemptCause{memberOutcome: facts, PriorityStop: s.state.PriorityStop})
		s.state.Result = &r
	}
	if err := s.recordLocalRelease(attemptRecordFor(s.state.Job, w.Machine.ID)); err != nil {
		return nil, err
	}
	released := s.state.Result
	if s.state.Job.Spec.ephemeral() && (!released.Success || released.Interrupted || s.state.WorkerDataAccepted) {
		// Failed cleanup remains a saved, visible pending attempt, retried by the actor.
		_ = w.removeEphemeralPaths(s, s.state.WorkerDataAccepted)
	}
	return nil, s.save()
}

func attemptStateName(name string) bool {
	return name == "legacy-state.json" || filepath.Base(name) == name &&
		strings.HasPrefix(name, "state-attempt-") && strings.HasSuffix(name, ".json")
}

// Reopen reads indexed attempts and scans for children saved before an index
// update. Exact records remain transferable even if inventory errors prevent
// using the collection for local recovery.
func (s *workerStore) attemptStores(machine string) ([]*workerStore, error) {
	entries, err := os.ReadDir(s.dir)
	inventoryErr := errors.Join(s.stateReadErr, err)
	names := make(map[string]struct{}, len(s.state.Attempts))
	for _, name := range s.state.Attempts {
		if !attemptStateName(name) {
			inventoryErr = errors.Join(inventoryErr, errors.New("invalid saved attempt index"))
			continue
		}
		names[name] = struct{}{}
	}
	for _, entry := range entries {
		if name := entry.Name(); attemptStateName(name) {
			names[name] = struct{}{}
		}
	}
	var stores, retired []*workerStore
	if s.state.Job != nil {
		inventoryErr = errors.Join(inventoryErr, errors.New("retired single-attempt root spool"))
		stores = append(stores, s)
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		state, err := readWorkerState(s.dir, name)
		if err != nil {
			inventoryErr = errors.Join(inventoryErr, fmt.Errorf("read saved attempt: %w", err))
			continue
		}
		child := &workerStore{dir: s.dir, stateName: name, state: state}
		if state.Job != nil {
			stores = append(stores, child)
		} else if name != "legacy-state.json" && state.Custodian != "" && state.Identity != "" &&
			state.Result == nil && state.PID == 0 && !state.LaunchPending &&
			!state.InputWriterPending && state.Preparation == "" {
			retired = append(retired, child)
		}
	}
	seen := map[attemptKey]bool{}
	activeCustodians := map[string]bool{}
	session := s.state.Session
	exact := stores[:0]
	for _, child := range stores {
		record := attemptRecordFor(child.state.Job, machine)
		key := record.key
		if key.attempt < 1 || key.session == "" || !record.ownsState(child.state) || seen[key] {
			inventoryErr = errors.Join(inventoryErr, errors.New("mismatched or duplicate saved attempt custody"))
			continue
		}
		if session == "" {
			session = key.session
		}
		if session != key.session {
			inventoryErr = errors.Join(inventoryErr, errors.New("saved attempt custody spans worker sessions"))
			if s.state.Session == "" {
				return nil, inventoryErr // The children disagree on the session.
			}
			continue
		}
		seen[key] = true
		exact = append(exact, child)
		if child.state.Custodian != "" {
			activeCustodians[child.state.Custodian] = true
		}
		child.nasProbe.timeout, child.nasPrepare.timeout = heartbeatFilesystemBudget, checkpointPreparationBudget
		child.nasProgress.timeout = heartbeatFilesystemBudget
	}
	if s.state.Session == "" && session != "" {
		s.state.Session = session
		inventoryErr = errors.Join(inventoryErr, errors.New("worker session established by saved attempts only"))
	}
	marker, err := readWorkerState(s.dir, "operator-stop.json")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		inventoryErr = errors.Join(inventoryErr, fmt.Errorf("read operator-stop marker: %w", err))
	}
	if inventoryErr != nil {
		return exact, inventoryErr
	}
	for _, child := range exact {
		if err := child.applyOperatorStop(marker); err != nil {
			return exact, err
		}
	}
	// A retired parent still names the detached owner whose pin it held.
	for _, child := range retired {
		if !activeCustodians[child.state.Custodian] {
			if err := child.releaseCustodianCachePins(); err != nil {
				log.Printf("retired attempt cache pin cleanup pending: %v", err)
			}
		}
	}
	return exact, nil
}

func newAttemptStore(root *workerStore, j Job) (*workerStore, error) {
	s := &workerStore{liveEvidence: unstartedExecution(j.Attempt), liveEvidenceKey: jobKey(j), inputStaging: root.inputStaging, dir: root.dir, stateName: "state-attempt-" + ID() + ".json", state: workerState{Session: j.Session, Job: &j, CheckpointRoot: root.state.CheckpointRoot, Identity: ID()}}
	s.nasPrepare.timeout = checkpointPreparationBudget
	s.nasProgress.timeout = heartbeatFilesystemBudget
	return s, s.save()
}

func localEnvironmentPreparationFits(w Worker, jobs []Job, cpuOnly bool) bool {
	if w.Machine.SharedHost != nil && (!cpuOnly || len(jobs) != 0 || runtime.GOOS == "linux" && !w.sharedCPUDev && w.sharedExecutionCeilings == nil) {
		return false
	}
	cores, why := cpuCapacity(&w.Machine)
	used := 1 // The single environment builder, independently of CPU actors.
	for _, j := range jobs {
		if !j.Spec.Needs.cpuOnly() && !cpuOnly {
			return false
		}
		used += frozenCPUCharge(&j)
	}
	return why == "" && used <= cores
}

func localAttemptAdmission(w Worker, jobs []Job, next Job, preparationCores ...int) error {
	w.acceptMemoryOffer(&next)
	if reason := w.storageRootReason(&next); reason != "" {
		return errors.New(reason)
	}
	if w.Machine.SharedHost != nil && runtime.GOOS == "linux" && !w.sharedCPUDev && w.sharedExecutionCeilings == nil {
		return refuseAdmission("shared_cpu_controller", "controllers", 1, 0, true)
	}
	if w.Machine.SharedHost != nil {
		if why := sharedHostRefusal(&next, &w.Machine); why != "" {
			return errors.New(why)
		}
		if !environmentReady(&next, cpuMachineView(&w.Machine)) {
			return errors.New("shared host launch requires a prepared environment")
		}
		if len(preparationCores) > 0 && preparationCores[0] > 0 {
			return errors.New("shared host environment builder still holds the host allowance")
		}
	}
	return localPooledAdmission(w, jobs, next, preparationCores)
}

func localJobHostNeed(w Worker, j Job) float64 {
	m := localJobMachine(w, j)
	return hostNeed(&m, j.Spec.Needs.MemoryGB, j.Spec.Needs.HostMemoryGB)
}

func localJobMachine(w Worker, j Job) Machine {
	m := w.Machine
	if !j.Spec.Needs.cpuOnly() {
		for _, d := range m.Devices {
			if d.ID == firstDevice(j, m) {
				return d.machine(m)
			}
		}
	}
	return m
}
func attemptCards(j Job, m Machine) []string {
	if len(j.AllocatedDevices) > 1 {
		return j.AllocatedDevices
	}
	return []string{firstDevice(j, m)}
}
func firstDevice(j Job, m Machine) string {
	if len(j.AllocatedDevices) > 0 {
		return j.AllocatedDevices[0]
	}
	if m.Device != "" {
		return m.Device
	}
	if len(m.Devices) > 0 {
		return m.Devices[0].ID
	}
	return ""
}

const startupCustodyHold = "saved attempt custody unconfirmed; no new work"

func (w Worker) runAttempts(stop context.Context, stopLocally context.CancelFunc, root *workerStore, stores []*workerStore, startupHeld, inventoryHeld bool, rt *modelRuntime, environments *environmentRuntime, rawMemory MemorySource, requestRetention func(time.Time)) error {
	rt.custodyHeld = startupHeld || len(stores) > 0
	w.batchAdmission = rt.checkBatchLaunchMemory
	w.hostChargesExcept = rt.hostChargesExcept
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Interactive leave can finish work while the queue answers. Local
	// shutdown exits once custody is durable without waiting for a leave reply.
	var leaveContact atomic.Pointer[time.Time]
	if stopLocally != nil {
		done := make(chan struct{})
		watchLeave := w.watchForegroundLeave // Capture before the attempt loop updates w.
		go func() {
			defer close(done)
			watchLeave(ctx, stop, &leaveContact, stopLocally)
		}()
		defer func() { cancel(); <-done }()
	}
	observeCtx, cancelObservations := context.WithCancel(ctx)
	defer cancelObservations()
	if w.serviceStop != nil {
		stopObservations := context.AfterFunc(w.serviceStop, cancelObservations)
		defer stopObservations()
	}
	// Worker.Run starts the shared health owner before launch capture.
	health := w.storageHealth
	var qualification checkpointIO[bool]
	var ioProbe checkpointIO[*IOPressure]
	source := w.SharedPressureSource
	if source == nil {
		source = localSharedHostPressure
	}
	pressureProbe := &sharedPressureMonitor{clock: w.Clock, source: source, enabled: w.Machine.SharedHost != nil}
	pressureProbe.lane.timing = probeTiming{base: hostProbeControlPeriod(w.Interval), cores: w.Machine.EffectiveCPUCores}
	go pressureProbe.run(observeCtx)
	inventory := hostInventoryObserver{lane: hostProbeLane[[]MachineDevice]{clock: w.Clock, timing: probeTiming{base: hostProbeControlPeriod(w.Interval), cores: w.Machine.EffectiveCPUCores}}}
	// Telemetry shares the injectable OS/driver source used by fingerprints.
	telemetryProbe := extensionIdentityProbe()
	telemetryWorker := Worker{Clock: w.Clock, GPUTelemetryHelper: w.GPUTelemetryHelper}
	inventory.sampleTelemetry = func(ctx context.Context, devices []MachineDevice) ([]MachineDevice, error) {
		telemetryWorker.sampleDeviceTelemetry(ctx, telemetryProbe, devices)
		return devices, nil
	}
	inventoryDone := make(chan struct{})
	inventorySource := w.inventorySource()
	go func() { defer close(inventoryDone); inventory.run(observeCtx, inventorySource) }()
	defer func() { cancelObservations(); <-inventoryDone }()
	var cpuProbe checkpointIO[*memoryCeilings]
	sharedCPUAllowance := 0
	events := make(chan WorkerEvent, 16)
	w.control = &processControl{clock: w.Clock, wake: make(chan struct{}, 1), availability: w.availability, service: w.ServiceConfig != nil, serviceStop: w.serviceStop}
	var restartNotice <-chan struct{}
	controlDone := make(chan struct{})
	go func() { defer close(controlDone); w.control.run(ctx, stop, events) }()
	defer func() { cancel(); <-controlDone }()
	startEvents := func() context.CancelFunc {
		eventCtx, cancel := context.WithCancel(observeCtx)
		go w.watchStops(eventCtx, events)
		return cancel
	}
	eventCancel := startEvents()
	defer func() { eventCancel() }()
	actors := map[attemptKey]*attemptSupervisor{}
	activeJobs := func() []Job {
		jobs := []Job{}
		for _, actor := range actors {
			actor.mu.Lock()
			released := actor.released || actor.finished
			actor.mu.Unlock()
			if !released {
				jobs = append(jobs, actor.admissionJob())
			}
		}
		return jobs
	}
	// Publication custody keeps the old session, but only unreleased startup
	// executions fence admission. New assignments must not re-arm recovery.
	recoverySession := len(stores) > 0
	recovered := map[attemptKey]bool{}
	for _, s := range stores {
		recovered[jobKey(*s.state.Job)] = true
	}
	var held []Execution
	hold := func(j Job, err error) {
		startupHeld = true
		rt.mu.Lock()
		rt.custodyHeld = true
		rt.mu.Unlock()
		log.Printf("worker custody retained for attempt %s/%d: %v", j.ID, j.Attempt, err)
		if j.Machine == w.Machine.ID {
			held = append(held, Execution{ID: j.ID, Attempt: j.Attempt})
		}
	}
	spawn := func(s *workerStore, p *process) {
		j := *s.state.Job
		a := &attemptSupervisor{store: s, job: j, worker: w, report: AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session}, wake: make(chan struct{}, 1), done: make(chan struct{}), recovering: p, publication: &publicationProgress{}}
		a.admissionMu, a.worker.stopAdmission = &rt.admissionMu, a.stopAdmission
		if p != nil && p.custodian != nil {
			a.detached, a.custodian = true, p.custodian
		}
		actors[jobKey(j)] = a
		// Publish reservations before the actor can reach its final launch gate.
		rt.mu.Lock()
		rt.batchJobs, rt.batchSupervisors = activeJobs(), maps.Clone(actors)
		rt.publishHostLedgerLocked()
		rt.mu.Unlock()
		if p != nil {
			p.stopAdmission = a.stopAdmission
			w.control.set(p)
		}
		go a.run(ctx)
	}
	defer func() {
		cancel()
		for _, a := range actors {
			<-a.done
		}
	}()
	for _, s := range stores {
		if inventoryHeld {
			j := s.state.Job
			held = append(held, Execution{ID: j.ID, Attempt: j.Attempt})
			continue
		}
		p, err := w.recoverAttempt(s)
		if err != nil {
			hold(*s.state.Job, err)
			continue
		}
		if p != nil && p.custodian != nil && !s.priorBootRelease {
			delete(recovered, jobKey(*s.state.Job))
		}
		spawn(s, p)
	}
	rt.mu.Lock()
	rt.custodyHeld = startupHeld
	rt.mu.Unlock()
	tick := time.NewTicker(min(w.Interval, 100*time.Millisecond))
	defer tick.Stop()
	var cpuQualification checkpointIO[string]
	baseTools, xcodeIssue := environmentTools(jobBaseEnvironment())
	toolInventory := map[string][]string{"": baseTools}
	w.Machine.CPUIsolation = cpuIsolationUnavailable
	shadow := workerMemoryShadow{reactionGrace: defaultPreemptionGrace}
	var retry workerRetry
	var powerWake <-chan struct{}
	if w.power != nil {
		powerWake = w.power.wake
	}
	joiningFailures := 0
	var extensionLibrary extensionReportLibrary
	var nextRetention time.Time
	leaving, leaveSent := stop.Err() != nil, false
	stopCh := stop.Done()
	startLeave := func() {
		leaving = true
		w.awake.permit(false)
		stopCh = nil
		retry = workerRetry{} // Try a leaving check-in even during reconnect backoff.
	}
	base := w.Machine.FreeMemoryGB
	fresh := root.state.Fresh && !recoverySession && !startupHeld
	persistIndex := func() error {
		if startupHeld {
			// Preserve the original index, including any unreadable entries.
			return nil
		}
		root.state.Attempts = nil
		for _, a := range actors {
			root.state.Attempts = append(root.state.Attempts, a.store.stateName)
		}
		slices.Sort(root.state.Attempts)
		return root.save()
	}
	if err := persistIndex(); err != nil {
		return err
	}
	var unreportedFileTransfer fileTransferOutcome
	for {
		now := w.Clock.Now()
		if !startupHeld && !now.Before(nextRetention) {
			requestRetention(now)
			nextRetention = now.Add(diskSweepInterval)
		}
		select {
		case <-stopCh:
			startLeave()
		default:
		}
		jobs := []Job{}
		reports := []AttemptReport{}
		batch := 0.0
		diagnostics := Machine{}
		for key, a := range actors {
			report, status, finished, err := a.snapshot()
			if finished {
				<-a.done
				if status.FileTransfer.fault() {
					// Retirement can happen before a heartbeat samples the
					// outcome. Keep it until the queue accepts a check-in.
					unreportedFileTransfer = preferFileTransfer(unreportedFileTransfer, status.FileTransfer)
				}
				delete(actors, key)
				if err != nil {
					hold(a.job, err)
					continue
				}
				if err = persistIndex(); err != nil {
					return err
				}
				// Use the existing serialized collector immediately after release;
				// bulk deletion never blocks a command actor or machine heartbeat.
				if !startupHeld {
					requestRetention(now)
				}
				retry = workerRetry{}
				continue
			}

			if report.CurrentHostMemory != nil {
				sample := *report.CurrentHostMemory
				report.CurrentHostMemory = &sample
			}
			// An execution proved lost in a reboot must never be offered
			// back to the queue as a recoverable running copy.
			if !a.store.priorBootRelease {
				reports = append(reports, report)
			}
			diagnostics.CheckpointUnavailable = diagnostics.CheckpointUnavailable || status.CheckpointUnavailable
			diagnostics.FileTransfer = preferFileTransfer(diagnostics.FileTransfer, status.FileTransfer)
			if status.FileTransferError != "" && (diagnostics.FileTransferError == "" || status.FileTransferError < diagnostics.FileTransferError) {
				diagnostics.FileTransferError = status.FileTransferError
			}
			diagnostics.ResultPublications = append(diagnostics.ResultPublications, status.ResultPublications...)
			a.mu.Lock()
			released := a.released
			a.mu.Unlock()
			if !released {
				jobs = append(jobs, a.admissionJob())
				batch += a.job.Spec.Needs.MemoryGB
			}
		}
		diagnostics.FileTransfer = preferFileTransfer(diagnostics.FileTransfer, unreportedFileTransfer)
		w.batchMemory.Store(math.Float64bits(batch))
		if w.serviceStop != nil && w.serviceStop.Err() != nil {
			if restartNotice == nil {
				// No check-in follows from this process while commands stop and
				// the worker exits. Tell the queue now that it is a restart (#2172).
				restartNotice = w.announceRestart(root.state.Session)
			}
			// Actors retain unacknowledged results for startup replay. Waiting
			// for remote leave/model plans here kept an idle worker's inventory
			// alive until systemd's SIGKILL, even with no local custody.
			if len(jobs) == 0 || custodiansDetached(actors) {
				<-restartNotice
				return nil
			}
			select {
			case <-tick.C:
			case <-w.control.wake:
			}
			continue
		}
		recovering := startupHeld
		for key := range recovered {
			if a := actors[key]; a != nil && (a.store.priorBootRelease || !a.admissionReleased.Load()) {
				recovering = true
			}
		}
		if recoverySession && len(actors) == 0 && !startupHeld {
			recovering = false
			recoverySession = false
			w.awake.permit(false)
			if w.sharedInputs != nil {
				w.sharedInputs.refreshCapacity()
			}
			root.state.PreviousSession, root.state.Session, root.state.Fresh = root.state.Session, ID(), true
			w.Machine.Session = root.state.Session
			w.power.setSession(root.state.Session)
			if err := root.save(); err != nil {
				return err
			}
			eventCancel()
			eventCancel = startEvents()
			fresh = true
		}
		powerEpoch := w.power.snapshot()
		if retry.ready(now) && !powerEpoch.sleeping() {
			for _, progress := range diagnostics.ResultPublications {
				log.Print(progress.String())
			}
			ctx := observeCtx
			m := cloneMachine(&w.Machine)
			m.HygieneCollection = w.diskSweep.snapshot()
			if w.modelSnapshots != nil {
				m.ModelSnapshots, m.ModelSnapshotBytes = w.modelIndex.report(w.modelSnapshots.readyKeys())
			}
			if w.sharedInputs != nil {
				m.CachedSharedInputs = w.sharedInputs.readyKeys()
				m.SharedInputCache = w.sharedInputs.capacityReport()
				evidence := w.sharedInputs.evidence()
				m.SharedInputEvidence = &evidence
			}
			release := CurrentRelease()
			m.Release = &release
			m.Fleet = w.fleet.observe(ctx, m, !leaving)
			if m.Fleet != nil && w.fleet.adoptionProtocol == custodianProtocol && (!startupHeld || environments.cores() == 0) {
				m.Fleet.Adoption = workerAdoptionProof(actors, now, w.Interval)
				// These assignments stay on disk for replacement startup. The proof
				// transfers the records without claiming live execution or release.
				m.Fleet.Adoption.Attempts = append(m.Fleet.Adoption.Attempts, held...)
			}
			if startupHeld {
				m.AdmissionReason = startupCustodyHold
			}
			m.UnavailableRoots = w.sampleStorageRoots(ctx, root.state.CheckpointRoot)
			w.Machine.UnavailableRoots = slices.Clone(m.UnavailableRoots)
			checkpointRoot := root.state.CheckpointRoot
			checkpointMissing := storageRootUnavailable(&m, "checkpoint")
			checkpointDiskRoot := checkpointRoot
			if checkpointMissing {
				checkpointDiskRoot = ""
			}
			m.DiskVolumes = w.sampleDisks(root.dir, checkpointDiskRoot)
			m.FileTransfer = diagnostics.FileTransfer
			m.FileTransferError = diagnostics.FileTransfer.diagnostic(diagnostics.FileTransferError)
			m.ResultPublications = diagnostics.ResultPublications
			observed, probeErr, observation := inventory.snapshotWithObservation()
			m.InventoryProbe = observation
			if err := w.refreshInventory(ctx, observed, probeErr, root); err != nil {
				return err
			}
			if root.deviceFaults.inFlight() || !now.Before(root.faultTiming.next) {
				if err := w.refreshDeviceFaults(ctx, root); err != nil {
					return err
				}
			}
			m.Devices = slices.Clone(w.Machine.Devices)
			m.FaultMonitorError = w.Machine.FaultMonitorError
			// Slow runtime enumeration must not block heartbeats or stop delivery.
			probeWorker := w
			isolation, isolationErr := cpuQualification.run("cpu-isolation", func() (string, error) {
				return probeWorker.cpuIsolationStatus(), nil
			})
			if isolationErr == nil {
				w.Machine.CPUIsolation = isolation
			}
			m.CPUIsolation = w.Machine.CPUIsolation

			m.Leaving = leaving
			m.FreeMemoryGB = base
			m.TotalMemoryGB = base
			if rawMemory != nil {
				free, err := rawMemory(ctx)
				if err != nil || !validMemoryValue(free) {
					free = 0
					m.MemoryError = "memory probe failed"
					if err != nil {
						m.MemoryError = err.Error()
					}
				}
				m.FreeMemoryGB = free
				m.MemoryMeasured = w.MemoryMeasured
			}
			// The legacy fake runtime can inject measured telemetry. Carry it
			// into its sole inventory entry so projection cannot hide failure.
			if len(m.Devices) == 1 && m.Devices[0].Platform == "fake" {
				m.Devices[0].FreeMemoryGB = m.FreeMemoryGB
				m.Devices[0].MemoryMeasured = m.MemoryMeasured
				if m.Devices[0].Reason == "" || m.Devices[0].Reason == m.MemoryError {
					m.Devices[0].Reason = m.MemoryError
					if m.MemoryMeasured {
						m.Devices[0].BudgetGB, m.Devices[0].TotalMemoryGB = m.FreeMemoryGB, m.FreeMemoryGB
					}
				}
			}
			m.InventoryReason = w.inventoryReason
			if len(m.Devices) == 0 && w.inventoryReason != "" {
				m.MemoryError = w.inventoryReason
			}
			if !w.MemoryMeasured {
				m.FreeMemoryGB = max(0, m.FreeMemoryGB-batch)
			}
			for i := range m.Devices {
				d := &m.Devices[i]
				d.FreeMemoryGB = min(d.FreeMemoryGB, d.BudgetGB)
				if !d.MemoryMeasured {
					for _, j := range jobs {
						if slices.Contains(j.AllocatedDevices, d.ID) {
							d.FreeMemoryGB = max(0, d.FreeMemoryGB-deviceShareGB(&j))
						}
					}
				}
			}
			m.SharedHostPressure = nil
			if w.Machine.SharedHost != nil {
				switch runtime.GOOS {
				case "darwin":
					m.SharedCPUEnforcement = "background task policy; declared-core cap; CPU time unenforced"
				case "linux":
					m.SharedCPUEnforcement = "CPU time unenforced: delegated CPU controller unavailable"
					ceilings, cores := w.memoryCeilings, w.Machine.CPUBudgetCores
					configured, configErr := cpuProbe.run(fmt.Sprint(cores), func() (*memoryCeilings, error) { return sharedCPUCeilings(ceilings, cores) })
					if configErr == nil {
						w.sharedExecutionCeilings, sharedCPUAllowance = configured, cores
					} else if !errors.Is(configErr, errCheckpointIOPending) {
						w.sharedExecutionCeilings, sharedCPUAllowance = nil, 0
					}
					if w.sharedExecutionCeilings != nil && sharedCPUAllowance == w.Machine.CPUBudgetCores {
						m.SharedCPUEnforcement = fmt.Sprintf("cgroup v2 cpu.weight=10 cpu.max=%d/100000", sharedCPUAllowance*100000)
					}
					if w.sharedCPUDev {
						m.SharedCPUEnforcement = "CPU time unenforced: dev admission-only"
					}
				}
				w.Machine.SharedCPUEnforcement = m.SharedCPUEnforcement
			} else {
				w.sharedExecutionCeilings, sharedCPUAllowance = nil, 0
				m.SharedCPUEnforcement = ""
			}

			available := false
			if !checkpointMissing {
				available, _ = root.nasProbe.periodic(w.Clock, checkpointRoot, func(progress func()) (bool, error) {
					err := workerCheckpointAvailable(checkpointRoot, progress)
					probeWorker.observeStorageError(err)
					return err == nil, err
				})
			}
			m.CheckpointUnavailable = !available || diagnostics.CheckpointUnavailable
			if m.CapabilityProfile != nil {
				profile := *m.CapabilityProfile
				a := w.availability.snapshot()
				profile.Availability = &a
				m.CapabilityProfile = &profile
			}
			if w.ExtensionRoot != "" {
				collectWorkerExtensionReports(w.ExtensionRoot, w.Clock.Now(), w.ExtensionRetention, &m, &extensionLibrary)
				w.Machine.ExtensionReports = m.ExtensionReports
				w.Machine.Devices = slices.Clone(m.Devices)
			}
			uploadMachine, uploadClient := m, w.Client
			_, _ = root.environmentLogs.run("environment-logs", func() (bool, error) { return true, environments.upload(ctx, uploadClient, uploadMachine) })
			ready, envReports, envTimes, envBytes := environments.report()
			m.Environments = append(slices.Clone(w.Machine.Environments), ready...)
			m.ToolInventory = preparedToolInventory(toolInventory, m.Environments, w.EnvironmentRoot)
			m.DarwinDeveloperTools = xcodeIssue
			m.EnvironmentBuilder = true
			m.EnvironmentReports, m.EnvironmentBuildSeconds, m.EnvironmentBytes = envReports, envTimes, envBytes
			m.Capabilities = append(slices.Clone(w.Machine.Capabilities), "logs_none", "shared_inputs_v1", "extension_shared_inputs_v1", "nas_inspection_v1", scarceHostYieldCapability, localFirstProtocol, localFilesProtocol, saveAndExitCapability)
			// A substituted legacy checkpoint preparer cannot convert and
			// publish a generation through the migration protocol.
			if w.checkpointPrepare == nil {
				m.Capabilities = append(m.Capabilities, checkpointMigrationCapability)
			}
			if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
				m.Capabilities = append(m.Capabilities, ownerFreezeCapability)
			}
			m.Capabilities = append(m.Capabilities, pooledMemoryCapability)
			if workerSyntheticMemoryHost || w.devEnvironmentSizing || w.Machine.GPU == "fake" && w.ServiceConfig == nil || runtime.GOOS == "darwin" && w.processMemory != nil && w.processMemory.OwnedFootprint != nil {
				m.Capabilities = append(m.Capabilities, sampledMemoryCapability)
			}
			if runtime.GOOS == "darwin" && w.processMemory != nil && w.processMemory.OwnedFootprint != nil && darwinStopKeep(&m) > 0 {
				m.Capabilities = append(m.Capabilities, measuredDarwinMemoryCapability)
			}
			if runtime.GOOS == "linux" && w.memoryCeilings != nil &&
				w.Client.measuredLinuxRAM != nil && w.Client.measuredLinuxRAM.Load() {
				m.Capabilities = append(m.Capabilities, measuredLinuxRAMCapability)
				if w.supportsMemoryStops() && cardStopKeep("xpu") > 0 {
					m.Capabilities = append(m.Capabilities, measuredXPUCardCapability, measuredXPUGroupCapability)
				}
			}
			inventory.requestTelemetry(&m, jobs)
			if w.modelSnapshots != nil {
				// Any worker with a snapshot cache fetches missing snapshots itself.
				m.Capabilities = append(m.Capabilities, modelSnapshotsCapability, modelSnapshotResumeCapability)
			}
			m.Capabilities = slices.DeleteFunc(m.Capabilities, func(c string) bool {
				return c == ephemeralCapability || c == ephemeralLegacyCapability || c == ephemeralSnapshotsCapability || c == "native_network" || c == "native_sidecars" || c == "native_network_partial" || strings.HasPrefix(c, "native_isolation_")
			})
			m.Capabilities = append(m.Capabilities, w.nativeIsolationCapabilities()...)
			refusal, supportErr := w.checkEphemeralSupport()
			if supportErr == nil {
				// Keep accepting the older queue's plain-command contract during
				// a rolling upgrade; v2 queues require the expanded contract.
				m.Capabilities = append(m.Capabilities, ephemeralLegacyCapability, ephemeralCapability)
				if w.modelSnapshots != nil {
					m.Capabilities = append(m.Capabilities, ephemeralSnapshotsCapability)
				}
			}
			if w.processMemory != nil && w.processMemory.OwnedFootprint != nil && backendFor(w.Machine.GPU).processFootprint {
				m.Capabilities = append(m.Capabilities, metalFootprintGuardCapability)
			}
			w.publishStorageReadiness(m)
			rt.mu.Lock()
			rt.memoryMachine, rt.session = w.Machine, w.Machine.Session
			rt.batchJobs = slices.Clone(jobs)
			rt.batchSupervisors = maps.Clone(actors)
			rt.mu.Unlock()

			// Refresh memory together after inventory, then age through the reads.
			ramGate := w.sampleHeartbeatMemory(ctx, &m, reports, actors)
			shadowAt := w.Clock.Now()
			if m.MemoryObservation != nil {
				m.MemoryObservation.Quiescent = !m.MemoryObservation.AttributionUnknown && !recovering && !leaving && len(actors) == 0 && environments.cores() == 0 && !hostPreparing(&m)
			}
			rt.mu.Lock()
			w.hostMemorySamples = updateHostMemorySamples(reports, shadowAt, rt.batchHostMemorySamples)
			// Replaced, never mutated: model loads share this exact-attempt
			// snapshot and age it with their own launch-time clock read.
			rt.batchHostMemorySamples = w.hostMemorySamples
			rt.publishHostLedgerLocked()
			if ledger := rt.hostLedger.Load(); ledger != nil {
				ramGate.HeldGB, ramGate.PendingGB = ledger.charge, ledger.pending
				m.HostRAMGate = &ramGate
			}
			rt.mu.Unlock()
			probeClock := w.Clock
			m.IOPressure, _ = ioProbe.run("host-io-pressure", func() (*IOPressure, error) {
				if workerIOPressure == nil {
					return &IOPressure{SampledAt: probeClock.Now(), Unavailable: "unsupported_os"}, nil
				}
				return workerIOPressure(probeClock), nil
			})
			if m.IOPressure != nil {
				m.IOPressure.AgeSeconds = max(0, w.Clock.Now().Sub(m.IOPressure.SampledAt).Seconds())
			}
			if m.CapabilityProfile != nil {
				a := w.availability.snapshot()
				m.CapabilityProfile.Availability = &a
			}
			// Snapshot at send time: preparation must not disappear from the
			// sensor age, and report-gap learning includes the entire control path.
			m.HostHealth = health.report(m.DiskVolumes)
			raw := ramGate.RawGB
			if ramGate.Unavailable {
				raw = -1
			}
			m.MemoryShadow = shadow.sample(w, &m, raw, jobs, reports, shadowAt)
			applyHostMountHealth(w, &m)
			w.Machine.UnavailableRoots = slices.Clone(m.UnavailableRoots)
			m.SharedHostPressure = pressureProbe.snapshot(w.Machine.SharedHost != nil)
			w.Machine.SharedHostPressure = m.SharedHostPressure
			m.AwakeAssertion = w.awake.report()
			heartbeatStarted := w.Clock.Now()
			reply, err := w.checkin(observeCtx, Checkin{NASPathReports: w.nasPathReports(), Machine: m, powerEpoch: powerEpoch, fleetProofIssue: w.fleet.proofIssue(), ephemeralRefusal: refusal, Attempts: reports, Recovering: recovering, Fresh: fresh, PreviousSession: root.state.PreviousSession})
			if powerEpoch != w.power.snapshot() {
				continue // This reply describes inventory and offers from before a power transition.
			}
			w.JoiningNetwork.Observe(err)
			if err == nil {
				w.Client.saveJoiningAddress()
			}
			var disconnected *checkinConnectionLost
			if !errors.As(err, &disconnected) {
				joiningFailures = 0
			} else {
				joiningFailures++
			}
			received := w.Clock.Now()
			health.noteHeartbeat(received.Sub(heartbeatStarted))
			select {
			case <-stopCh:
				startLeave() // Persist an in-flight offer without starting it after Ctrl-C.
			default:
			}
			if err == nil {
				unreportedFileTransfer = fileTransferOutcome{}
				w.publicationRelease = reply.PublicationRelease
				// A validated check-in enrolls the session, including legacy and dev workers.
				w.awake.permit(!leaving && !reply.Leave && !recovering && reply.HostMaintenance != "drained" && reply.HostMaintenance != "disabled")
				if settings := reply.MemoryShadowSettings; settings != nil {
					shadow.keepGB = settings.KeepGB
					shadow.reactionGrace = time.Duration(settings.GraceSeconds * float64(time.Second))
				}
				if receiptErr := saveEnrollmentReceipt(root.dir, m); receiptErr != nil {
					// Enrollment is an observer, never authority to terminate live work.
					// Retry next successful check-in; no filesystem paths or errors in logs.
					log.Printf("enrollment receipt unavailable; will retry")
				}
				w.compactNativeLaunch = reply.NativeLaunchProtocol == nativeLaunchProtocol
				w.fleet.noteReply(reply)
				w.inspectNASPaths(reply.NASPathChecks, root.state.CheckpointRoot)
				if reply.SharedHost != nil {
					w.Machine.SharedHost = cloneSharedHost(reply.SharedHost)
					if reply.SharedHost.InteractiveReserveGB == 0 {
						w.Machine.SharedHost = nil
					}
				}
				if reply.CPUBudgetCores != nil {
					w.Machine.CPUBudgetCores = *reply.CPUBudgetCores
				}
				if reply.HostMemoryBudget != nil {
					if err := w.syncJointMemoryCeiling(observeCtx, *reply.HostMemoryBudget); err != nil {
						return fmt.Errorf("%w: joint host ceiling: %v", ErrMemoryCeilingsRequired, err)
					}
					w.Machine.HostMemoryBudgetGB = reply.HostMemoryBudget.GiB
					w.Machine.HostMemoryBudgetMeasured = reply.HostMemoryBudget.Measured
				}
				fresh = false
				qualificationWorker := w
				qualificationPlans := slices.Clone(reply.ExtensionQualificationPlan)
				_, _ = qualification.run("extension-qualification", func() (bool, error) {
					var errs []error
					for _, plan := range qualificationPlans {
						errs = append(errs, qualificationWorker.reconcileExtensionQualification(ctx, plan))
					}
					return true, errors.Join(errs...)
				})
				root.state.Fresh = false
				if reply.FileCheckpoints {
					if w.CheckpointRoot != "" {
						return errors.New("NAS checkpoint-root cannot be combined with file-store checkpoints")
					}
					w.fileCheckpoints = true
					root.state.CheckpointRoot = filepath.Join(root.dir, "file-checkpoints")
					if err = os.MkdirAll(root.state.CheckpointRoot, 0700); err != nil {
						return err
					}
				}
				if !w.fileCheckpoints && !w.Machine.nasFree() && w.CheckpointRoot == "" && reply.CheckpointRoot != "" {
					root.state.CheckpointRoot = reply.CheckpointRoot
					w.publishCheckpointRoot(reply.CheckpointRoot)
				}
				if !startupHeld {
					if err = root.save(); err != nil {
						return err
					}
				}
				if reply.Leave && !recovering {
					leaving, leaveSent = true, true
				}
				// Admit against the readiness advertised in this check-in. Keep
				// cache discoveries out of the configured environment list.
				admissionWorker := w
				admissionWorker.Machine.Environments = m.Environments
				admissionWorker.Machine.Capabilities, admissionWorker.Machine.Release = m.Capabilities, m.Release
				admissionWorker.Machine.UnavailableRoots = w.sampleStorageRoots(ctx, root.state.CheckpointRoot)
				admissionWorker.Machine.HostHealth = health.snapshot(m.DiskVolumes)
				applyHostMountHealth(w, &admissionWorker.Machine)
				for _, d := range reply.Attempts {
					key := attemptKey{d.ID, d.Attempt, d.Session}
					if d.Job != nil && !startupHeld {
						j := *d.Job
						admissionWorker.acceptMemoryOffer(&j)
						j.LaunchTimings = &LaunchTimings{AssignmentReceivedAt: received, ObservedAt: received, CurrentPhase: launchDispatch}
						if !j.Spec.Needs.cpuOnly() && len(j.AllocatedDevices) == 0 {
							j.AllocatedDevices = []string{firstDevice(j, w.Machine)}
						}
						var unresolved error
						if j.Spec.localFirst() {
							j.Checkpoint = localCheckpointRoot(root.dir, j)
						} else if j.FileTransport {
							j.Checkpoint = filepath.Join(root.dir, "file-checkpoints", j.ID)
						} else if !filepath.IsAbs(j.Checkpoint) {
							rel := filepath.Clean(j.Checkpoint)
							if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
								// Refuse only this attempt; exiting orphaned every other
								// attempt and crash-looped on the same offer (#2146).
								j.Checkpoint, unresolved = "", errCheckpointOutsideRoot
							} else {
								j.Checkpoint = filepath.Join(root.state.CheckpointRoot, rel)
							}
						}
						s, e := newAttemptStore(root, j)
						if e != nil {
							return e
						}
						if leaving {
							r := Result{Machine: m.ID, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Interrupted: true, Error: "worker leaving before command started"}
							s.state.Result = &r
						}
						if unresolved != nil {
							e = unresolved
						} else if hold := workerMemoryHold(&admissionWorker.Machine); hold != nil {
							e = refuseAdmission(hold.Kind, "controllers", 1, 0, true)
						} else {
							e = localAttemptAdmission(admissionWorker, activeJobs(), j, environments.cores())
						}
						if e != nil {
							e = s.startFailure(j, launchRefused, e)
							r := startFailureOutcome(Result{Machine: m.ID, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Error: e.Error()}, e)
							s.state.Result = &r
						}
						if e = s.save(); e != nil {
							return e
						}
						spawn(s, nil)
						jobs = append(jobs, j)
						if e = persistIndex(); e != nil {
							return e
						}
					}
					if a := actors[key]; a != nil {
						// Maintenance fences new starts, not log/result replay.
						a.update(w, d, true, reply.AdmissionBlocked || startupHeld)
					}
				}
				for key, a := range actors {
					found := false
					for _, d := range reply.Attempts {
						if key == (attemptKey{d.ID, d.Attempt, d.Session}) {
							found = true
						}
					}
					if !found {
						a.update(w, AttemptDirective{}, true, reply.AdmissionBlocked || startupHeld)
					}
				}
				unavailable := leaving || recovering || reply.AdmissionBlocked || w.checkAvailability() != nil
				// A plain build (no extension setup) never touches the device,
				// so it runs beside device work like a CPU-scoped build (#1486).
				cpuPreparation := len(reply.EnvironmentPlan) > 0 && (reply.EnvironmentPlan[0].Platform == "cpu" || reply.EnvironmentPlan[0].Preparation == nil)
				environmentBusy := unavailable || !localEnvironmentPreparationFits(w, activeJobs(), cpuPreparation)
				for i := range reply.EnvironmentPlan {
					r := &reply.EnvironmentPlan[i]
					if r.BinaryRelative != "" && w.EnvironmentSourceRoot != "" {
						r.Binary = filepath.Join(w.EnvironmentSourceRoot, r.BinaryRelative)
					}
				}
				keep := (reply.HostMaintenance == "drained" || reply.HostMaintenance == "disabled" || reply.FilePlansDeferred && !leaving) && reply.PreparationStopAt == nil
				prepareWorker := w
				environments.mu.Lock()
				environments.prepare = prepareWorker.prepareRegisteredExtension
				environments.shared = nil
				if w.Machine.SharedHost != nil {
					environments.shared = &prepareWorker
				}
				environments.mu.Unlock()
				environments.sync(reply.EnvironmentPlan, environmentBusy, keep && w.Machine.SharedHost == nil)
				// A result can finish while check-in is in flight. Refresh the
				// same exact local reservations for launch admission.
				currentJobs := activeJobs()
				rt.mu.Lock()
				rt.batchJobs = currentJobs
				rt.batchSupervisors = maps.Clone(actors)
				rt.publishHostLedgerLocked()
				rt.mu.Unlock()
				if leaving && !leaveSent {
					err = w.Client.Call(observeCtx, "POST", "/api/workers/"+m.ID+"/leave", map[string]bool{"now": false}, nil)
					leaveSent = err == nil
				}
				if err == nil && stopLocally != nil && leaving && leaveSent {
					contact := w.Clock.Now()
					leaveContact.Store(&contact)
				}
				if err == nil && leaving && len(actors) == 0 && !recovering {
					return nil
				}
			}
			if err != nil {
				environments.sync(nil, true)
				for _, a := range actors {
					a.update(w, AttemptDirective{}, false, false)
				}
				var he *HTTPError
				if errors.As(err, &he) && (he.Status == 400 || he.Status == 401 || he.Status == 426 || he.Code == "machine_worker_conflict") {
					return err
				}
				log.Printf("worker %s reconnecting: %v", m.ID, err)
				// One dropped exchange may recover on the ordinary next check-in.
				if joiningFailures >= 2 && observeCtx.Err() == nil {
					switched, discoveryErr := w.Client.rediscoverJoining(observeCtx)
					if switched {
						log.Printf("worker %s found another endpoint for its pinned queue", m.ID)
						joiningFailures = 0
						retry = workerRetry{}
						eventCancel()
						eventCancel = startEvents()
						continue
					}
					if discoveryErr != nil && observeCtx.Err() == nil {
						log.Printf("worker %s queue rediscovery: %v", m.ID, discoveryErr)
					}
				}
				retry.failed(w.Clock.Now(), w.Interval)
			} else {
				retry.succeeded(w.Clock.Now(), w.Interval)
			}
		}
		select {
		case <-stopCh:
			startLeave()
		case <-w.control.wake:
			retry = workerRetry{}
		case <-powerWake:
			retry = workerRetry{}
		case <-tick.C:
		}
	}
}
