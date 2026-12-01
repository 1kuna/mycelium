//go:build queuecore

package myce

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"time"

	core "mycelium/internal/queue"
)

type coreResultConfig struct {
	coreCheckinConfig
	files                 *coreFiles
	deliveryRoot          string
	infrastructureRetries int
}

func completeCore(ctx context.Context, writer *core.Queue[coreRecord], store *core.Store, config coreResultConfig, r Result) error {
	started := config.clock.Now()
	if r.ReleaseOnly && r.ReleasePending {
		return errors.New("release-only acknowledgement cannot be pending")
	}
	view := writer.View()
	row, _ := view.Get(coreJobKey(r.ID))
	var j *Job
	if row != nil {
		j = row.job
	} else {
		var err error
		j, err = readCoreJob(ctx, store, r.ID)
		if err != nil {
			return err
		}
	}
	if j == nil || !coreResultCurrent(j, r) && !coreResultCopy(j, r) {
		return ErrStale
	}
	var verified *Job
	var finalPath string
	var finalGeneration int64 = -1
	timings := PublicationTimings{}
	if coreResultCurrent(j, r) && !terminal(j.State) {
		if j.Spec.Resumable && !j.FileTransport && !r.ReleasePending && missingCheckpointFloor(j, r) == nil {
			finalPath = attemptCheckpoint(*j)
			var err error
			finalGeneration, err = coreFinalProgress(config.coreCheckinConfig, finalPath, r)
			if err != nil {
				return err
			}
		}
	}
	if !j.FileTransport && r.FinalCheckpointGeneration != nil && finalGeneration != *r.FinalCheckpointGeneration {
		r.FinalCheckpointGeneration = nil
	}
	if coreVerifyResult(j, r, started) {
		machine, _ := view.Get(coreMachineKey(r.Machine))
		if machine == nil || machine.machine.Session != r.Session {
			return ErrStale
		}
		if config.filesBlocked {
			return sharedFileStoreUnready()
		}
		manifest := r.OutputRefs
		if r.Success {
			if j.Spec.OutputDelivery == asyncNAS && !maps.Equal(j.PendingOutputRefs, r.OutputRefs) {
				return errors.New("async_nas requires the reserved immutable output manifest")
			}
			if err := validateOutputManifest(j.Spec.Outputs, manifest); err != nil {
				return err
			}
		} else {
			if err := validateDiagnosticManifest(j.Spec.KeepOnFailure, r.Diagnostics); err != nil {
				return err
			}
			manifest = r.Diagnostics.Files
		}
		verifyStarted := config.clock.Now()
		release, err := config.files.protectCoreInputs(ctx, manifest)
		if err != nil {
			return err
		}
		defer release()
		elapsed := max(0, config.clock.Now().Sub(verifyStarted).Seconds())
		timings.VerificationSeconds = &elapsed
		verified = j
	}

	var rejected error
	err := writer.Write(ctx, func(tx *coreTx) error {
		key := coreJobKey(r.ID)
		j, err := coreJobInTx(tx, r.ID)
		if err != nil || j == nil {
			return errors.Join(ErrStale, err)
		}
		current := coreResultCurrent(j, r)
		wasTerminal := terminal(j.State)
		if !current && !coreResultCopy(j, r) {
			return ErrStale
		}
		machine, _ := tx.Get(coreMachineKey(r.Machine))
		isSession := machine != nil && machine.machine.Session == r.Session
		if r.ReleasePending && (!current || !isSession) {
			return ErrStale
		}
		if verified != nil && (!isSession || !coreVerifyResult(j, r, tx.Now()) ||
			!maps.Equal(j.Spec.Outputs, verified.Spec.Outputs) ||
			(j.Spec.OutputDelivery == asyncNAS && r.Success && !maps.Equal(j.PendingOutputRefs, r.OutputRefs))) {
			return ErrStale
		}
		root := tx.Edit(coreRootKey).root
		j, err = editCoreJob(tx, key.ID)
		if err != nil {
			return err
		}
		if isSession {
			machine = tx.Edit(coreMachineKey(r.Machine))
		} else {
			machine = nil
		}
		editor := coreAttemptEditor(tx, root.state, j, machine)
		editor.productionInfrastructureRetries = config.infrastructureRetries
		editor.deliveryRoot, editor.models = config.deliveryRoot, config.models
		// Baselines use the committed host facts, including competing copies.
		// The check-in path records one when the exact worker next reports.
		report, _ := tx.Get(coreReportKey(r.Machine))
		if launchCapacityRefusal(r) || report == nil || report.machine.Session != r.Session {
			editor.unreported = map[string]bool{r.Machine: true}
		}
		restoreCoreResultCatalog(tx, editor, j, r)
		if err := editor.retainWorkerDataCleanup(r); err != nil {
			return err
		}
		if current && isSession && finalGeneration >= 0 && finalPath == attemptCheckpoint(*j) {
			j.Progress = finalGeneration
			noteCheckpointTarget(j, allocationMachine(machine.machine, j.AllocatedDevices), j.Attempt, finalGeneration)
		}
		if !r.ReleasePending {
			editor.settleRelease(r, true)
			if current {
				j.ReleaseConfirmed, j.OwnerFrozen = true, false
				if j.Reason == ownerFrozenReason || j.Reason == ownerSignalsFrozen {
					j.Reason = ""
				}
				if j.LastStopOutcome == "release pending" {
					j.LastStopOutcome = "released"
				}
			}
		}
		switch {
		case r.ReleaseOnly && current && isSession:
			editor.completeCurrentRelease(j, r)
		case r.ReleaseOnly:
		case !current || !isSession:
			// Cooperating old copies can release, but cannot publish results.
			rejected = ErrStale
		case terminal(j.State):
			retainAttemptStopTimeline(j, r, stopTimeline(j, r))
			if verified != nil && wallTimeDiagnosticsAllowed(j, r) {
				for i := range j.AttemptHistory {
					h := &j.AttemptHistory[i]
					if h.Attempt == r.Attempt && h.Machine == r.Machine && h.Session == r.Session {
						h.Diagnostics = r.Diagnostics
					}
				}
			}
		default:
			if r.ReleasePending {
				editor.retainRelease(j)
				key := releaseKey(HostRelease{Job: r.ID, Machine: r.Machine, Session: r.Session, Attempt: r.Attempt})
				if hold, ok := editor.s.HostReleases[key]; ok {
					hold.CleanupFailed = true
					editor.s.HostReleases[key] = hold
				}
			}
			if r.Forced {
				j.LastStopOutcome = "forced"
				if r.ReleasePending {
					j.LastStopOutcome += "; release pending"
				}
			}
			if wallTimeStopped(j) && r.Success {
				rejected = ErrStale
			}
			if err := editor.completeCurrentAttempt(j, r, verified != nil, NativeCheckFailure{}, &timings, started, nil); err != nil {
				return err
			}
		}
		persistCoreResultCatalog(tx, editor)
		editor.s.Jobs, editor.s.Machines = nil, nil
		root.state = editor.s
		markCoreJobChange(tx, j)
		if current && isSession && !wasTerminal {
			return settleCoreJobRelations(tx, j)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return rejected
}

// Learning can update only keys referenced by this attempt's frozen inputs
// and the current storage target. Seed their accumulators from the writer's
// overlay so two results in a single group retain both observations.
func restoreCoreResultCatalog(tx *coreTx, q *Queue, j *Job, r Result) {
	q.s.WorkObservations = make(map[string]WorkObservation)
	q.s.StorageObservations = make(map[string]StorageObservation)
	loadWork := func(id string) {
		if record, _ := tx.Get(coreCatalogKey("work_observations", id)); record != nil {
			q.s.WorkObservations[id] = *record.catalog.(*WorkObservation)
		}
	}
	loadStorage := func(id string) {
		if record, _ := tx.Get(coreCatalogKey("storage_observations", id)); record != nil {
			q.s.StorageObservations[id] = *record.catalog.(*StorageObservation)
		}
	}
	if j.Timing != nil && j.Timing.Key != nil {
		loadWork(identityHash(j.Timing.Key))
	}
	if j.CPUDemand != nil {
		loadWork(j.CPUDemand.Key)
	}
	if j.StorageEnvelope != nil && j.StorageEnvelope.Key != nil {
		loadStorage(identityHash(j.StorageEnvelope.Key))
	}
	if sample, _ := q.storageLearningSample(j, r); sample != nil && sample.storageKey != nil {
		loadStorage(identityHash(sample.storageKey))
	}
}

func coreCatalogKey(group, id string) core.Key {
	return core.Key{Kind: core.Catalog, ID: group + "/" + id}
}

func persistCoreResultCatalog(tx *coreTx, q *Queue) {
	set := func(key core.Key, value any) {
		old, _ := tx.Get(key)
		if old == nil || !reflect.DeepEqual(old.catalog, value) {
			tx.Set(key, &coreRecord{catalog: value})
		}
	}
	for id, value := range q.s.WorkObservations {
		set(coreCatalogKey("work_observations", id), &value)
	}
	for id, value := range q.s.StorageObservations {
		set(coreCatalogKey("storage_observations", id), &value)
	}
	q.s.WorkObservations, q.s.StorageObservations = nil, nil
}

func coreFinalProgress(config coreCheckinConfig, path string, r Result) (int64, error) {
	if config.nasProgress == nil {
		return -1, errors.New("legacy checkpoint reader unavailable")
	}
	event := "final"
	if r.ReleaseOnly {
		event = "release"
	}
	reader := config.nasProgress
	key := fmt.Sprintf("%s:%d:%s", event, r.Attempt, r.Session)
	generation, err := reader.event(config.clock, key, path, func() (int64, error) {
		if reader.scan != nil {
			return reader.scan(path)
		}
		return checkpointProgress(path)
	})
	if errors.Is(err, errCheckpointIOPending) || errors.Is(err, errCheckpointIOTimeout) {
		return -1, err
	}
	if err != nil {
		return -1, nil
	}
	return generation, nil
}

func coreResultCurrent(j *Job, r Result) bool {
	return (j.State == "running" || j.State == "stopping" || terminal(j.State)) && attemptRecordFor(j, j.Machine).ownsResult(&r)
}

func coreResultCopy(j *Job, r Result) bool {
	for _, copy := range j.Copies {
		if r.Attempt == copy.Attempt && r.Machine == copy.Machine && r.Session == copy.Session {
			return true
		}
	}
	return false
}

func coreVerifyResult(j *Job, r Result, now time.Time) bool {
	if !coreResultCurrent(j, r) || (r.Success && wallTimeExpired(j, now)) || cancelled(j) || r.ReleaseOnly || !j.storedFileResults() {
		return false
	}
	withDiagnostics := !r.Success && r.Diagnostics != nil && j.Spec.capturesFailure()
	acceptsPayload := j.State == "running" || j.State == "stopping" &&
		(attemptDiskLimitFailure(r) || plannedPriorityStop(j) || wallTimeStopped(j)) || wallTimeDiagnosticsAllowed(j, r)
	return acceptsPayload && (r.Success && !r.Interrupted || withDiagnostics)
}
