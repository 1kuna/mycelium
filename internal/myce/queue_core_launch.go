//go:build queuecore

package myce

import (
	"context"
	"errors"
	"strconv"

	core "mycelium/internal/queue"
)

func authorizeCoreBatchLaunch(ctx context.Context, writer *core.Queue[coreRecord], config coreCheckinConfig, request workerLaunchRequest) error {
	l := request.HostLaunch
	if l.Kind != "batch" {
		return ErrStale
	}
	if request.Custody != nil && !request.Custody.valid() {
		return invalidNativeCustody()
	}
	attempt, err := strconv.Atoi(l.Attempt)
	if err != nil || attempt <= 0 {
		return &batchLaunchConflict{boundary: launchRPCStale}
	}
	r := Result{Execution: Execution{ID: l.Key, Attempt: attempt}, Machine: l.Machine, Session: l.Session}
	_, err = gateCoreBatch(ctx, writer, config, r, request.Custody, false)
	return err
}

func startedCoreBatch(ctx context.Context, writer *core.Queue[coreRecord], config coreCheckinConfig, request workerStartedRequest) (*float64, error) {
	if request.Custody != nil && (request.Custody.Phase != "started" || !request.Custody.valid()) {
		return nil, invalidNativeCustody()
	}
	return gateCoreBatch(ctx, writer, config, request.Result, request.Custody, true)
}

func gateCoreBatch(ctx context.Context, writer *core.Queue[coreRecord], config coreCheckinConfig, r Result, custody *nativeLaunchCustody, started bool) (*float64, error) {
	unknown, refused := error(ErrStale), error(ErrStale)
	if !started {
		unknown, refused = &batchLaunchConflict{boundary: launchRPCStale}, &batchLaunchConflict{boundary: queueLaunchRefused}
	}
	jobKey, machineKey := coreJobKey(r.ID), coreMachineKey(r.Machine)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		view := writer.View()
		row, _ := view.Get(jobKey)
		if row == nil || !coreResultCurrent(row.job, r) {
			return nil, unknown
		}
		machine, _ := view.Get(machineKey)
		report, _ := view.Get(coreReportKey(r.Machine))
		if machine == nil || machine.machine.Session != r.Session || machine.machine.Gone {
			return nil, refused
		}
		if report == nil || report.machine.Session != r.Session {
			return nil, sharedQueueControlRetry()
		}
		s, _ := corePlacementInputs(view)
		q := &Queue{s: s, clock: config.clock, models: config.models, memoryEvidence: config.memory,
			nasAvailable: config.nasAvailable, files: config.bundles, sharedFilesBlocked: config.filesBlocked, detachedRead: true}
		q.refreshHostMemory()
		m := q.s.Machines[r.Machine]
		var predicate string
		if q.assignedLaunchAllowed(m, r.Session, row.job) {
			predicate = q.startPlacementRejection(row.job)
		} else {
			predicate = "host_launch"
		}
		var remaining *float64
		var rejection error
		err := writer.Write(ctx, func(tx *coreTx) error {
			j, err := currentCoreAttempt(tx, r)
			if err != nil {
				return unknown
			}
			current, _ := tx.Get(machineKey)
			if current == nil || current.machine.Session != r.Session || current.machine.Gone ||
				cancelled(j) || j.ReleaseConfirmed || j.State != "running" || !dependencyReady(j) {
				return refused
			}
			if !tx.UnchangedSince(view.Sequence()) {
				return errCoreAdmissionChanged
			}
			if j.StartedAt == nil && expired(j.Spec.StartBy, tx.Now()) || wallTimeExpired(j, tx.Now()) {
				return refused
			}
			if predicate == startStorageProbePending {
				return sharedQueueControlRetry()
			}
			if predicate == "checkpoint_store_unavailable" {
				return sharedFileStoreUnready()
			}
			j = tx.Edit(jobKey).job
			if predicate != "" {
				coreAttemptEditor(tx, state{}, j, current).recordStartRefusal(j, predicate)
				rejection = refused
				return nil
			}
			root := tx.Edit(coreRootKey).root
			editor := coreAttemptEditor(tx, root.state, j, current)
			editor.s.Machines[m.ID], editor.models, editor.environments = m, config.models, config.environments
			editor.clearStartRefusal(j)
			if started {
				if err := retainResolvedModelSnapshots(j, m, r.ResolvedModelSnapshots); err != nil {
					return err
				}
			}
			if custody != nil {
				if err := editor.recordNativeLaunchCustody(j, *custody); err != nil {
					return err
				}
			}
			if started {
				editor.retainAttemptResources(j, r.Resources)
				retainInputsStagedAt(j, r.InputsStagedAt)
				retainStagingTimings(j, r.StagingTimings)
				retainLaunchTimings(j, r.LaunchTimings)
				editor.markStarted(j)
				if at := wallTimeDeadline(j); at != nil {
					left := max(0, at.Sub(tx.Now()).Seconds())
					remaining = &left
				}
			}
			editor.s.Jobs, editor.s.Machines = nil, nil
			root.state = editor.s
			return nil
		})
		if errors.Is(err, errCoreAdmissionChanged) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return remaining, rejection
	}
}
