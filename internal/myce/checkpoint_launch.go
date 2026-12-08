package myce

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func retryableAttemptStart(err error) bool {
	return !errors.Is(err, errWorkerReleasePending) &&
		(errors.Is(err, errWorkerCheckpoint) || errors.Is(err, errWorkerUnavailable))
}

// startFailureFinal says whether a failed start ends the attempt, the same for
// a detached custodian and the in-process actor. Pending checkpoint I/O and
// unconfirmed launches retry; a completed checkpoint failure is the attempt's
// outcome, so the queue can charge it and place the work elsewhere.
func (s *workerStore) startFailureFinal(err error) bool {
	return err != nil && (!retryableAttemptStart(err) || s.checkpointUnavailable)
}

func (s *workerStore) checkpointPreparationError(err error, fileTransfer bool) error {
	s.checkpointUnavailable = false
	if errors.Is(err, context.Canceled) {
		return err
	}
	s.checkpointUnavailable = !errors.Is(err, errCheckpointIOPending) && !errors.Is(err, errCheckpointMirrorPending)
	if s.checkpointUnavailable {
		err = runtimeErrorFor("checkpoint", err)
		if fileTransfer {
			return err
		}
	}
	return fmt.Errorf("%w: %w", errWorkerCheckpoint, err)
}

// A preparation observation can expire while its uncancellable filesystem
// writer still runs. Join that owner before repeating preflight or discovery:
// probing during our own bulk copy can refuse the attempt and abandon the copy.
// Do not consume its result here; the original preparation call consumes it.
func (s *workerStore) waitCheckpointPreparation(ctx context.Context) error {
	if s == nil {
		return nil
	}
	n := &s.nasPrepare
	n.mu.Lock()
	pending := n.pending
	n.mu.Unlock()
	if pending == nil {
		return nil
	}
	budget := n.timeout
	if budget <= 0 {
		budget = checkpointPreparationBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	select {
	case <-pending.done:
		return ctx.Err()
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("%w: %v (checkpoint copy pending)", errWorkerCheckpoint, errCheckpointIOPending)
		}
		return ctx.Err()
	}
}

func (w Worker) startAssignedAttempt(ctx context.Context, s *workerStore, j Job) (p *process, startErr error) {
	defer func() {
		if startErr != nil {
			// Both the local actor and the detached custodian use this entry.
			// Persist the comparison even when a local probe returns it directly.
			var recorded *recordedStartError
			if errors.Is(startErr, errWorkerMemory) && !errors.As(startErr, &recorded) {
				startErr = s.startFailureAt(j, launchRefused, startErr, w.Clock.Now())
			}
			startErr = &executionEvidenceError{startErr, safeExecutionEvidence(s.startExecutionEvidence(j), j.Attempt)}
		}
	}()
	if w.detachesAssignedAttempts() {
		return w.startCustodian(ctx, s, j)
	}
	timing := s.launchRecorder(w.Clock)
	timing.enter(launchBinding)
	defer func() {
		if retryableAttemptStart(startErr) {
			timing.enter(launchRetry)
		} else if startErr != nil {
			timing.finish("")
		}
	}()
	if err := s.waitCheckpointPreparation(ctx); err != nil {
		return nil, err
	}
	w.launchCtx = ctx
	bound, err := w.forAttempt(j)
	if err != nil {
		return nil, &executionEvidenceError{s.startFailure(j, launchRefused, err), safeExecutionEvidence(s.startExecutionEvidence(j), j.Attempt)}
	}
	return bound.startContext(ctx, s, j)
}

// Only a positive exact-attempt no-execution receipt authorizes removing a
// refused copy. Unknown/restored execution and started payloads keep ordinary
// settled-job retention. The source lives in an earlier attempt, never here.
func (w Worker) cleanupRefusedCheckpoint(ctx context.Context, s *workerStore) error {
	j, r := s.state.Job, s.state.Result
	// An attempt refused before its folder resolved has no copy (#2146).
	if j == nil || j.CheckpointMigration || j.Spec.ephemeral() || j.Checkpoint == "" || r == nil || r.ReleasePending || r.ID != j.ID || r.Attempt != j.Attempt || r.Session != j.Session {
		return nil
	}
	if r.CheckpointFloorMissing != nil {
		// A stale prepared copy can be the only remaining save. Keep it
		// under normal job retention when the required generation is missing.
		return nil
	}
	e := safeExecutionEvidence(r.ExecutionEvidence, j.Attempt)
	if e == nil || e.Main != executionNotStarted || e.Sidecars != executionNotStarted {
		return nil
	}
	if s.nasPrepare.inFlight() {
		return errCheckpointIOPending
	}
	if !filepath.IsAbs(j.Checkpoint) || j.Attempt < 1 {
		return errors.New("invalid refused checkpoint path")
	}
	if !modelRootLocalFilesystem(j.Checkpoint) {
		return nil
	}
	_, err := s.nasCleanup.runBounded(ctx, attemptCheckpoint(*j), func() (bool, error) {
		info, err := os.Lstat(j.Checkpoint)
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() {
			return false, errors.New("unexpected refused checkpoint parent")
		}
		return true, os.RemoveAll(attemptCheckpoint(*j))
	}, false)
	return err
}
