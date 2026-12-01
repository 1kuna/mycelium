//go:build queuecore

package myce

import (
	"context"
	"errors"

	core "mycelium/internal/queue"
)

func cancelCoreSubmission(ctx context.Context, writer *core.Queue[coreRecord], project, key string) (Cancellation, error) {
	if err := validateSubmissionKey(key); err != nil {
		return Cancellation{}, err
	}
	if project == "" {
		return Cancellation{}, errors.New("project is required")
	}
	var answer Cancellation
	err := writer.Write(ctx, func(tx *coreTx) error {
		digest := submissionDigest(project, key)
		receipt, err := coreSubmissionInTx(tx, digest)
		if err != nil {
			return err
		}
		answer = Cancellation{Project: project, SubmissionKey: &key, State: "absent", WillNotRun: true, Release: releaseState("not_applicable")}
		if receipt == nil {
			at := tx.Now().UTC()
			receipt = &submissionRecord{Kind: submissionReservation, Project: project, Key: key, Created: &at, CancelledAt: &at}
			tx.Set(coreSubmissionKey(digest), &coreRecord{submission: receipt})
		}
		switch receipt.Kind {
		case submissionExpired:
			answer.State, answer.Release = "unknown", nil
			return nil
		case submissionReservation:
			if receipt.CancelledAt == nil {
				return errors.New("submission cancellation timestamp missing")
			}
			at := receipt.CancelledAt.UTC()
			answer.AcknowledgedAt = &at
			return nil
		case submissionBinding:
			j, err := editCoreJob(tx, receipt.JobID)
			if err != nil {
				return err
			}
			removed := j == nil
			if removed {
				if receipt.Job == nil {
					return errors.New("submission binding has no retained job")
				}
				copy := cloneCoreRecord(&coreRecord{submission: receipt})
				receipt, j = copy.submission, copy.submission.Job
			}
			answer, err = cancelCoreJobInTx(tx, j, removed)
			if err == nil && removed {
				tx.Set(coreSubmissionKey(digest), &coreRecord{submission: receipt})
			}
			return err
		default:
			return errors.New("invalid submission receipt")
		}
	})
	if err != nil {
		return Cancellation{}, err
	}
	return answer, nil
}

func cancelCoreJobInTx(tx *coreTx, j *Job, removed bool) (Cancellation, error) {
	root, _ := tx.Get(coreRootKey)
	editor := coreAttemptEditor(tx, root.root.state, j, nil)
	editor.cancellationMembersByParent = make(map[string][]*Job)
	seen := map[string]bool{j.ID: true}
	pending := []*Job{j}
	for len(pending) != 0 {
		parent := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		add := func(id string) error {
			if seen[id] {
				return nil
			}
			seen[id] = true
			child, err := editCoreJob(tx, id)
			if child != nil && err == nil {
				editor.s.Jobs[id] = child
				editor.cancellationMembersByParent[parent.ID] = append(editor.cancellationMembersByParent[parent.ID], child)
				pending = append(pending, child)
			}
			return err
		}
		if parent.FanOut != nil {
			for _, id := range parent.FanOut.Children {
				if err := add(id); err != nil {
					return Cancellation{}, err
				}
			}
		}
		for id := range tx.Pieces(parent.ID) {
			if err := add(id); err != nil {
				return Cancellation{}, err
			}
		}
	}
	editor.cancelRequestedJob(j)
	tx.InvalidateAllPlans()
	return editor.cancellation(j, removed), nil
}
