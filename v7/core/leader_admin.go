package core

import (
	"context"
	"time"

	"mycelium/v7/contract"
)

func (l *Leader) HostState(ctx context.Context, machine string) (contract.HostState, error) {
	return currentView(ctx, l, func(q queueView) (contract.HostState, error) {
		defer q.mu.Unlock()
		return q.readHostState(machine)
	})
}

func (l *Leader) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	type snapshot struct {
		policy contract.Policy
		yaml   []byte
	}
	out, err := currentView(ctx, l, func(q queueView) (snapshot, error) {
		defer q.mu.Unlock()
		return snapshot{q.policy, q.policyYAML()}, nil
	})
	return out.policy, out.yaml, err
}

func (l *Leader) Extension(ctx context.Context, digest string) (contract.Extension, error) {
	return currentView(ctx, l, func(q queueView) (contract.Extension, error) {
		defer q.mu.Unlock()
		return q.extension(digest)
	})
}

func (l *Leader) Extensions(ctx context.Context) ([]contract.Extension, error) {
	return currentView(ctx, l, func(q queueView) ([]contract.Extension, error) {
		return q.extensions()
	})
}

// These projections need only the matched SQLite snapshot. Release the
// queue lock before scanning indexes or constructing delivery payloads.
func currentRows[T any](ctx context.Context, l *Leader, read func(queueView) (T, error)) (T, error) {
	return currentView(ctx, l, func(q queueView) (T, error) {
		q.mu.Unlock()
		return read(q)
	})
}

func (l *Leader) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	return currentRows(ctx, l, queueView.parity)
}

func (l *Leader) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	return currentRows(ctx, l, func(q queueView) (contract.Receiver, error) {
		return q.receiver(project, name)
	})
}

func (l *Leader) CompletionHeads(ctx context.Context, now time.Time) ([]contract.CompletionDelivery, time.Time, error) {
	out, err := currentRows(ctx, l, func(q queueView) (completionBatch, error) {
		return q.completionHeads(now)
	})
	return out.heads, out.nextRetry, err
}

func (l *Leader) FailedCompletions(ctx context.Context, now time.Time) (int, error) {
	return currentRows(ctx, l, func(q queueView) (int, error) {
		return q.failedCompletions(now)
	})
}

func (l *Leader) SubmissionHeads(ctx context.Context, now time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	out, err := currentRows(ctx, l, func(q queueView) (submissionBatch, error) {
		return q.submissionHeads(now)
	})
	return out.heads, out.oldest, out.nextRetry, err
}

func (l *Leader) FailedSubmissions(ctx context.Context) (int, error) {
	return currentRows(ctx, l, queueView.failedSubmissions)
}

func (l *Leader) IndexedFile(sha string) (contract.FileRef, bool, error) {
	type lookup struct {
		ref   contract.FileRef
		found bool
	}
	out, err := currentRows(context.Background(), l, func(q queueView) (lookup, error) {
		ref, found, err := q.indexedFile(sha)
		return lookup{ref, found}, err
	})
	return out.ref, out.found, err
}

func (l *Leader) OldestFiles() ([]contract.FileRef, error) {
	return currentRows(context.Background(), l, queueView.oldestFiles)
}
