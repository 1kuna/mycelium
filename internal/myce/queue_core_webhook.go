//go:build queuecore

package myce

import (
	"context"
	"maps"
	"net/http"
	"time"

	core "mycelium/internal/queue"
)

type coreWebhookClaim struct {
	event   completionWebhookEvent
	target  string
	attempt int
}

func claimCoreWebhook(ctx context.Context, writer *core.Queue[coreRecord], targets map[string]map[string]string, id string) (coreWebhookClaim, error) {
	var claim coreWebhookClaim
	err := writer.Write(ctx, func(tx *coreTx) error {
		key := coreJobKey(id)
		record, _ := tx.Get(key)
		if record == nil || !webhookPending(record.job) {
			return nil
		}
		j := record.job
		c := j.Completion
		target := targets[j.Spec.Project][c.WebhookTarget]
		if target == "" || c.WebhookRetryAt != nil && tx.Now().Before(*c.WebhookRetryAt) {
			return nil
		}
		if c.DeliveryID == "" {
			c = tx.Edit(key).job.Completion
			claimCompletionID(c, "job-completion/"+id)
		}
		claim = coreWebhookClaim{
			event:  completionWebhookEvent{c.DeliveryID, id, j.Spec.SubmissionKey, j.State, maps.Clone(j.OutputRefs)},
			target: target, attempt: c.WebhookFailures,
		}
		return nil
	})
	if err != nil {
		return coreWebhookClaim{}, err
	}
	return claim, nil
}

func finishCoreWebhook(ctx context.Context, writer *core.Queue[coreRecord], claim coreWebhookClaim, delivered bool) error {
	return writer.Write(ctx, func(tx *coreTx) error {
		key := coreJobKey(claim.event.JobID)
		record, _ := tx.Get(key)
		if record == nil || !webhookPending(record.job) {
			return nil
		}
		c := record.job.Completion
		if c.DeliveryID != claim.event.ID || c.WebhookFailures != claim.attempt {
			return nil
		}
		c = tx.Edit(key).job.Completion
		now := tx.Now()
		c.WebhookRetryAt = nil
		if delivered {
			c.DeliveredAt = &now
		} else {
			c.WebhookFailures++
			if c.WebhookFailures < completionWebhookAttempts {
				next := now.Add((5 * time.Second) << (c.WebhookFailures - 1))
				c.WebhookRetryAt = &next
			}
		}
		return nil
	})
}

func runCoreCompletionWebhooks(ctx context.Context, writer *core.Queue[coreRecord], clock Clock, targets map[string]map[string]string) {
	if len(targets) == 0 {
		return
	}
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	for ctx.Err() == nil {
		view, now := writer.View(), clock.Now()
		var next time.Time
		var id string
		for candidate, record := range view.Records(core.Job) {
			j := record.job
			if !webhookPending(j) || targets[j.Spec.Project][j.Completion.WebhookTarget] == "" {
				continue
			}
			retry := j.Completion.WebhookRetryAt
			if retry == nil || !retry.After(now) {
				id = candidate
				break
			}
			if next.IsZero() || retry.Before(next) {
				next = *retry
			}
		}
		if id != "" {
			claim, err := claimCoreWebhook(ctx, writer, targets, id)
			if err == nil && claim.target != "" {
				delivered := postCompletionWebhook(ctx, client, claim.target, claim.event)
				if ctx.Err() != nil {
					return
				}
				err = finishCoreWebhook(ctx, writer, claim, delivered)
			}
			if err == nil {
				continue
			}
			// Wait for another successful queue publication before retrying
			// a storage or coordinator failure.
			view = writer.View()
			next = time.Time{}
		}
		var timer *time.Timer
		var due <-chan time.Time
		if !next.IsZero() {
			timer = time.NewTimer(next.Sub(clock.Now()))
			due = timer.C
		}
		select {
		case <-ctx.Done():
		case <-view.Changed():
		case <-due:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}
