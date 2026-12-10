package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

const (
	notifySetting = contract.SettingNotifyDeliveries
	healthSetting = "api.health.deliveries"
	retryBase     = 5 * time.Second
	retryMax      = time.Hour
	hookTimeout   = 30 * time.Second
)

// Deliver runs webhooks and health alerts until ctx ends. The health hook's
// startup check must succeed. An in-flight POST gets to finish and record its
// outcome even on shutdown. A restart can replay an unrecorded outcome with
// the same delivery ID.
func Deliver(ctx context.Context, q contract.Queue, hook string, allow []string, clock contract.Clock) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := &deliverer{
		q: q, dest: parseAllow(allow), clock: clock,
		active: map[receiverKey]string{}, changed: make(chan struct{}, 1),
	}
	if err := loadSetting(ctx, q, notifySetting, &d.notify); err != nil {
		return err
	}
	if d.notify == nil {
		d.notify = map[string]contract.WebhookOutcome{}
	}
	if err := d.loadJobs(ctx); err != nil {
		return err
	}
	seq := d.seq
	events, err := q.Events(ctx, seq)
	if err != nil {
		return err
	}
	var healthWake chan struct{}
	if hook != "" {
		if err := runHook(ctx, hook, nil, "--check"); err != nil {
			return fmt.Errorf("api: health hook check failed: %w", err)
		}
		h := healthDelivery{q: q, clock: clock, hook: hook, due: map[string]time.Time{}, health: map[string]healthRecord{}}
		if err := loadSetting(ctx, q, healthSetting, &h.health); err != nil {
			return err
		}
		if h.health == nil {
			h.health = map[string]healthRecord{}
		}
		healthWake = make(chan struct{}, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.run(ctx, healthWake)
		}()
		defer func() { cancel(); <-done }()
	}
	defer func() {
		d.posts.Wait()
		if err := d.flush(context.WithoutCancel(ctx)); err != nil {
			log.Printf("api: saving webhook outcomes at shutdown: %v", err)
		}
	}()

	var next, redo time.Time
	var timer deliveryTimer
	update := true
	for ctx.Err() == nil {
		if update && !clock.Now().Before(redo) {
			next, err = d.pass(ctx)
			redo = time.Time{}
			if err != nil && ctx.Err() == nil {
				log.Printf("api: webhook pass failed, retrying: %v", err)
				redo = clock.Now().Add(retryBase)
				next = redo
			}
		}
		update = false
		select {
		case <-ctx.Done():
			return nil
		case <-d.changed:
			update = true
		case <-timer.until(clock, next):
			timer, update = deliveryTimer{}, true
		case e, open := <-events:
			// Absorb a burst without starving finished POSTs or timers.
			for n := 0; open; n++ {
				seq = max(seq, e.Seq)
				if e.Kind == "job" {
					d.refresh = true
				}
				update = update || e.Kind == "job" || e.Kind == "submission" || e.Kind == "receiver"
				if n == 63 {
					break
				}
				select {
				case e, open = <-events:
					continue
				default:
				}
				break
			}
			if !open && ctx.Err() == nil {
				if events, err = q.Events(ctx, seq); err != nil {
					return err
				}
				d.refresh, update = true, true
			}
			select {
			case healthWake <- struct{}{}:
			default:
			}
		}
	}
	return nil
}

type deliveryTimer struct {
	at   time.Time
	wake <-chan time.Time
}

func (t *deliveryTimer) until(clock contract.Clock, at time.Time) <-chan time.Time {
	if at.IsZero() {
		return nil
	}
	if !at.Equal(t.at) {
		t.at, t.wake = at, clock.After(at.Sub(clock.Now()))
	}
	return t.wake
}

type receiverKey struct{ project, name string }

type webhook struct {
	receiverKey
	id         string // completion job ID or submission delivery ID
	payload    any
	submission bool
	class      string
	expires    time.Time
	outcome    contract.WebhookOutcome
}

type postedWebhook struct {
	hook    webhook
	outcome contract.WebhookOutcome
}

type deliverer struct {
	q          contract.Queue
	dest       destinations
	clock      contract.Clock
	seq        uint64
	retention  time.Duration
	refresh    bool
	jobs       map[string]contract.Job
	superseded map[string]bool

	notify      map[string]contract.WebhookOutcome
	notifyDirty bool
	active      map[receiverKey]string // one in-flight POST per named receiver
	unsaved     []postedWebhook        // completed POSTs the coordinator still owes to the store

	mu       sync.Mutex
	finished []postedWebhook // handed back by POST goroutines, under mu
	changed  chan struct{}
	posts    sync.WaitGroup
}

func loadSetting(ctx context.Context, q contract.Queue, key string, into any) error {
	data, err := q.Setting(ctx, key)
	if err != nil || len(data) == 0 {
		return err
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("api: setting %s: %w", key, err)
	}
	return nil
}

func webhookFailures(ctx context.Context, q contract.Queue, v contract.View) (*contract.WebhookFailures, error) {
	submissions, err := q.FailedSubmissions(ctx)
	if err != nil {
		return nil, err
	}
	var outcomes map[string]contract.WebhookOutcome
	if err := loadSetting(ctx, q, notifySetting, &outcomes); err != nil {
		return nil, err
	}
	superseded := map[string]bool{}
	for _, j := range v.Jobs {
		superseded[j.Spec.Supersedes] = true
	}
	var completions int
	for _, j := range v.Jobs {
		rec := outcomes[j.ID]
		expires := completionExpiry(j, v.ResultRetention)
		if rec.Failures > 0 && !rec.Delivered && j.State.Terminal() && !superseded[j.ID] &&
			(expires.IsZero() || v.At.Before(expires)) {
			completions++
		}
	}
	if submissions == 0 && completions == 0 {
		return nil, nil
	}
	return &contract.WebhookFailures{SubmissionRetrying: submissions, CompletionRetrying: completions}, nil
}

func saveSetting(ctx context.Context, q contract.Queue, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return q.SetSetting(ctx, key, data)
}

func (d *deliverer) loadJobs(ctx context.Context) error {
	view, err := d.q.WebhookView(ctx)
	if err != nil {
		return err
	}
	d.seq, d.refresh, d.retention = view.Seq, false, view.ResultRetention
	d.jobs, d.superseded = map[string]contract.Job{}, map[string]bool{}
	for _, j := range view.Jobs {
		d.jobs[j.ID] = j
		if j.Spec.Supersedes != "" {
			d.superseded[j.Spec.Supersedes] = true
		}
	}
	return nil
}

// flush is the shared write barrier. If a write fails, keep its exact
// outcome and retry that write before admitting any new POST. Receivers
// already in flight can finish and join the same list.
func (d *deliverer) flush(ctx context.Context) error {
	d.mu.Lock()
	d.unsaved = append(d.unsaved, d.finished...)
	d.finished = nil
	d.mu.Unlock()
	for len(d.unsaved) > 0 {
		post := d.unsaved[0]
		if post.hook.submission {
			if err := d.q.RecordSubmissionDelivery(ctx, post.hook.id, post.outcome); err != nil {
				return err
			}
		} else {
			d.notify[post.hook.id] = post.outcome
			if err := saveSetting(ctx, d.q, notifySetting, d.notify); err != nil {
				return err
			}
		}
		delete(d.active, post.hook.receiverKey)
		d.unsaved[0] = postedWebhook{}
		d.unsaved = d.unsaved[1:]
	}
	return nil
}

func earliest(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

func completionExpiry(j contract.Job, retention time.Duration) time.Time {
	if j.FinishedAt == nil {
		return time.Time{}
	}
	if retention <= 0 || retention > contract.WebhookRetention {
		retention = contract.WebhookRetention
	}
	return j.FinishedAt.Add(retention)
}

func (d *deliverer) completionHeads(ctx context.Context, now time.Time) (map[receiverKey]contract.Job, time.Time, error) {
	heads := map[receiverKey]contract.Job{}
	digests := map[receiverKey]string{}
	var next time.Time
	for _, j := range d.jobs {
		expires := completionExpiry(j, d.retention)
		if j.CompletionTarget == "" || !j.State.Terminal() || j.Batch != nil || d.superseded[j.ID] ||
			d.notify[j.ID].Delivered || !expires.IsZero() && !now.Before(expires) || !settled(j, d.jobs) {
			continue
		}
		key := receiverKey{j.Spec.Project, j.CompletionTarget}
		if _, busy := d.active[key]; busy {
			continue
		}
		outcome := d.notify[j.ID]
		if outcome.RetryAt != nil && now.Before(*outcome.RetryAt) {
			digest, ok := digests[key]
			if !ok {
				recv, err := d.receiver(ctx, key.project, key.name)
				if err != nil {
					return nil, next, err
				}
				if recv.Event != contract.EventSubmitted {
					digest = recv.Digest()
				}
				digests[key] = digest
			}
			if outcome.Receiver == digest {
				next = earliest(next, earliest(*outcome.RetryAt, expires))
				continue
			}
		}
		old, exists := heads[key]
		// Earliest completion first. ID breaks ties when several jobs
		// finished in one transaction.
		if !exists || expires.Before(completionExpiry(old, d.retention)) || expires.Equal(completionExpiry(old, d.retention)) && j.ID < old.ID {
			heads[key] = j
		}
	}
	return heads, next, nil
}

func (d *deliverer) pass(ctx context.Context) (time.Time, error) {
	var next time.Time
	if err := d.flush(context.WithoutCancel(ctx)); err != nil {
		return next, err
	}
	if d.refresh {
		if err := d.loadJobs(ctx); err != nil {
			return next, err
		}
	}
	now := d.clock.Now()
	for id := range d.notify {
		j, ok := d.jobs[id]
		if _, busy := d.active[receiverKey{j.Spec.Project, j.CompletionTarget}]; busy {
			continue
		}
		// Result retention can grow again before the webhook window ends.
		expires := completionExpiry(j, contract.WebhookRetention)
		if !ok || !expires.IsZero() && !now.Before(expires) {
			delete(d.notify, id)
			d.notifyDirty = true
			continue
		}
		next = earliest(next, expires)
	}
	if d.notifyDirty {
		if err := saveSetting(ctx, d.q, notifySetting, d.notify); err != nil {
			return next, err
		}
		d.notifyDirty = false
	}
	submissions, oldest, retry, err := d.q.SubmissionHeads(ctx, now)
	if err != nil {
		return next, err
	}
	next = earliest(next, retry)
	if oldest != nil {
		p := oldest.Payload
		expires := p.SubmittedAt.Add(contract.WebhookRetention)
		if now.Before(expires) {
			next = earliest(next, expires)
		} else if d.active[receiverKey{p.Project, oldest.ReceiverName}] != p.ID {
			if err := d.q.RecordSubmissionDelivery(ctx, p.ID, contract.WebhookOutcome{Expired: true}); err != nil {
				return next, err
			}
			next = now // bound cleanup to one expired row per pass
		}
	}

	completions, retry, err := d.completionHeads(ctx, now)
	if err != nil {
		return next, err
	}
	next = earliest(next, retry)
	hooks := map[receiverKey]webhook{}
	for key, job := range completions {
		event := webhookEvent{ID: "job-completion/" + job.ID, Event: contract.EventCompleted, JobID: job.ID,
			State: string(job.State), FinishedAt: job.FinishedAt, ResultReference: job.OutputRefs}
		if job.State == contract.StateFailed {
			event.DiagnosticCode, event.Reason, event.Next = job.DiagnosticCode, job.Reason, failureAction(job)
		}
		hooks[key] = webhook{receiverKey: key, id: job.ID, payload: event, expires: completionExpiry(job, d.retention), outcome: d.notify[job.ID]}
	}
	for _, sub := range submissions {
		p := sub.Payload
		expires := p.SubmittedAt.Add(contract.WebhookRetention)
		if now.Before(expires) {
			key := receiverKey{p.Project, sub.ReceiverName}
			hooks[key] = webhook{receiverKey: key, id: p.ID, payload: p, submission: true, class: p.Class,
				expires: expires, outcome: sub.Outcome}
		}
	}
	for key, hook := range hooks {
		if _, busy := d.active[key]; busy {
			continue
		}
		recv, err := d.receiver(ctx, key.project, key.name)
		if err != nil {
			return next, err
		}
		if hook.submission {
			if !recv.MatchesSubmission(hook.class) {
				continue // the registration changed after the snapshot
			}
		} else if recv.Event == contract.EventSubmitted {
			recv = contract.Receiver{} // this name has no completion receiver
		}
		digest := recv.Digest()
		if hook.outcome.Receiver == digest && hook.outcome.RetryAt != nil && now.Before(*hook.outcome.RetryAt) {
			next = earliest(next, earliest(*hook.outcome.RetryAt, hook.expires))
			continue
		}
		if !d.start(ctx, hook, recv.URL, digest) {
			break // a finished POST became a write barrier during this pass
		}
	}
	return next, nil
}

func (d *deliverer) receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	recv, err := d.q.Receiver(ctx, project, name)
	var api *contract.APIError
	if errors.As(err, &api) && api.Status == http.StatusNotFound {
		return contract.Receiver{}, nil
	}
	return recv, err
}

func (d *deliverer) start(ctx context.Context, hook webhook, url, digest string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.finished) != 0 || ctx.Err() != nil {
		return false
	}
	if !hook.expires.IsZero() && !d.clock.Now().Before(hook.expires) {
		select {
		case d.changed <- struct{}{}:
		default:
		}
		return false
	}
	d.active[hook.receiverKey] = hook.id
	d.posts.Go(func() {
		failure := "receiver_not_registered"
		if url != "" {
			failure = d.dest.post(context.WithoutCancel(ctx), url, hook.payload)
		}
		rec := contract.WebhookOutcome{Delivered: true}
		if failure != "" {
			n := 1
			if digest == hook.outcome.Receiver {
				n = max(0, hook.outcome.Failures) + 1
			}
			at := d.clock.Now().Add(min(retryBase<<min(n-1, 10), retryMax))
			rec = contract.WebhookOutcome{Failures: n, Error: failure, Receiver: digest, RetryAt: &at}
		}
		d.mu.Lock()
		d.finished = append(d.finished, postedWebhook{hook: hook, outcome: rec})
		d.mu.Unlock()
		select {
		case d.changed <- struct{}{}:
		default:
		}
	})
	return true
}

type healthDelivery struct {
	q       contract.Queue
	clock   contract.Clock
	hook    string
	health  map[string]healthRecord
	due     map[string]time.Time
	unsaved bool
}

type healthRecord struct {
	ID       string         `json:"delivery_id"`
	Alert    contract.Alert `json:"alert"`
	Opened   bool           `json:"opened,omitempty"`
	Closing  bool           `json:"closing,omitempty"`
	Failures int            `json:"failures,omitempty"`
}

func (d *healthDelivery) run(ctx context.Context, changed <-chan struct{}) {
	for ctx.Err() == nil {
		view, err := d.q.View(ctx)
		if err == nil {
			err = d.alerts(ctx, view)
		}
		var next time.Time
		if err == nil {
			for _, at := range d.due {
				next = earliest(next, at)
			}
		} else if ctx.Err() == nil {
			log.Printf("api: health hook pass failed, retrying: %v", err)
			next = d.clock.Now().Add(retryBase)
		}
		var wake <-chan time.Time
		if !next.IsZero() {
			wake = d.clock.After(next.Sub(d.clock.Now()))
		}
		select {
		case <-changed:
		case <-wake:
		case <-ctx.Done():
		}
	}
}

func failureAction(j contract.Job) string {
	switch j.DiagnosticCode {
	case "infrastructure_retries_exhausted":
		if j.ResumeFiles != nil {
			return "check fleet health and resume from the retained checkpoint once the infrastructure is repaired"
		}
		return "check fleet health, then resubmit once the infrastructure is repaired"
	case "upstream_failed", contract.CodeResultExpired:
		return "repair or rerun the upstream job and resubmit using its accepted outputs"
	case "start_deadline_exceeded", "give_up_at_reached":
		return "review the time limit and resubmit with a new window"
	default:
		return "fix the reported cause and resubmit; see the job logs for more detail"
	}
}

// settled: a fan-out parent that didn't succeed is delivered only when every
// piece has ended (a child the view no longer holds has ended long ago).
func settled(j contract.Job, jobs map[string]contract.Job) bool {
	if j.FanOut == nil || j.State == contract.StateSucceeded {
		return true
	}
	for _, c := range j.FanOut.Children {
		if child, ok := jobs[c]; ok && !child.State.Terminal() {
			return false
		}
	}
	return true
}

func mapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// ---- health alerts ------------------------------------------------------

type healthEvent struct {
	ID    string `json:"delivery_id"`
	State string `json:"state"` // open | closed
	contract.Alert
}

func (d *healthDelivery) alerts(ctx context.Context, v contract.View) error {
	current := map[string]contract.Alert{}
	for _, a := range Alerts(v) {
		current[a.Code+"/"+a.Machine] = a
	}
	changed := false
	for key, a := range current {
		rec, ok := d.health[key]
		if !ok {
			rec = healthRecord{ID: "health/" + key + "/" + strconv.FormatInt(a.Since.Unix(), 10), Alert: a}
			changed = true
		}
		if rec.Closing {
			rec.Closing, changed = false, true // back before the closing went out: the receiver never saw it close
		}
		d.health[key] = rec
	}
	for key, rec := range d.health {
		if _, ok := current[key]; ok || rec.Closing {
			continue
		}
		if rec.Opened {
			rec.Closing = true
			d.health[key] = rec
		} else {
			delete(d.health, key)
			delete(d.due, key)
		}
		changed = true
	}
	for _, key := range mapKeys(d.health) {
		rec := d.health[key]
		if (rec.Opened && !rec.Closing) || d.clock.Now().Before(d.due[key]) {
			continue
		}
		e := healthEvent{ID: rec.ID, State: "open", Alert: rec.Alert}
		if rec.Closing {
			e.ID, e.State = rec.ID+"/closed", "closed"
		}
		data, _ := json.Marshal(e)
		if err := runHook(ctx, d.hook, data); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			rec.Failures++
			d.health[key] = rec
			d.due[key] = d.clock.Now().Add(retryBase << min(rec.Failures-1, 6))
			changed = true
			continue
		}
		delete(d.due, key)
		if rec.Closing {
			delete(d.health, key)
		} else {
			rec.Opened, rec.Failures = true, 0
			d.health[key] = rec
		}
		changed = true
	}
	if changed || d.unsaved {
		d.unsaved = true
		if err := saveSetting(ctx, d.q, healthSetting, d.health); err != nil {
			return err
		}
		d.unsaved = false
	}
	return nil
}

// runHook runs the operator's executable with stdin and no fleet secrets in
// its environment.
func runHook(ctx context.Context, hook string, stdin []byte, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, hookTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, hook, args...)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return name == contract.EnvToken || name == contract.EnvJoin
	})
	cmd.Stdin = bytes.NewReader(stdin)
	return cmd.Run()
}
