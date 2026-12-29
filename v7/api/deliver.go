package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/startup"
)

const (
	healthSetting = contract.HealthDeliveries
	retryBase     = 5 * time.Second
	hookTimeout   = 30 * time.Second
)

// HookStatus reports failures without exposing the hook path or its output.
type HookStatus struct {
	checkFailed, deliveryFailed atomic.Bool
}

func (s *HookStatus) Retrying() bool {
	return s.checkFailed.Load() || s.deliveryFailed.Load()
}

func Deliver(ctx context.Context, q contract.Queue, hook string, allow []string, clock contract.Clock) error {
	return new(HookStatus).Deliver(ctx, q, hook, allow, clock)
}

// Deliver runs webhooks and health alerts until ctx ends. An in-flight POST
// finishes and records its outcome even on shutdown. A restart can replay an
// unrecorded outcome with the same delivery ID.
func (status *HookStatus) Deliver(ctx context.Context, q contract.Queue, hook string, allow []string, clock contract.Clock) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := &deliverer{
		q: q, dest: parseAllow(allow), clock: clock,
		active: map[receiverKey]string{}, changed: make(chan struct{}, 1),
	}
	seq := q.EventSequence()
	events, err := q.Events(ctx, seq)
	if err != nil {
		return err
	}
	var healthWake chan struct{}
	if hook != "" {
		h := healthDelivery{status: status, q: q, clock: clock, hook: hook, due: map[string]time.Time{}, health: map[string]healthRecord{}}
		if err := loadSetting(ctx, q, healthSetting, &h.health); err != nil {
			return err
		}
		if h.health == nil {
			h.health = map[string]healthRecord{}
		}
		healthWake = make(chan struct{}, 1)
		// The diagnostic may depend on a remote service. Neither webhooks
		// nor actual alerts have to wait for it.
		var hooks sync.WaitGroup
		hooks.Go(func() {
			_ = startup.WaitAny(ctx, "health hook check", func() error {
				err := runHook(ctx, hook, nil, "--check")
				status.checkFailed.Store(err != nil)
				return err
			})
		})
		hooks.Go(func() { h.run(ctx, healthWake) })
		defer func() { cancel(); hooks.Wait() }()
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
		case e, open := <-events.Events:
			// Absorb a burst without starving finished POSTs or timers.
			for n := 0; open; n++ {
				seq = max(seq, e.Seq)
				update = update || e.Kind == "job" || e.Kind == "submission" || e.Kind == "receiver"
				if n == 63 {
					break
				}
				select {
				case e, open = <-events.Events:
					continue
				default:
				}
				break
			}
			if !open && ctx.Err() == nil {
				if err := events.Err(); err != nil {
					log.Printf("api: webhook event stream: %v", err)
					select {
					case <-ctx.Done():
						return nil
					case <-clock.After(retryBase):
					}
				}
				if events, err = q.Events(ctx, seq); err != nil {
					return err
				}
				update = true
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
	q       contract.Queue
	dest    destinations
	clock   contract.Clock
	active  map[receiverKey]string // one in-flight POST per named receiver
	unsaved []postedWebhook        // completed POSTs the coordinator still owes to the store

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
	completions, err := q.FailedCompletions(ctx, v.At)
	if err != nil {
		return nil, err
	}
	if len(submissions) == 0 && len(completions) == 0 {
		return nil, nil
	}
	return &contract.WebhookFailures{SubmissionRetrying: submissions.Total(), CompletionRetrying: completions.Total(),
		SubmissionCauses: submissions, CompletionCauses: completions}, nil
}

func saveSetting(ctx context.Context, q contract.Queue, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return q.SetSetting(ctx, key, data)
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
			if err := d.q.RecordCompletionDelivery(ctx, post.hook.id, post.outcome); err != nil {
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

func (d *deliverer) pass(ctx context.Context) (time.Time, error) {
	var next time.Time
	if err := d.flush(context.WithoutCancel(ctx)); err != nil {
		return next, err
	}
	now := d.clock.Now()
	submissions, oldest, retry, err := d.q.SubmissionHeads(ctx, now)
	if err != nil {
		return next, err
	}
	next = earliest(next, retry)
	if oldest != nil {
		p := oldest.Payload
		expires := p.Expires()
		if now.Before(expires) {
			next = earliest(next, expires)
		} else if d.active[receiverKey{p.Project, oldest.ReceiverName}] != p.ID {
			if err := d.q.RecordSubmissionDelivery(ctx, p.ID, contract.WebhookOutcome{Expired: true}); err != nil {
				return next, err
			}
			next = now // bound cleanup to one expired row per pass
		}
	}

	completions, retry, err := d.q.CompletionHeads(ctx, now)
	if err != nil {
		return next, err
	}
	next = earliest(next, retry)
	hooks := map[receiverKey]webhook{}
	for _, completion := range completions {
		key := receiverKey{completion.Project, completion.ReceiverName}
		hooks[key] = webhook{receiverKey: key, id: completion.Payload.JobID, payload: completion.Payload, expires: completion.Expires, outcome: completion.Outcome}
	}
	for _, sub := range submissions {
		p := sub.Payload
		expires := p.Expires()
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
		if err := contract.Confirm(d.q); err != nil {
			log.Printf("api: webhook left to the machine that runs the queue now: %v", err)
			return
		}
		failure := "receiver_not_registered"
		if url != "" {
			failure = d.dest.post(context.WithoutCancel(ctx), url, hook.payload)
		}
		var expiry time.Time
		if hook.submission {
			expiry = hook.expires
		}
		rec := hook.outcome.AfterPost(d.clock.Now(), digest, failure, expiry)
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
	status  *HookStatus
	q       contract.Queue
	clock   contract.Clock
	hook    string
	health  map[string]healthRecord
	due     map[string]time.Time
	unsaved bool
}

type healthRecord = contract.HealthDelivery

func (d *healthDelivery) pass(ctx context.Context) (time.Time, error) {
	view, err := d.q.View(ctx)
	if err != nil {
		return time.Time{}, err
	}
	if err := d.alerts(ctx, view); err != nil {
		return time.Time{}, err
	}
	var next time.Time
	for _, at := range d.due {
		next = earliest(next, at)
	}
	return next, nil
}

func (d *healthDelivery) run(ctx context.Context, changed <-chan struct{}) {
	var nextPass time.Time
	for ctx.Err() == nil {
		if remaining := nextPass.Sub(d.clock.Now()); remaining > 0 {
			select {
			case <-d.clock.After(remaining):
			case <-ctx.Done():
				return
			}
		}
		// This snapshot covers any change queued during the interval.
		select {
		case <-changed:
		default:
		}
		nextPass = d.clock.Now().Add(time.Second)
		next, err := d.pass(ctx)
		d.status.deliveryFailed.Store(len(d.due) > 0)
		if err != nil && ctx.Err() == nil {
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

// ---- health alerts ------------------------------------------------------

type healthEvent struct {
	ID    string `json:"delivery_id"`
	State string `json:"state"` // open | closed
	contract.Alert
}

func (d *healthDelivery) alerts(ctx context.Context, v contract.View) error {
	changed := contract.ReconcileHealth(d.health, Alerts(v), d.clock.Now())
	for key := range d.due {
		if _, ok := d.health[key]; !ok {
			delete(d.due, key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(d.health)) {
		rec := d.health[key]
		if !rec.Ready(d.clock.Now(), d.due[key]) {
			continue
		}
		if err := contract.Confirm(d.q); err != nil {
			return err
		}
		err := RunHealthHook(ctx, d.hook, rec)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("api: health hook for %s failed, retrying: %v", rec.ID, err)
		}
		due, keep := rec.RecordResult(d.clock.Now(), err == nil)
		if due.IsZero() {
			delete(d.due, key)
		} else {
			d.due[key] = due
		}
		changed = changed || !keep || rec != d.health[key]
		if keep {
			d.health[key] = rec
		} else {
			delete(d.health, key)
		}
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

// RunHealthHook delivers one committed obligation outside the queue writer.
func RunHealthHook(ctx context.Context, hook string, rec contract.HealthDelivery) error {
	e := healthEvent{ID: rec.ID, State: "open", Alert: rec.Alert}
	if rec.Closing && rec.Opened {
		e.ID, e.State = rec.ID+"/closed", "closed"
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return runHook(ctx, hook, data)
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
