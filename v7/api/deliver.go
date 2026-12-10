package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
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
	"time"

	"mycelium/v7/contract"
)

// Settings that record what was delivered, so a restart resends at most
// the POSTs whose acknowledgement wasn't yet recorded.
const (
	notifySetting = contract.SettingNotifyDeliveries
	healthSetting = "api.health.deliveries"
)

const (
	webhookAttempts = 5               // then the delivery waits for its receiver to be registered again
	retryBase       = 5 * time.Second // first retry after a failed delivery, doubling
	// hookTimeout bounds one run of the operator's health hook, so a wedged
	// hook can't hold delivery (or the queue's startup check) forever.
	hookTimeout = 30 * time.Second
)

// Deliver runs completion webhooks and health alerts until ctx ends. It
// checks the health hook with --check first and returns that failure, so
// the queue refuses to start with a broken hook. Each webhook is posted
// per job after its pieces settle; each alert opening and closing is sent to
// the hook as JSON on stdin. Delivery is at least once: every POST and hook
// run carries a delivery_id that is stable across retries and restarts, and
// receivers deduplicate on it. Each outcome is recorded through queue
// settings before the next, so a restart resends only a delivery the queue
// died before recording.
//
// Once started, delivery never stops the queue: the event stream resumes
// from the last sequence it delivered, and a pass that fails is logged and
// run again with every job it covered.
func Deliver(ctx context.Context, q contract.Queue, hook string, allow []string, clock contract.Clock) error {
	if hook != "" {
		if err := runHook(ctx, hook, nil, "--check"); err != nil {
			return fmt.Errorf("api: health hook check failed: %w", err)
		}
	}
	d := &deliverer{q: q, hook: hook, dest: parseAllow(allow), clock: clock, jobDue: map[string]time.Time{}, alertDue: map[string]time.Time{}, unsaved: map[string]bool{}}
	if err := d.load(ctx); err != nil {
		return err
	}
	v, err := q.View(ctx)
	if err != nil {
		return err
	}
	seq := v.Seq
	events, err := q.Events(ctx, seq)
	if err != nil {
		return err
	}
	var touched []string // jobs changed since the last pass that succeeded
	for _, j := range v.Jobs {
		touched = append(touched, j.ID)
	}
	owed := true
	var redo time.Time // a failed pass runs again then
	for {
		if owed {
			err := d.reconcile(ctx, touched)
			if ctx.Err() != nil {
				return nil // stopped mid-pass: what was delivered is recorded
			}
			if err != nil {
				log.Printf("api: delivery pass failed, retrying: %v", err)
				redo = clock.Now().Add(retryBase)
			} else {
				touched, owed, redo = nil, false, time.Time{}
			}
		}
		at, ok := d.next()
		if !redo.IsZero() && (!ok || redo.Before(at)) {
			at, ok = redo, true
		}
		var wake <-chan time.Time
		if ok {
			wake = clock.After(at.Sub(clock.Now()))
		}
		select {
		case <-ctx.Done():
			return nil
		case <-wake:
			owed = true
		case e, open := <-events:
			for open {
				seq = max(seq, e.Seq)
				if e.Kind == "job" && e.Job != "" {
					touched = append(touched, e.Job)
				}
				select {
				case e, open = <-events:
					continue
				default:
				}
				break
			}
			if !open {
				if ctx.Err() != nil {
					return nil
				}
				if events, err = q.Events(ctx, seq); err != nil {
					return err // the queue closed
				}
			}
			owed = true
		}
	}
}

// reconcile reads the queue and runs one pass over the touched jobs.
func (d *deliverer) reconcile(ctx context.Context, touched []string) error {
	v, err := d.q.View(ctx)
	if err != nil {
		return err
	}
	return d.pass(ctx, v, touched)
}

type deliverer struct {
	q        contract.Queue
	hook     string
	dest     destinations
	clock    contract.Clock
	notify   map[string]notifyRecord // job ID -> delivery
	health   map[string]healthRecord // alert key -> delivery
	jobDue   map[string]time.Time    // job ID -> earliest retry; absent = now
	alertDue map[string]time.Time    // alert key -> earliest retry; absent = now
	parked   []string                // jobs out of attempts, waiting for their receiver to be registered again
	unsaved  map[string]bool         // setting key -> its last save failed
}

type notifyRecord struct {
	Delivered bool   `json:"delivered,omitempty"`
	Failures  int    `json:"failures,omitempty"`
	Error     string `json:"error,omitempty"`
	Receiver  string `json:"receiver,omitempty"` // digest of the registration the failures were against
}

type healthRecord struct {
	ID       string         `json:"delivery_id"`
	Alert    contract.Alert `json:"alert"`
	Opened   bool           `json:"opened,omitempty"`  // the opening reached the hook
	Closing  bool           `json:"closing,omitempty"` // the problem cleared; the closing is owed
	Failures int            `json:"failures,omitempty"`
}

func (d *deliverer) load(ctx context.Context) error {
	for key, into := range map[string]any{notifySetting: &d.notify, healthSetting: &d.health} {
		data, err := d.q.Setting(ctx, key)
		if err != nil {
			return err
		}
		if len(data) > 0 {
			if err := json.Unmarshal(data, into); err != nil {
				return fmt.Errorf("api: setting %s: %w", key, err)
			}
		}
	}
	if d.notify == nil {
		d.notify = map[string]notifyRecord{}
	}
	if d.health == nil {
		d.health = map[string]healthRecord{}
	}
	for id, r := range d.notify {
		if !r.Delivered && r.Failures >= webhookAttempts {
			d.parked = append(d.parked, id)
		}
	}
	return nil
}

func (d *deliverer) save(ctx context.Context, key string, v any) error {
	data, err := json.Marshal(v)
	if err == nil {
		err = d.q.SetSetting(ctx, key, data)
	}
	d.unsaved[key] = err != nil
	return err
}

// next is the earliest owed retry.
func (d *deliverer) next() (time.Time, bool) {
	var at time.Time
	for _, due := range []map[string]time.Time{d.jobDue, d.alertDue} {
		for _, t := range due {
			if at.IsZero() || t.Before(at) {
				at = t
			}
		}
	}
	return at, !at.IsZero()
}

func (d *deliverer) ready(due map[string]time.Time, key string) bool {
	t, ok := due[key]
	return !ok || !d.clock.Now().Before(t)
}

func (d *deliverer) failed(due map[string]time.Time, key string, failures int) {
	due[key] = d.clock.Now().Add(retryBase << min(failures-1, 6))
}

func (d *deliverer) pass(ctx context.Context, v contract.View, touched []string) error {
	if d.hook != "" {
		if err := d.alerts(ctx, v); err != nil {
			return err
		}
	}
	return d.webhooks(ctx, v, touched)
}

// ---- completion webhooks ------------------------------------------------

func (d *deliverer) webhooks(ctx context.Context, v contract.View, touched []string) error {
	jobs := map[string]contract.Job{}
	superseded := map[string]bool{}
	for _, j := range v.Jobs {
		jobs[j.ID] = j
		if j.Spec.Supersedes != "" {
			superseded[j.Spec.Supersedes] = true
		}
	}
	var candidates []string
	for _, id := range append(append(touched, d.parked...), mapKeys(d.jobDue)...) {
		if j, ok := jobs[id]; ok && j.Batch != nil {
			id = j.Batch.Parent
		}
		if !slices.Contains(candidates, id) {
			candidates = append(candidates, id)
		}
	}
	for _, id := range candidates {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := d.webhook(ctx, jobs, superseded, id); err != nil {
			return err
		}
	}
	changed := false
	for id := range d.notify {
		if _, ok := jobs[id]; !ok {
			delete(d.notify, id)
			changed = true
		}
	}
	d.parked = slices.DeleteFunc(d.parked, func(id string) bool { _, ok := jobs[id]; return !ok })
	if changed || d.unsaved[notifySetting] {
		return d.save(ctx, notifySetting, d.notify)
	}
	return nil
}

// webhook delivers one job's completion if it is owed now. Each POST's
// outcome is recorded before the next POST, so a restart resends at most
// the one in flight. A POST once sent finishes, within webhookTimeout, and
// is recorded even when delivery stops: abandoning it would leave a
// completion the receiver may have accepted unrecorded, sent again after
// the restart.
func (d *deliverer) webhook(ctx context.Context, jobs map[string]contract.Job, superseded map[string]bool, id string) error {
	j, ok := jobs[id]
	rec := d.notify[id]
	if !ok || !j.State.Terminal() || j.Batch != nil || superseded[id] || rec.Delivered || !settled(j, jobs) {
		delete(d.jobDue, id)
		return nil
	}
	if !d.ready(d.jobDue, id) {
		return nil
	}
	target := j.CompletionTarget
	if target == "" {
		return nil
	}
	recv, err := d.q.Receiver(ctx, j.Spec.Project, target)
	var api *contract.APIError
	if errors.As(err, &api) && api.Status == http.StatusNotFound {
		recv, err = contract.Receiver{}, nil // none registered yet: wait for one
	}
	if err != nil {
		return err
	}
	// A completion out of attempts waits for its receiver's next successful
	// registration, which may keep the URL (r6.77 parity).
	digest := ""
	if recv.URL != "" {
		sum := sha256.Sum256([]byte(recv.URL + "\x00" + recv.Registration))
		digest = hex.EncodeToString(sum[:8])
	}
	if rec.Failures >= webhookAttempts {
		if rec.Receiver == digest {
			return nil // still the registration that failed it: wait for the owner to fix it
		}
		rec.Failures = 0
		d.parked = slices.DeleteFunc(d.parked, func(p string) bool { return p == id })
	}
	sent := context.WithoutCancel(ctx)
	failure := "receiver_not_registered"
	if recv.URL != "" {
		event := webhookEvent{ID: "job-completion/" + id, JobID: id, Key: j.Spec.SubmissionKey, State: string(j.State), ResultReference: j.OutputRefs}
		if j.State == contract.StateFailed {
			event.DiagnosticCode, event.Reason, event.Next = j.DiagnosticCode, j.Reason, failureAction(j)
		}
		failure = d.dest.post(sent, recv.URL, event)
	}
	delete(d.jobDue, id)
	if failure == "" {
		d.notify[id] = notifyRecord{Delivered: true}
		return d.save(sent, notifySetting, d.notify)
	}
	rec.Failures++
	rec.Error, rec.Receiver = failure, digest
	d.notify[id] = rec
	if rec.Failures >= webhookAttempts {
		d.parked = append(d.parked, id)
	} else {
		d.failed(d.jobDue, id, rec.Failures)
	}
	return d.save(sent, notifySetting, d.notify)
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

func (d *deliverer) alerts(ctx context.Context, v contract.View) error {
	current := map[string]contract.Alert{}
	for _, a := range Alerts(v) {
		key := a.Code + "/" + a.Machine
		if a.Device != "" {
			key += "/" + a.Device
		}
		current[key] = a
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
			delete(d.alertDue, key)
		}
		changed = true
	}
	for _, key := range mapKeys(d.health) {
		rec := d.health[key]
		if (rec.Opened && !rec.Closing) || !d.ready(d.alertDue, key) {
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
			d.failed(d.alertDue, key, rec.Failures)
			changed = true
			continue
		}
		delete(d.alertDue, key)
		if rec.Closing {
			delete(d.health, key)
		} else {
			rec.Opened, rec.Failures = true, 0
			d.health[key] = rec
		}
		changed = true
	}
	if changed || d.unsaved[healthSetting] {
		return d.save(ctx, healthSetting, d.health)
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
