package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
)

func TestSharedQueueMemberReconcilesReleaseBeforeReplacement(t *testing.T) {
	for _, tc := range []struct {
		name string
		sig  syscall.Signal
	}{{"planned", syscall.SIGTERM}, {"crash", syscall.SIGKILL}} {
		t.Run(tc.name, func(t *testing.T) {
			pg := startProofPostgres(t)
			a := pg.authority(t)
			dir := t.TempDir()
			old := startProofMember(t, dir, "old", "127.0.0.1:0", pg.dsn)
			first := proofLeader(t, a, old, 0)
			next := startProofMember(t, dir, "next", "127.0.0.1:0", pg.dsn)
			owner := machine("owner", "cpu", "owner-fixture")
			replacement := machine("replacement", "cpu", "replacement-fixture")
			job := proofSubmit(t, old.client, proofSpec("release-before-replacement"))
			before := proofAssignment(t, old.client, owner, job.ID)
			release := resultIdentity(before)
			release.ReleaseOnly = true
			if err := old.client.Call(t.Context(), http.MethodPost, "/api/workers/"+owner.ID+"/leave",
				map[string]bool{"now": true}, nil); err != nil {
				t.Fatal(err)
			}
			old.stop(t, tc.sig)
			proofLeader(t, a, next, first.number)
			// Spend the stop grace while the owner is still in restart grace,
			// then let that exact session report before considering placement.
			if err := next.client.Call(t.Context(), http.MethodPost, "/api/dev/clock/advance",
				map[string]float64{"seconds": StopGrace.Seconds() + 1}, nil); err != nil {
				t.Fatal(err)
			}
			stop := proofCheckin(t, next.client, owner)
			if len(stop.Attempts) != 1 || !stop.Attempts[0].Stop || !stop.Attempts[0].Kill ||
				stop.Attempts[0].Execution != release.Execution || stop.Attempts[0].Session != release.Session {
				t.Fatalf("successor did not send an exact kill after stop grace: %+v", stop.Attempts)
			}
			const complete = "/api/workers/complete"
			wrongAttempt, wrongSession := release, release
			wrongAttempt.Attempt++
			wrongSession.Session = replacement.Session
			for _, bad := range []Result{wrongAttempt, wrongSession} {
				if err := next.client.Call(t.Context(), http.MethodPost, complete, bad, nil); err != nil {
					t.Fatal(err)
				}
			}
			if offer := proofCheckin(t, next.client, replacement); len(offer.Attempts) != 0 {
				t.Fatalf("replacement received work before exact release: %+v", offer.Attempts)
			}
			stopping, err := next.client.GetJob(t.Context(), job.ID)
			if err != nil || stopping.State != "stopping" || stopping.Attempt != before.Attempt ||
				stopping.Losses != before.Losses || len(stopping.Copies) != 1 || stopping.Copies[0].ReleaseConfirmed {
				t.Fatalf("pending custody changed on handover: %+v, %v", stopping, err)
			}
			if err := next.client.Call(t.Context(), http.MethodPost, complete, release, nil); err != nil {
				t.Fatal(err)
			}
			after := proofAssignment(t, next.client, replacement, job.ID)
			if after.Attempt != before.Attempt+1 || after.Session != replacement.Session ||
				len(after.Copies) != 2 || !after.Copies[0].ReleaseConfirmed || after.Copies[1].ReleaseConfirmed {
				t.Fatalf("replacement did not follow exact release: %+v", after)
			}
			release.ReleaseOnly, release.Success = false, true
			var refusal *HTTPError
			err = next.client.Call(t.Context(), http.MethodPost, complete, release, nil)
			if !errors.As(err, &refusal) || refusal.Code != "request_stale" {
				t.Fatalf("superseded attempt's result = %v", err)
			}
			active, err := next.client.GetJob(t.Context(), job.ID)
			if err != nil || active.State != "running" || active.Attempt != after.Attempt ||
				active.Session != after.Session || active.Copies[1].ReleaseConfirmed {
				t.Fatalf("stale result changed the replacement: %+v, %v", active, err)
			}
		})
	}
}

func proofCheckin(t *testing.T, c Client, m Machine) Reply {
	t.Helper()
	var reply Reply
	in := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second}
	if err := c.Call(t.Context(), http.MethodPost, "/api/workers/checkin", in, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func proofAssignment(t *testing.T, c Client, m Machine, job string) *Job {
	t.Helper()
	for _, directive := range proofCheckin(t, c, m).Attempts {
		if directive.Job != nil && directive.ID == job {
			return directive.Job
		}
	}
	t.Fatal("worker did not receive the exact assignment")
	return nil
}

// Hold the proposal before the worker checks its handover. For Started
// the first exchange returns a probe 204 without authorizing execution.
func TestSharedQueueMemberDelayedControl(t *testing.T) {
	for _, action := range []string{"grant", "start", "stop"} {
		t.Run(action, func(t *testing.T) {
			pg := startProofPostgres(t)
			a := pg.authority(t)
			dir := t.TempDir()
			old := startProofMember(t, dir, "old", "127.0.0.1:0", pg.dsn)
			first := proofLeader(t, a, old, 0)
			m := machine("fixture-worker", "cpu", "fixture-host")
			job := proofSubmit(t, old.client, proofSpec(action))
			req := Result{Machine: m.ID, Session: m.Session}
			if action != "grant" {
				assigned := proofAssignment(t, old.client, m, job.ID)
				req.Execution = Execution{ID: assigned.ID, Attempt: assigned.Attempt}
			}
			if action == "stop" {
				var started map[string]any
				if err := old.client.Call(t.Context(), http.MethodPost, "/api/workers/started", req, &started); err != nil {
					t.Fatal(err)
				}
				if _, err := old.client.Cancel(t.Context(), job.ID); err != nil {
					t.Fatal(err)
				}
			}

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			captured, deliver := make(chan struct{}, 1), make(chan struct{})
			client := old.client
			// Route both messages through the stable worker-facing endpoint.
			// The fixture changes its backend only after the new turn is live.
			next := startProofMember(t, dir, "next", "127.0.0.1:0", pg.dsn)
			route := make(chan struct{})
			stopPath := "/api/workers/" + url.PathEscape(m.ID) + "/events"
			client.HTTP = &http.Client{Transport: proofRoundTrip(func(req *http.Request) (*http.Response, error) {
				select {
				case <-route:
					req = req.Clone(req.Context())
					upstream, _ := url.Parse(next.client.URL)
					req.URL.Host, req.Host = upstream.Host, upstream.Host
				default:
				}
				res, err := http.DefaultTransport.RoundTrip(req)
				if err != nil {
					return nil, err
				}

				proposal := action == "grant" && req.URL.Path == "/api/workers/checkin" &&
					res.Header.Get(sharedTurnHeader) != "" && res.StatusCode == http.StatusOK ||
					action == "start" && req.URL.Path == "/api/workers/started" && res.StatusCode == http.StatusNoContent ||
					action == "stop" && req.URL.Path == stopPath && res.StatusCode == http.StatusOK
				if !proposal {
					return res, nil
				}
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil {
					return nil, err
				}
				res.Body = io.NopCloser(bytes.NewReader(body))
				captured <- struct{}{}
				select {
				case <-deliver:
					return res, nil
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			})}
			done := make(chan error, 1)
			var reply Reply
			var started map[string]any
			var event WorkerEvent
			go func() {
				switch action {
				case "grant":
					done <- client.Call(ctx, http.MethodPost, "/api/workers/checkin",
						Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second}, &reply)
				case "start":
					done <- client.Call(ctx, http.MethodPost, "/api/workers/started", req, &started)
				case "stop":
					done <- client.Call(ctx, http.MethodGet, stopPath+"?session="+url.QueryEscape(m.Session), nil, &event)
				}
			}()
			select {
			case <-captured:
			case err := <-done:
				t.Fatalf("control ended before the reply was held: %v", err)
			case <-ctx.Done():
				t.Fatal("control reply was not produced")
			}
			old.stop(t, syscall.SIGTERM)
			proofLeader(t, a, next, first.number)
			close(route)
			close(deliver)
			err := <-done
			if err == nil {
				t.Fatal("delayed control reply conferred authority after handover")
			}
			if len(reply.Attempts) != 0 || started != nil || event.Cursor != "" {
				t.Fatal("refused control reply reached the worker's destination")
			}
			if action == "start" {
				j, err := next.client.GetJob(ctx, job.ID)
				if err != nil || j.StartedAt != nil {
					t.Fatalf("delayed start was committed: job=%v err=%v", j, err)
				}
			}
			if action == "stop" {
				if err := next.client.Call(ctx, http.MethodGet, stopPath+"?session="+url.QueryEscape(m.Session), nil, &event); err != nil {
					t.Fatal(err)
				}
				if len(event.Events) != 1 || event.Events[0].ID != req.ID ||
					event.Events[0].Attempt != req.Attempt || event.Events[0].Session != req.Session {
					t.Fatal("successor did not issue the committed stop for the exact attempt")
				}
			}
		})
	}
}

func TestSharedQueueMemberHungStorePromotion(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	old := startProofMember(t, dir, "old", "127.0.0.1:0", pg.dsn)
	first := proofLeader(t, a, old, 0)
	bundle := proofFrozenBundle(t, old.client)
	old.stop(t, syscall.SIGTERM)
	// Store reads open non-blocking and refuse non-regular files, so no local
	// file can hang them. The survivor's verification hook stands in for a
	// hung mount: it blocks, ignoring cancellation, until the hold is lifted.
	hold := filepath.Join(dir, "survivor")
	if err := os.WriteFile(hold+".hang-store", nil, 0600); err != nil {
		t.Fatal(err)
	}
	survivor := startProofMember(t, dir, "survivor", "127.0.0.1:0", pg.dsn)
	proofEventually(t, "retained bundle verification to reach the blocked read", func() bool {
		_, err := os.Stat(hold + ".store-blocked")
		return err == nil
	})
	second := proofLeader(t, a, survivor, first.number)
	plain := proofSubmit(t, survivor.client, proofSpec("while-store-blocked"))
	backedSpec := proofSpec("requires-store")
	backedSpec.Resumable = true
	backed := proofSubmit(t, survivor.client, backedSpec)
	m := machine("plain-worker", "cpu", "plain-host")
	assigned := proofAssignment(t, survivor.client, m, plain.ID)
	execution := Result{Machine: m.ID, Session: m.Session, Execution: Execution{ID: assigned.ID, Attempt: assigned.Attempt}}
	if err := survivor.client.Call(t.Context(), http.MethodPost, "/api/workers/started", execution, nil); err != nil {
		t.Fatal(err)
	}
	execution.Success = true
	if err := survivor.client.Call(t.Context(), http.MethodPost, "/api/workers/complete", execution, nil); err != nil {
		t.Fatal(err)
	}
	reply := proofCheckin(t, survivor.client, machine("backed-worker", "cpu", "backed-host"))
	for _, d := range reply.Attempts {
		if d.ID == backed.ID && d.Job != nil {
			t.Fatal("assigned file-dependent work before the backing was ready")
		}
	}
	proofUnavailable(t, survivor.client.Call(t.Context(), http.MethodGet, "/api/files/blobs/"+bundle, nil, nil))

	// Verify renewal over the lease window while still blocking verification.
	proofEventually(t, "renewal during the blocked read", func() bool {
		turn, err := a.current(t.Context())
		return err == nil && sameSharedTurn(turn, second) && turn.ready && turn.expires.Sub(second.expires) > proofMemberLease
	})
	if err := os.Remove(hold + ".hang-store"); err != nil {
		t.Fatal(err)
	}
	proofEventually(t, "file-dependent work to resume", func() bool {
		var reply Reply
		m := machine("backed-worker", "cpu", "backed-host")
		err := survivor.client.Call(t.Context(), http.MethodPost, "/api/workers/checkin",
			Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second}, &reply)
		if err != nil {
			return false
		}
		for _, d := range reply.Attempts {
			if d.ID == backed.ID && d.Job != nil {
				return true
			}
		}
		return false
	})
}

func TestSharedQueuePostgresStartupErrorSanitized(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const role, database, password = "fixture_role", "fixture_database", "fixture_password"
	target := t.TempDir() // no PostgreSQL socket exists here
	dsn := "host=" + strconv.Quote(target) + " dbname=" + database + " user=" + role + " sslmode=disable"
	// A quoted Unix-socket path in the pgx keyword format uses single quotes.
	dsn = strings.ReplaceAll(dsn, `"`, "'")
	secret := filepath.Join(t.TempDir(), "pg-password")
	if err := os.WriteFile(secret, []byte(password+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	// The password belongs only in the private file.
	for _, inline := range []string{dsn + " password=" + password, "postgres://" + role + ":" + password + "@db.invalid/" + database, "postgres://" + role + "@db.invalid/" + database + "?password=" + password} {
		if _, err := openSharedQueueAuthority(ctx, inline, "", 0); !errors.Is(err, errSharedPostgresDSNPassword) {
			t.Fatalf("inline password accepted: %v", err)
		}
	}
	_, err := openSharedQueueAuthority(ctx, dsn, secret, 0)
	for _, detail := range []string{target, database, role, password} {
		if strings.Contains(fmt.Sprint(err), detail) {
			t.Fatal("PostgreSQL startup error contains connection details")
		}
	}
	if err == nil || err.Error() != "shared queue PostgreSQL authority could not be opened" {
		t.Fatal("startup did not return the sanitized PostgreSQL error")
	}
}

func TestSharedQueuePostgresHoldsFrozenEnvironment(t *testing.T) {
	for _, state := range []string{"missing", "faulted"} {
		t.Run(state, func(t *testing.T) {
			pg := startProofPostgres(t)
			a := pg.authority(t)
			q, turn := proofOpenSharedQueue(t, a, t.TempDir(), state, proofClock())
			defer func() { _ = a.renew(t.Context(), turn, 0, false) }()
			s := proofSpec("locked-environment")
			s.Environment = Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Platforms: []string{"cpu"},
				Files: map[string][]byte{"uv.lock": []byte("version = 1\n"), "pyproject.toml": []byte("[project]\nname = 'fixture'\n")}}
			j, err := q.Submit(s)
			if err != nil {
				t.Fatal(err)
			}
			ref := q.s.Jobs[j.ID].EnvironmentRecipes["cpu"].FilesRef
			if ref == nil {
				t.Fatal("submission did not freeze its environment")
			}
			m := machine("fixture-worker", "cpu", "fixture-host")
			m.EnvironmentBuilder = true
			checkin := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second}
			reply, err := q.CheckinKeyed(checkin)
			if err != nil || len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch == nil {
				t.Fatalf("healthy queue did not offer preparation: %v", err)
			}
			plan := reply.EnvironmentPlan[0]
			if err := q.AuthorizeLaunch(*plan.Launch); err != nil {
				t.Fatal(err)
			}
			checkin.Machine.EnvironmentReports = []EnvironmentReport{{Key: plan.Key, State: "ready", Attempt: plan.Launch.Attempt}}
			checkin.Machine.Environments = []string{plan.Key}
			store := q.files
			if state == "missing" {
				q.files = nil
			} else {
				q.sharedWriter.storageFault.Store(true)
			}

			// An exclusive file-lifecycle holder must not gate control while storage is unavailable.
			q.fileLifecycle.Lock()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				reply, err := q.CheckinKeyedContext(ctx, checkin)
				if err == nil && (len(reply.Attempts) != 0 || len(reply.EnvironmentPlan) != 0 || len(reply.ModelPlan) != 0) {
					err = fmt.Errorf("unavailable backing conferred a job or plan")
				}
				done <- err
			}()
			select {
			case err = <-done:
				q.fileLifecycle.Unlock()
			case <-ctx.Done():
				q.fileLifecycle.Unlock()
				<-done
				t.Fatal("check-in waited on a blocked file lifecycle")
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(q.s.Machines[m.ID].Environments, plan.Key) {
				t.Fatal("fixture did not report the cached environment as ready")
			}
			builder := machine("other-builder", "cpu", "other-host")
			builder.EnvironmentBuilder = true
			reply, err = q.CheckinKeyed(Checkin{Machine: builder, AttemptProtocol: keyedAttemptProtocol, period: time.Second})
			if err != nil || len(reply.EnvironmentPlan) != 0 || len(reply.Attempts) != 0 {
				t.Fatalf("unavailable backing offered preparation: plan=%v err=%v", len(reply.EnvironmentPlan), err)
			}
			if j := q.s.Jobs[j.ID]; j.State != "queued" || j.Attempt != 0 {
				t.Fatalf("file-dependent job was assigned: %s attempt %d", j.State, j.Attempt)
			}
			if _, err := q.Submit(s); err != nil {
				t.Fatalf("durable submission replay during storage outage: %v", err)
			}
			s.SubmissionKey = "new-lockfile"
			_, err = q.Submit(s)
			proofUnavailable(t, err)
			q.files = store
			q.sharedWriter.storageFault.Store(false)
			reply, err = q.CheckinKeyed(checkin)
			if err != nil || !slices.ContainsFunc(reply.Attempts, func(d AttemptDirective) bool {
				return d.ID == j.ID && d.Job != nil && len(d.Job.EnvironmentRecipes["cpu"].Files) != 0
			}) {
				t.Fatalf("healthy backing did not deliver the original hydrated assignment: %v", err)
			}
			if _, err := q.Submit(s); err != nil {
				t.Fatalf("retry after backing recovered: %v", err)
			}
		})
	}
}

func TestSharedQueueMemberRepromotesWithBlockedRequest(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	member := startProofMember(t, dir, "survivor", "127.0.0.1:0", pg.dsn)
	first := proofLeader(t, a, member, 0)
	bundle := proofFrozenBundle(t, member.client)
	path := filepath.Join(dir, "files", "blobs", bundle)
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	// The real blob request owns its old queue admission until the retained
	// bundle read finishes, even after its socket is closed.
	client := member.client
	client.HTTP = http.DefaultClient
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.Call(ctx, http.MethodGet, "/api/files/blobs/"+bundle, nil, nil)
	}()
	var fifo *os.File
	proofEventually(t, "old request to open blocked bundle", func() bool {
		fd, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_NONBLOCK, 0600)
		if err != nil {
			return false
		}
		fifo = os.NewFile(uintptr(fd), "blocked-store-read")
		return true
	})
	defer func() {
		_ = os.Remove(path)
		_ = os.WriteFile(path, payload, 0600)
		_ = fifo.Close()
	}()
	select {
	case err := <-done:
		t.Fatalf("old bundle request did not stay blocked: %v", err)
	default:
	}
	if err := a.renew(t.Context(), first, 0, false); err != nil {
		t.Fatal(err)
	}
	proofLeader(t, a, member, first.number)
	job := proofSubmit(t, member.client, proofSpec("plain-job-after-repromotion"))
	if job.ID == "" {
		t.Fatal("the new turn did not accept a submission")
	}
}

func TestSharedQueueMemberControlCheckUsesUnlockedPostgresRead(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	member := startProofMember(t, dir, "first", "127.0.0.1:0", pg.dsn)
	first := proofLeader(t, a, member, 0)
	confirm := func(ctx context.Context, c Client, turn sharedQueueTurn) int {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+sharedTurnPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+c.Token)
		req.Header.Set(sharedVerifyHeader, sharedControlProtocol)
		req.Header.Set(sharedTurnHeader, strconv.FormatInt(turn.number, 10))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		return res.StatusCode
	}
	// A plain PostgreSQL read can complete while the coordinator row is locked.
	tx, err := a.begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, _, err := lockedSharedTurn(t.Context(), tx); err != nil {
		t.Fatal(err)
	}
	if status := confirm(t.Context(), member.client, first); status != http.StatusNoContent {
		t.Errorf("current-turn confirmation under a locked row returned %d", status)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	member.stop(t, syscall.SIGTERM)
	next := startProofMember(t, dir, "next", "127.0.0.1:0", pg.dsn)
	second := proofLeader(t, a, next, first.number)
	if status := confirm(t.Context(), next.client, first); status != http.StatusServiceUnavailable {
		t.Errorf("stale turn confirmation returned %d", status)
	}
	if status := confirm(t.Context(), next.client, second); status != http.StatusNoContent {
		t.Errorf("current successor confirmation returned %d", status)
	}
}

func TestSharedQueueMemberRetriesLaunchAcrossHandover(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	old := startProofMember(t, dir, "first", "127.0.0.1:0", pg.dsn)
	first := proofLeader(t, a, old, 0)
	m := machine("fixture-worker", "cpu", "fixture-host")
	job := proofSubmit(t, old.client, proofSpec("launch-on-successor"))
	j := proofAssignment(t, old.client, m, job.ID)
	next := startProofMember(t, dir, "next", "127.0.0.1:0", pg.dsn)
	nextURL, err := url.Parse(next.client.URL)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const retryCode = "shared_queue_control_retry"
	firstTurn := strconv.FormatInt(first.number, 10)
	var handedOver, staleRefused bool
	var firstCheckin, checkedIn string
	type launchReply struct {
		path, want, turn string
		status           int
		Code             string `json:"code"`
		Reason           string `json:"error"`
	}
	var last launchReply

	c := old.client
	c.HTTP = &http.Client{Transport: proofRoundTrip(func(req *http.Request) (*http.Response, error) {
		last = launchReply{path: req.URL.Path, want: req.Header.Get(sharedTurnHeader)}
		if handedOver {
			req = req.Clone(req.Context())
			req.URL.Host, req.Host = nextURL.Host, nextURL.Host
		}
		res, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			last.Reason = err.Error()
			return nil, err
		}
		last.turn, last.status = res.Header.Get(sharedTurnHeader), res.StatusCode
		if res.StatusCode >= 300 {
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil {
				last.Reason = err.Error()
				return nil, err
			}
			_ = json.Unmarshal(body, &last)
			res.Body = io.NopCloser(bytes.NewReader(body))
		}
		if !handedOver {
			res.Body.Close()
			if last.want != "" || last.turn != firstTurn || last.status != http.StatusNoContent {
				return nil, fmt.Errorf("first turn did not return a launch probe: %+v", last)
			}
			// Retire the first turn before the worker receives its probe reply.
			old.stop(t, syscall.SIGTERM)
			proofLeaderContext(t, ctx, a, next, first.number)
			handedOver = true
			res.Body = http.NoBody
		}
		return res, nil
	})}
	c.Pause = func(ctx context.Context, delay time.Duration) error {
		if last.status != http.StatusServiceUnavailable || last.Code != retryCode {
			return waitStatusPause(ctx, delay)
		}
		if last.want == firstTurn && last.turn == "" {
			staleRefused = true
			return ctx.Err()
		}
		if last.want == "" || last.want != last.turn || checkedIn == last.turn {
			return waitStatusPause(ctx, delay)
		}

		// A replacement turn needs its own worker contact. Pin the check-in
		// to the turn that refused authorization, then let Client verify it.
		in := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second}
		var reply Reply
		err := next.client.callOnceShared(ctx, http.MethodPost, "/api/workers/checkin", in, &reply, last.turn)
		if retryTransient(err) || errors.Is(err, context.DeadlineExceeded) {
			return waitStatusPause(ctx, delay)
		}
		if err != nil {
			return err
		}
		checkedIn = last.turn
		t.Logf("control_refusal route=%s turn=%s status=%d code=%s reason=%q checked_in_turn=%s", last.path, last.want, last.status, last.Code, last.Reason, checkedIn)
		if firstCheckin == "" {
			firstCheckin = checkedIn
			// Reproduce the second turnover after a confirmed check-in.
			// The same endpoint now needs contact under a newer turn.
			turn, err := a.current(ctx)
			if err != nil {
				return err
			}
			if strconv.FormatInt(turn.number, 10) == checkedIn {
				if err := a.renew(ctx, turn, 0, false); err != nil && !errors.Is(err, errSharedTurn) {
					return err
				}
				proofLeaderContext(t, ctx, a, next, turn.number)
			}
		}
		return ctx.Err()
	}

	w := Worker{Client: c, Interval: 25 * time.Millisecond, launchCtx: ctx}
	launch := workerLaunchRequest{HostLaunch: HostLaunch{Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(j.Attempt), Machine: m.ID, Session: m.Session}}
	var result struct{ OK bool }
	if _, err := w.controlHandshake("/api/workers/launch", launch, &result); err != nil || !result.OK {
		t.Fatalf("launch did not authorize the original attempt: %v (last reply %+v, last check-in turn %q)", err, last, checkedIn)
	}
	if !staleRefused || firstCheckin == "" || checkedIn == firstCheckin || last.turn != checkedIn {
		t.Fatalf("launch did not reconcile under a newer turn: stale refusal=%t, first check-in=%q, last check-in=%q, launch turn=%q",
			staleRefused, firstCheckin, checkedIn, last.turn)
	}

	execution := Result{Machine: m.ID, Session: m.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}}
	result.OK = false
	if _, err := w.controlHandshake("/api/workers/started", execution, &result); err != nil || !result.OK {
		t.Fatalf("Started did not authorize the original attempt: %v (last reply %+v, last check-in turn %q)", err, last, checkedIn)
	}
	var got *Job
	err = next.client.RetryTransient(ctx, func(ctx context.Context, c Client) error {
		var err error
		got, err = c.GetJob(ctx, j.ID)
		return err
	}, nil)
	if err != nil || got.Attempt != j.Attempt || got.Session != j.Session || got.StartedAt == nil || got.State != "running" {
		t.Fatalf("successor did not start the original attempt: %v", err)
	}
}

// A coordinator row locked past the append deadline ends that turn. The
// worker's launch and Started handshakes keep the same attempt and session
// and complete under the next turn instead of reporting a start failure.
func TestSharedQueueMemberRetriesControlAfterPostgresTimeout(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	member := startProofMember(t, t.TempDir(), "only", "127.0.0.1:0", pg.dsn)
	turn := proofLeader(t, a, member, 0)
	m := machine("fixture-worker", "cpu", "fixture-host")
	job := proofSubmit(t, member.client, proofSpec("control-after-timeout"))
	j := proofAssignment(t, member.client, m, job.ID)

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	checkin := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second,
		Attempts: []AttemptReport{{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session}}}
	handshake := func(path string, in any) {
		t.Helper()
		refused := make(chan struct{}, 1)
		oldTurn := strconv.FormatInt(turn.number, 10)
		c := member.client
		c.HTTP = &http.Client{Timeout: 2 * time.Second, Transport: proofRoundTrip(func(req *http.Request) (*http.Response, error) {
			res, err := http.DefaultTransport.RoundTrip(req)
			// A renewal on the same locked row can retire the turn first. The
			// queue fence then closes the in-flight socket instead of replying.
			if req.URL.Path == path && req.Header.Get(sharedTurnHeader) == oldTurn &&
				(err != nil || res.StatusCode == http.StatusServiceUnavailable) {
				select {
				case refused <- struct{}{}:
				default:
				}
			}
			return res, err
		})}
		w := Worker{Client: c, Interval: 25 * time.Millisecond, launchCtx: ctx}
		tx, err := a.begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, _, err := lockedSharedTurn(ctx, tx); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			var reply struct{ OK bool }
			_, err := w.controlHandshake(path, in, &reply)
			if err == nil && !reply.OK {
				err = fmt.Errorf("no positive authorization")
			}
			done <- err
		}()
		// The authorized request times out on the locked row. Release it only
		// after the worker has seen that refusal.
		select {
		case <-refused:
		case err := <-done:
			t.Fatalf("%s ended while PostgreSQL held the coordinator row: %v", path, err)
		case <-ctx.Done():
			t.Fatalf("%s never reached the locked append", path)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		oldNumber := turn.number
		var reportedTurn int64
		var handshakeErr error
		// A real worker checks in independently of its pending launch or
		// start request. If a promotion is itself retired while recovering,
		// report the same attempt to the next ready turn as well.
		proofEventuallyContext(t, ctx, path+" recovery of the original attempt", func(ctx context.Context) bool {
			select {
			case handshakeErr = <-done:
				return true
			default:
			}
			current, err := a.current(ctx)
			if err != nil || !current.ready || current.number <= max(oldNumber, reportedTurn) {
				return false
			}
			var reply Reply
			if err := member.client.Call(ctx, http.MethodPost, "/api/workers/checkin", checkin, &reply); err == nil {
				reportedTurn = current.number
				turn = current
			}
			return false
		})
		if handshakeErr != nil || reportedTurn == 0 {
			t.Fatalf("%s did not reconcile after a PostgreSQL timeout: reported turn=%d err=%v", path, reportedTurn, handshakeErr)
		}
	}
	handshake("/api/workers/launch", workerLaunchRequest{HostLaunch: HostLaunch{Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(j.Attempt), Machine: m.ID, Session: m.Session}})
	handshake("/api/workers/started", Result{Machine: m.ID, Session: m.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}})
	got, err := member.client.GetJob(ctx, j.ID)
	if err != nil || got.Attempt != j.Attempt || got.StartedAt == nil || got.State != "running" {
		t.Fatalf("the next turn did not start the original attempt: %v %+v", err, got)
	}
}

func proofOpenSharedQueue(t *testing.T, a *sharedQueueAuthority, dir, name string, clock Clock) (*Queue, sharedQueueTurn) {
	t.Helper()
	return proofOpenSharedQueueAt(t, a, dir, name, filepath.Join(dir, "store"), clock)
}

// root is where this member mounts the shared file store.
func proofOpenSharedQueueAt(t *testing.T, a *sharedQueueAuthority, dir, name, root string, clock Clock) (*Queue, sharedQueueTurn) {
	t.Helper()
	return proofOpenSharedQueueRoots(t, a, dir, name, dir, root, false, clock)
}

// checkpoints and root are where this member mounts the shared checkpoint
// root and file store. With nas, jobs keep checkpoints under that root as
// installed members with a NAS do; otherwise in the file store.
func proofOpenSharedQueueRoots(t *testing.T, a *sharedQueueAuthority, dir, name, checkpoints, root string, nas bool, clock Clock, options ...QueueOption) (*Queue, sharedQueueTurn) {
	t.Helper()
	path := filepath.Join(dir, name, "queue.db")
	if err := PrepareStateRoots(filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	lock, err := lockQueueDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	replica, err := openQueueSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	m := &sharedQueueMember{authority: a, replica: replica, timeout: 5 * time.Second}
	if err := m.bindReplica(t.Context()); err != nil {
		t.Fatal(err)
	}
	turn, err := a.acquire(t.Context(), ID(), name, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.pull(t.Context(), turn); err != nil {
		t.Fatal(err)
	}
	writer := &sharedQueueWriter{authority: a, turn: turn, timeout: m.timeout, sequence: turn.head}
	q, err := openQueue(path, checkpoints, clock, writer, lock, append([]QueueOption{WithFileStore(root, 1<<30, !nas)}, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		writer.disabled.Store(true)
		_ = q.Close()
	})
	if err := q.ConfigureFileStore(root, 1<<30, !nas); err != nil {
		t.Fatal(err)
	}
	return q, turn
}

// A stale collector's move can land after a successor commits a reference to
// the same bytes. The move only hides them: a reader restores them, and the
// successor's pass purges unreferenced bytes and drops the duplicate entry.
func TestSharedQueuePostgresReclaimRestoresLateMove(t *testing.T) {
	t.Run("local-store", func(t *testing.T) {
		proofSharedQueueReclaimRestoresLateMove(t, t.TempDir())
	})
	t.Run("mounted-store", func(t *testing.T) {
		mount := os.Getenv("MYCE_TEST_SHARED_FILE_STORE_ROOT")
		if mount == "" {
			t.Skip("set MYCE_TEST_SHARED_FILE_STORE_ROOT to a disposable non-local mount")
		}
		if !filepath.IsAbs(mount) || modelRootLocalFilesystem(mount) {
			t.Fatal("MYCE_TEST_SHARED_FILE_STORE_ROOT must be an absolute non-local mount path")
		}
		store, err := os.MkdirTemp(mount, ".myce-takeover-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := os.RemoveAll(store); err != nil {
				t.Errorf("remove owned mounted-store fixture: %v", err)
			}
		})
		proofSharedQueueReclaimRestoresLateMove(t, store)
	})
}

func proofSharedQueueReclaimRestoresLateMove(t *testing.T, store string) {
	t.Helper()
	pg := startProofPostgres(t)
	a := pg.authority(t)
	dir := t.TempDir()
	ctx := t.Context()
	clock := proofClock()
	old, first := proofOpenSharedQueueAt(t, a, dir, "old", store, clock)
	if err := a.renew(ctx, first, time.Minute, true); err != nil {
		t.Fatal(err)
	}
	// Both uploads are past retention and publication grace.
	at := clock.Now().Add(-2 * DefaultFileRetention)
	write := func(content string) FileRef {
		body := []byte(content)
		ref := FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(body)), SizeBytes: int64(len(body))}
		if err := os.WriteFile(old.files.blob(ref), body, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(old.files.blob(ref), at, at); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	unreferenced, kept := write("unreferenced shared bytes"), write("shared custody fixture")
	if err := old.update(func() error {
		old.s.JobInputUploads = map[string]time.Time{unreferenced.SHA256: at, kept.SHA256: at}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	moving, land := make(chan struct{}), make(chan struct{})
	old.files.beforeTrash = func(entry string) {
		if strings.HasPrefix(filepath.Base(entry), kept.SHA256) {
			close(moving)
			<-land
		}
	}
	done := make(chan error, 1)
	go func() { done <- old.reclaimJobFilesContext(context.Background(), true) }()
	defer func() {
		select {
		case <-land:
		default:
			close(land)
		}
	}()
	select {
	case <-moving:
	case err := <-done:
		t.Fatalf("collector exited before moving eligible bytes: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("collector did not reach the move")
	}
	// The old turn ends while its move is stalled, and the successor commits
	// a reference to the bytes the move is about to hide.
	if err := a.renew(ctx, first, 0, false); err != nil {
		t.Fatal(err)
	}
	next, second := proofOpenSharedQueueAt(t, a, dir, "next", store, clock)
	if err := a.renew(ctx, second, time.Minute, true); err != nil {
		t.Fatal(err)
	}
	s := proofSpec("keeper")
	s.Files = FileManifest{"input": kept}
	if _, err := next.Submit(s); err != nil {
		t.Fatal(err)
	}
	close(land)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(next.files.blob(kept)); !os.IsNotExist(err) {
		t.Fatalf("the late move did not land: %v", err)
	}
	if err := next.files.verify(ctx, kept); err != nil {
		t.Fatalf("a reader did not restore the committed input: %v", err)
	}
	if err := next.reclaimJobFilesContext(ctx, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(next.files.blob(unreferenced)); !os.IsNotExist(err) {
		t.Fatalf("unreferenced bytes were not purged: %v", err)
	}
	if entries, err := (jobfiles.Store{Dir: next.files.root}).TrashEntries(); err != nil || len(entries) != 0 {
		t.Fatalf("trash entries remain: %v %v", entries, err)
	}
	if err := next.files.verify(ctx, kept); err != nil {
		t.Fatalf("the committed input lost its bytes: %v", err)
	}
}

// An acquisition or release can commit after its caller stopped waiting. The
// member then holds no writer for the turn it still owns. It must replace that
// turn with a new number at once instead of idling out the lease, and the new
// number must fence a writer left on the orphaned one.
func TestSharedQueueMemberReplacesItsOrphanedTurn(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(map[bool]string{false: "lost_acquire_reply", true: "lost_release_reply"}[ready], func(t *testing.T) {
			pg := startProofPostgres(t)
			a := pg.authority(t)
			dir := t.TempDir()
			m, err := OpenSharedQueueMember(t.Context(), SharedQueueMemberConfig{
				Postgres: pg.dsn, Database: filepath.Join(dir, "member", "queue.db"),
				FileStore: filepath.Join(dir, "files"), Checkpoints: filepath.Join(dir, "checkpoints"),
				Token: proofToken, Clock: proofClock(), Endpoint: "http://127.0.0.1:1",
				// Far longer than the test, so only replacement can promote.
				interval: 100 * time.Millisecond, lease: time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := m.Close(); err != nil {
					t.Errorf("close member: %v", err)
				}
			})
			orphan, err := a.acquire(t.Context(), m.owner, m.endpoint, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if ready {
				if err := a.renew(t.Context(), orphan, time.Hour, true); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); m.Run(ctx) }()
			t.Cleanup(func() {
				cancel()
				<-done
				m.turnWork.Wait()
			})
			var turn sharedQueueTurn
			proofEventually(t, "member replaces its orphaned turn", func() bool {
				turn, err = a.current(t.Context())
				return err == nil && turn.ready && turn.owner == m.owner && turn.number > orphan.number
			})
			if turn.number != orphan.number+1 {
				t.Fatalf("replacement turn = %d, want %d", turn.number, orphan.number+1)
			}
			stale := sharedQueueChange{sequence: turn.head + 1, handover: orphan.number, operation: ID(), payload: []byte("{}")}
			if _, err := a.append(t.Context(), orphan, stale); !errors.Is(err, errSharedTurn) {
				t.Fatalf("append under the orphaned turn = %v", err)
			}
			if _, err := a.acquire(t.Context(), "another-member", "http://127.0.0.1:2", time.Hour); !errors.Is(err, errSharedTurn) {
				t.Fatalf("another member took an unexpired turn: %v", err)
			}
		})
	}
}

// proofFrozenBundle submits a job with an inline lock, so the store holds one
// frozen environment bundle every startup verifies, and returns its digest.
func proofFrozenBundle(t *testing.T, c Client) string {
	t.Helper()
	files := map[string][]byte{"uv.lock": []byte("version = 1\n"), "pyproject.toml": []byte("[project]\nname = 'fixture'\n")}
	s := proofSpec("frozen-bundle")
	s.Environment = Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Platforms: []string{"cpu"}, Files: files}
	proofEventually(t, "initial file store", func() bool { return c.Call(t.Context(), http.MethodPost, "/api/jobs", s, nil) == nil })
	b, err := json.Marshal(files)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
