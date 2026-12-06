package myce

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestFleetCloseRestoresAdmission(t *testing.T) {
	for _, custody := range []string{"adopted", "released", "operator drain", "owned drain", "pending rebase", "excluded with pending rebase"} {
		t.Run(custody, func(t *testing.T) {
			q, c, workers := fleetFixture(t, "queue", "worker", "other")
			m, other := workers[0], workers[1]
			incumbent := fleetCloseTestRelease(t, q, m.Fleet.Version, ReleaseSlotIdentity{SHA256: m.Fleet.SHA256, Size: 123}, nil)
			if _, err := q.ChangeHostMaintenance(other.HostID, HostMaintenanceRequest{Action: "drain", Reason: "operator work"}); err != nil {
				t.Fatal(err)
			}
			otherPolicy := q.s.HostMaintenance[other.HostID]
			var run *Job
			if custody == "adopted" || custody == "released" || custody == "excluded with pending rebase" {
				run = fleetRun(t, q, m, spec("experiment"))
				q.s.Machines[m.ID].Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
			}
			upgrade, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: m.HostID})
			if err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			i := fleetInstructionFor(t, q)
			if err := q.AckFleetUpgrade(FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}); err != nil {
				t.Fatal(err)
			}
			m = cloneMachine(q.s.Machines[m.ID])
			m.Devices = m3Machine().Devices[:1]
			m.Fleet = fleetTestProof(c, m.Session, 777, false)
			m.Fleet.InstalledSlot = &ReleaseSlotIdentity{SHA256: m.Fleet.SHA256, Size: 123, Version: m.Fleet.Version}
			recovery := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol}
			if run != nil {
				m.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
				recovery.Attempts = []AttemptReport{{Execution: runExecution(run), Session: run.Session, Started: true}}
			} else {
				recovery.Machine.Session = "restored-session"
				m.Fleet.Session = recovery.Machine.Session
				recovery.Fresh, recovery.PreviousSession = true, m.Session
			}
			if _, err := q.Checkin(recovery); err != nil {
				t.Fatal(err)
			}
			fleetTick(t, q)
			h := q.fleetActiveHost()
			if q.s.FleetUpgrade.State != "stopped" || h.Phase != "worker_health" || h.Failure != "worker_running_hash_mismatch" {
				t.Fatalf("did not reproduce stopped upgrade: %+v", q.fleetUpgradeStatus())
			}
			s := fleetStartProbeSpec(m.ID)
			s.Name, s.Class = "new CPU job", "test"
			queued := submit(t, q, s)
			c.Advance(time.Second)
			recovery.Machine.Fleet.ObservedAt = c.Now()
			if reply, err := q.Checkin(recovery); err != nil || fleetCloseOffer(reply, queued.ID) != nil || job(t, q, queued.ID).Attempt != 0 {
				t.Fatalf("stopped upgrade permitted admission: %+v %v", reply, err)
			}
			if run != nil && q.machineCapacityReason(q.s.Machines[m.ID]) != "worker update in progress; running attempts continue" {
				t.Fatal("stopped takeover did not retain its admission fence")
			}
			if custody == "released" {
				finish(t, q, run, true)
				if !job(t, q, run.ID).ReleaseConfirmed {
					t.Fatal("original attempt did not release")
				}
				recovery.Attempts, recovery.Machine.Fleet.Adoption = nil, nil
			}
			if custody == "operator drain" {
				if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain", Reason: "operator work"}); err != nil {
					t.Fatal(err)
				}
			}
			policy := q.s.HostMaintenance[m.HostID]
			failure := h.FleetHostStatus
			server := httptest.NewServer(API{Queue: q, Token: "fixture"}.Handler())
			defer server.Close()
			client := Client{URL: server.URL, Token: "fixture"}
			worker := &fleetCloseWorker{Host: m.HostID, Machine: m.ID, PID: m.Fleet.PID, Slot: *m.Fleet.InstalledSlot}
			closeOperation := func(operation string, signed []byte, out *FleetUpgradeStatus) error {
				return client.Call(context.Background(), "POST", fleetClosePath, FleetCloseRequest{Operation: operation, SignedRelease: signed, Worker: worker}, out)
			}
			if custody == "adopted" {
				assertRefusal := func(operation string, signed []byte, code string) {
					t.Helper()
					var rejection *HTTPError
					if err := closeOperation(operation, signed, nil); !errors.As(err, &rejection) || rejection.Code != code {
						t.Errorf("close should return %s, got %v", code, err)
					}
					if q.s.FleetUpgrade.State != "stopped" || !q.fleetTakeoverFence(m.HostID) {
						t.Fatal("refused close lifted the fence")
					}
				}
				assertRefusal("another-operation", incumbent, "fleet_close_stale")
				assertRefusal(upgrade.Operation, []byte("unsigned"), "fleet_close_signature_refused")
				assertRefusal(upgrade.Operation, q.s.EnrollmentRelease.SignedRelease, "fleet_close_release_mismatch")
				c.Advance(fleetRuntimeFreshFor)
				assertRefusal(upgrade.Operation, incumbent, "fleet_close_runtime_unproven")
				recovery.Machine.Fleet.ObservedAt = c.Now()
				recovery.Machine.Fleet.InstalledSlot.Size++
				recovery.Machine.Fleet.Adoption.Attempts[0].Attempt++
				if _, err := q.Checkin(recovery); err != nil {
					t.Fatal(err)
				}
				assertRefusal(upgrade.Operation, incumbent, "fleet_close_release_mismatch")
				recovery.Machine.Fleet.InstalledSlot.Size--
				if _, err := q.Checkin(recovery); err != nil {
					t.Fatal(err)
				}
				assertRefusal(upgrade.Operation, incumbent, "fleet_close_custody_unproven")
				recovery.Machine.Fleet.Adoption.Attempts[0] = runExecution(run)
			}
			if _, err := q.Checkin(recovery); err != nil {
				t.Fatal(err)
			}
			if custody == "adopted" {
				worker = nil
				var rejection *HTTPError
				if err := closeOperation(upgrade.Operation, incumbent, nil); !errors.As(err, &rejection) || rejection.Code != "fleet_close_helper_unproven" {
					t.Fatalf("fresh runtime alone must not prove update helper quiescence: %v", err)
				}
				worker = &fleetCloseWorker{Host: m.HostID, Machine: m.ID, PID: m.Fleet.PID, Slot: *m.Fleet.InstalledSlot}
			}
			var rebase *hostMemoryRebase
			var exclusion ComponentExclusion
			readCompact := func() string {
				t.Helper()
				var status CompactStatus
				if err := client.Call(context.Background(), "GET", "/api/status", nil, &status); err != nil {
					t.Fatal(err)
				}
				return strings.Join(status.FleetUpgrade, "\n")
			}
			if custody == "excluded with pending rebase" {
				zero := uint64(0)
				if exclusion, err = q.ChangeComponentExclusion(ComponentExclusionRequest{Action: "add", Selector: "host=" + m.HostID, IfRevision: &zero, SetBy: "operator"}); err != nil {
					t.Fatal(err)
				}
				if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "drain", Reason: "operator work"}); err != nil {
					t.Fatal(err)
				}
				policy = q.s.HostMaintenance[m.HostID]
			}
			if custody == "pending rebase" {
				if !h.Owned || policy.Mode != "drained" || policy.DrainOwner != upgrade.Operation {
					t.Fatalf("expected the stopped upgrade to own the drain: %+v", policy)
				}
			}
			if custody == "pending rebase" || exclusion.Active {
				if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "rebase-memory"}); err != nil {
					t.Fatal(err)
				}
				rebase = q.s.ExternalMemory[m.HostID].Rebase
			}
			if exclusion.Active {
				if got := readCompact(); !strings.Contains(got, "state=stopped") || !strings.Contains(got, "rerun myce fleet upgrade") {
					t.Fatalf("expected to warm the status cache with stopped guidance: %s", got)
				}
			}
			var closed FleetUpgradeStatus
			if err := closeOperation(upgrade.Operation, incumbent, &closed); err != nil {
				t.Fatal(err)
			}
			if closed.Operation != upgrade.Operation || closed.State != "closed" || q.fleetTakeoverFence(m.HostID) ||
				slices.ContainsFunc(q.s.FleetUpgrade.Hosts, func(h *fleetUpgradeHost) bool { return h.Host == m.HostID && h.Takeover }) {
				t.Fatalf("operation was not closed: %+v", closed)
			}
			if !slices.ContainsFunc(closed.Hosts, func(got FleetHostStatus) bool {
				return got.Host == failure.Host && got.Phase == failure.Phase && got.Failure == failure.Failure && got.FailureCode == failure.FailureCode && got.ProgressAt.Equal(failure.ProgressAt)
			}) {
				t.Fatalf("close lost the failure record: %+v", closed)
			}
			if got := q.s.HostMaintenance[other.HostID]; !reflect.DeepEqual(got, otherPolicy) {
				t.Fatal("close changed unrelated maintenance")
			}
			if rebase != nil {
				if got := q.s.ExternalMemory[m.HostID].Rebase; !reflect.DeepEqual(got, rebase) {
					t.Fatalf("close changed the pending memory rebase: %+v", got)
				}
				if got := q.s.HostMaintenance[m.HostID]; got.Mode != "drained" || got.DrainOwner == upgrade.Operation {
					t.Fatalf("close must release upgrade ownership and retain the rebase drain: %+v", got)
				}
			}
			for _, status := range closed.Hosts {
				if strings.Contains(status.Wait, "rerun myce fleet upgrade") {
					t.Fatalf("closed operation still asks for an upgrade: %+v", status)
				}
				if status.Host == m.HostID && ((custody == "operator drain" && !strings.Contains(status.Wait, "operator")) ||
					(exclusion.Active && !strings.Contains(status.Wait, "exclusion:"+exclusion.Selector)) ||
					(rebase != nil && !strings.Contains(status.Wait, "operator: memory rebase"))) {
					t.Errorf("close did not name the remaining holds: %+v", status)
				}
			}
			if exclusion.Active {
				if got := readCompact(); !strings.Contains(got, "state=closed") || strings.Contains(got, "rerun myce fleet upgrade") ||
					!strings.Contains(got, "exclusion:"+exclusion.Selector) || !strings.Contains(got, "operator: memory rebase") {
					t.Errorf("warmed fleet status must immediately report closure and both holds: %s", got)
				}
				c.Advance(time.Second)
				var snapshot Snapshot
				if err := client.Call(context.Background(), "GET", "/api/status?view=snapshot", nil, &snapshot); err != nil {
					t.Fatal(err)
				}
				if snapshot.FleetUpgrade == nil || !slices.ContainsFunc(snapshot.FleetUpgrade.Hosts, func(h FleetHostStatus) bool {
					return h.Host == m.HostID && strings.Contains(h.Wait, "exclusion:"+exclusion.Selector) && strings.Contains(h.Wait, "operator: memory rebase")
				}) {
					t.Errorf("fresh snapshot must report both holds: %+v", snapshot.FleetUpgrade)
				}
				host, err := q.currentHostStatus(t.Context(), m.HostID)
				if h := host.Hold; err != nil || h == nil || h.Scope != m.HostID || !strings.Contains(h.Reason, "component exclusion "+exclusion.Selector) ||
					!strings.Contains(h.Reason, "operator: memory rebase") || !strings.Contains(h.Clears, "after the rebase") ||
					!strings.HasPrefix(h.Next, "operator: remove the exclusion") {
					t.Errorf("host maintenance hold must report both causes: %+v %v", host.Hold, err)
				}
				if got := q.s.HostMaintenance[m.HostID]; !reflect.DeepEqual(got, policy) {
					t.Fatalf("close changed the operator's drain: %+v", got)
				}
				if _, err := q.ChangeComponentExclusion(ComponentExclusionRequest{Action: "remove", Selector: exclusion.Selector, IfRevision: &exclusion.Revision, SetBy: "operator"}); err != nil {
					t.Fatal(err)
				}
				if got := q.s.HostMaintenance[m.HostID]; !reflect.DeepEqual(got, policy) || q.s.ExternalMemory[m.HostID].Rebase == nil {
					t.Fatalf("removing the exclusion must retain the operator's drain and rebase: %+v", got)
				}
			}
			c.Advance(time.Nanosecond)
			reply, err := q.Checkin(recovery)
			if err != nil {
				t.Fatal(err)
			}
			offer := fleetCloseOffer(reply, queued.ID)
			switch custody {
			case "operator drain":
				if got := q.s.HostMaintenance[m.HostID]; !reflect.DeepEqual(got, policy) || offer != nil {
					t.Fatal("close bypassed operator maintenance")
				}
			case "pending rebase", "excluded with pending rebase":
				if offer != nil {
					t.Fatal("close bypassed the memory rebase drain")
				}
			default:
				if offer == nil {
					t.Fatalf("CPU job was not offered after close: %s", job(t, q, queued.ID).Reason)
				}
				if err := q.AuthorizeLaunch(HostLaunch{Machine: offer.Machine, Session: offer.Session, Kind: "batch", Key: offer.ID, Attempt: strconv.Itoa(offer.Attempt)}); err != nil {
					t.Fatal(err)
				}
				if err := q.Started(result(offer, true)); err != nil {
					t.Fatal(err)
				}
				if started := job(t, q, queued.ID); started.StartedAt == nil || started.Attempt != 1 {
					t.Fatalf("CPU job did not start after close: %+v", started)
				}
			}
			if run != nil && custody != "released" {
				if got := job(t, q, run.ID); got.State != "running" || got.Machine != run.Machine || got.Session != run.Session || got.Attempt != run.Attempt || got.Losses != 0 || got.StopAt != nil {
					t.Fatalf("close disturbed the running attempt: %+v", got)
				}
			}
		})
	}
}

func TestFleetCloseWaitsForAuthorizedHelper(t *testing.T) {
	q, clock, workers := fleetFixture(t, "queue", "worker")
	m := workers[0]
	const oldBytes, newBytes = "incumbent release", "approved replacement"
	slot := ReleaseSlotIdentity{SHA256: fleetBytesHash([]byte(oldBytes)), Size: int64(len(oldBytes))}
	m.Fleet.SHA256, m.Fleet.InstalledSlot = slot.SHA256, &slot
	incumbent := fleetCloseTestRelease(t, q, m.Fleet.Version, slot, []byte(newBytes))
	run := fleetRun(t, q, m, spec("experiment"))
	m.Devices = m3Machine().Devices[:1]
	m.Fleet.Adoption = &WorkerAdoptionProof{Protocol: custodianProtocol, Attempts: []Execution{runExecution(run)}}
	report := Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
		Attempts: []AttemptReport{{Execution: runExecution(run), Session: run.Session, Started: true}}}
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	upgrade, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: m.HostID})
	if err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	i := fleetInstructionFor(t, q)
	dir := t.TempDir()
	state := filepath.Join(dir, "state")
	if err := PrepareStateRoots(state); err != nil {
		t.Fatal(err)
	}
	c := ServiceConfig{Role: "worker", HostID: m.HostID, Name: m.ID, State: state,
		Config: filepath.Join(dir, "config.json"), Binary: filepath.Join(dir, "myce"), Service: filepath.Join(dir, "myce-worker.service"),
		Detection: Detection{OS: "linux", Arch: "amd64"}}
	cfg, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string][]byte{c.Config: cfg, c.Binary: []byte(oldBytes), c.Service: []byte("fixture unit"), filepath.Join(c.State, "fleet-publisher.pub"): i.PublisherKey} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := fleetInstallReceipt{Instruction: i, ConfigSHA256: fleetBytesHash(cfg), BeforePID: m.Fleet.PID,
		BeforeSHA256: slot.SHA256, BeforeVersion: m.Fleet.Version, Phase: "prepared"}
	if err := writeFleetReceipt(c, r); err != nil {
		t.Fatal(err)
	}
	a, err := fleetArtifact(c, i)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	authorized, deliver := make(chan int, 1), make(chan struct{})
	api := (API{Queue: q, Token: "fixture"}).Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/fleet/artifact":
			_, _ = io.WriteString(w, newBytes)
		case fleetAuthorizePath:
			held := httptest.NewRecorder()
			api.ServeHTTP(held, req)
			authorized <- held.Code
			select {
			case <-deliver:
			case <-ctx.Done():
				return
			}
			w.WriteHeader(held.Code)
			_, _ = held.Body.WriteTo(w)
		default:
			api.ServeHTTP(w, req)
		}
	}))
	defer func() { cancel(); server.Close() }()
	client := Client{URL: server.URL, Token: "fixture", HTTP: server.Client()}
	pid := m.Fleet.PID
	pendingRestart := false
	d := fleetInstallDeps{
		client: func(ServiceConfig) (Client, error) { return client, nil },
		versionCommand: func(context.Context, string) ([]byte, []byte, error) {
			m := i.Release.Manifest
			b, err := json.Marshal(VersionInfo{Version: m.Version, OS: a.OS, Arch: a.Arch, StartGate: m.StartGate, AttemptProtocol: m.AttemptProtocol})
			return b, nil, err
		},
		command: func(_ context.Context, name string, args ...string) ([]byte, error) {
			switch {
			case name == "systemctl" && args[1] == "list-jobs":
				if pendingRestart {
					return []byte("1 myce-worker.service restart waiting"), nil
				}
				return nil, nil
			case name == "systemctl" && args[1] == "show":
				return fmt.Appendf(nil, "ActiveState=active\nSubState=running\nMainPID=%d\nNRestarts=0\nResult=success\n", pid), nil
			default:
				return nil, errors.New("unexpected service manager command")
			}
		},
	}
	unlock, err := commandLock(c.State, fleetUpdateLockFile, false)
	if err != nil {
		t.Fatal(err)
	}
	swapped := make(chan error, 1)
	go func() {
		err := swapFleetBinary(ctx, c, client, &r, a, d, log.Default())
		unlock()
		swapped <- err
	}()
	select {
	case code := <-authorized:
		if code != http.StatusOK {
			t.Fatalf("final authorization was not granted: HTTP %d", code)
		}
	case err := <-swapped:
		t.Fatalf("helper exited before final authorization: %v", err)
	case <-ctx.Done():
		t.Fatal("final authorization did not arrive")
	}
	lastResort := true
	if _, err := q.ChangeHostMaintenance(m.HostID, HostMaintenanceRequest{Action: "placement", LastResort: &lastResort}); err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	if h := q.fleetActiveHost(); q.s.FleetUpgrade.State != "stopped" || h.Phase != "worker_update" || h.Failure != "maintenance_changed" {
		t.Fatalf("did not reproduce stop after authorization: %+v", q.fleetUpgradeStatus())
	}
	spec := fleetStartProbeSpec(m.ID)
	spec.Class = "test"
	next := submit(t, q, spec)
	clock.Advance(time.Second)
	m.Fleet.ObservedAt = clock.Now()
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	closeOnWorker := func() (*FleetUpgradeStatus, error) {
		return closeFleetUpgradeOnWorker(ctx, c.Config, upgrade.Operation, incumbent, d)
	}
	assertStillFenced := func() {
		t.Helper()
		reply, err := q.Checkin(report)
		if err != nil || fleetCloseOffer(reply, next.ID) != nil || job(t, q, next.ID).Attempt != 0 || !q.fleetTakeoverFence(m.HostID) {
			t.Fatalf("admission opened before helper was settled: %+v %v", reply, err)
		}
	}
	var refusal *HTTPError
	if err := client.Call(ctx, "POST", fleetClosePath, FleetCloseRequest{Operation: upgrade.Operation, SignedRelease: incumbent}, &FleetUpgradeStatus{}); !errors.As(err, &refusal) || refusal.Code != "fleet_close_helper_unproven" {
		t.Fatalf("queue accepted close without local evidence: %v", err)
	}
	if _, err := closeOnWorker(); err == nil || !strings.Contains(err.Error(), "update lock") {
		t.Fatalf("close did not wait for the authorized helper: %v", err)
	}
	assertStillFenced()
	close(deliver)
	if err := <-swapped; err != nil {
		t.Fatal(err)
	}
	if bytes, err := os.ReadFile(c.Binary); err != nil || string(bytes) != newBytes {
		t.Fatalf("test did not publish the authorized target: %q %v", bytes, err)
	}
	if _, err := closeOnWorker(); !errors.As(err, &refusal) || refusal.Code != "fleet_close_helper_unproven" {
		t.Fatalf("successful publication should invalidate the incumbent slot proof: %v", err)
	}
	if err := os.WriteFile(c.Binary, []byte(oldBytes), 0600); err != nil {
		t.Fatal(err)
	}
	pendingRestart = true
	if _, err := closeOnWorker(); err == nil || !strings.Contains(err.Error(), "pending service-manager job") {
		t.Fatalf("close accepted an outstanding manager job: %v", err)
	}
	pendingRestart = false
	for _, phase := range []string{"restarting", "failed"} {
		r.Phase, r.Failure = phase, "fleet_restart_failed"
		if err := writeFleetReceipt(c, r); err != nil {
			t.Fatal(err)
		}
		if _, err := closeOnWorker(); err == nil || !strings.Contains(err.Error(), "recorded worker restart") {
			t.Fatalf("close accepted unresolved restart intent in %s: %v", phase, err)
		}
	}
	assertStillFenced()
	// Restoring the service may rewrite settings while retaining its identity.
	if err := os.WriteFile(c.Config, append(cfg, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	pid++
	clock.Advance(time.Second)
	m.Fleet.PID, m.Fleet.ObservedAt = pid, clock.Now()
	if _, err := q.Checkin(report); err != nil {
		t.Fatal(err)
	}
	closed, err := closeOnWorker()
	if err != nil || closed.State != "closed" {
		t.Fatalf("recovered worker could not close: %+v %v", closed, err)
	}
	if _, err := fleetAuthorize(ctx, client, i, func(context.Context, time.Duration) error {
		return errors.New("no stale authorization retry in fixture")
	}); err == nil {
		t.Fatal("closed operation still authorized the old helper")
	}
	clock.Advance(time.Nanosecond)
	reply, err := q.Checkin(report)
	offer := fleetCloseOffer(reply, next.ID)
	if err != nil || offer == nil {
		t.Fatalf("close did not restore CPU admission: %s %v", job(t, q, next.ID).Reason, err)
	}
	if err := q.AuthorizeLaunch(HostLaunch{Machine: offer.Machine, Session: offer.Session, Kind: "batch", Key: offer.ID, Attempt: strconv.Itoa(offer.Attempt)}); err != nil {
		t.Fatal(err)
	}
	if err := q.Started(result(offer, true)); err != nil {
		t.Fatal(err)
	}
	original := job(t, q, run.ID)
	if original.State != "running" || runExecution(original) != runExecution(run) || original.Session != run.Session || original.StopAt != nil {
		t.Fatalf("close disturbed the running attempt: %+v", original)
	}
}

func fleetCloseOffer(reply Reply, jobID string) *Job {
	for _, directive := range reply.Attempts {
		if directive.Job != nil && directive.Job.ID == jobID {
			return directive.Job
		}
	}
	return nil
}

func fleetCloseTestRelease(t *testing.T, q *Queue, version string, slot ReleaseSlotIdentity, target []byte) []byte {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	sign := func(m ReleaseManifest) []byte {
		data, _ := json.Marshal(m)
		envelope, _ := json.Marshal(SignedRelease{Manifest: data, Signature: ed25519.Sign(key, data)})
		return envelope
	}
	approved := cloneFleetRelease(*q.s.EnrollmentRelease)
	if target != nil {
		approved.Manifest.Version = "v1.0.2"
		for i := range approved.Manifest.Artifacts {
			approved.Manifest.Artifacts[i].SHA256 = fleetBytesHash(target)
			approved.Manifest.Artifacts[i].Size = int64(len(target))
		}
	}
	if err := q.ConfigureEnrollmentRelease(sign(approved.Manifest), pub, approved.Origin); err != nil {
		t.Fatal(err)
	}
	approved.Manifest.Version = version
	for i := range approved.Manifest.Artifacts {
		approved.Manifest.Artifacts[i].SHA256 = slot.SHA256
		approved.Manifest.Artifacts[i].Size = slot.Size
	}
	return sign(approved.Manifest)
}
