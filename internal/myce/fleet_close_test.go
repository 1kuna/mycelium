package myce

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestFleetCloseRestoresAdmission(t *testing.T) {
	for _, custody := range []string{"adopted", "released", "operator drain", "owned drain"} {
		t.Run(custody, func(t *testing.T) {
			q, c, workers := fleetFixture(t, "queue", "worker", "other")
			m, other := workers[0], workers[1]
			incumbent := fleetCloseTestRelease(t, q, m.Fleet.Version, m.Fleet.SHA256)
			if _, err := q.ChangeHostMaintenance(other.HostID, HostMaintenanceRequest{Action: "drain", Reason: "operator work"}); err != nil {
				t.Fatal(err)
			}
			otherPolicy := q.s.HostMaintenance[other.HostID]
			var run *Job
			if custody == "adopted" || custody == "released" {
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
			closeOperation := func(operation string, signed []byte, out *FleetUpgradeStatus) error {
				return client.Call(context.Background(), "POST", "/api/fleet/upgrade/close", map[string]any{"operation": operation, "signed_release": signed}, out)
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
			c.Advance(time.Nanosecond)
			reply, err := q.Checkin(recovery)
			if err != nil {
				t.Fatal(err)
			}
			offer := fleetCloseOffer(reply, queued.ID)
			if custody == "operator drain" {
				if got := q.s.HostMaintenance[m.HostID]; !reflect.DeepEqual(got, policy) || offer != nil {
					t.Fatal("close bypassed operator maintenance")
				}
			} else {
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

func fleetCloseOffer(reply Reply, jobID string) *Job {
	for _, directive := range reply.Attempts {
		if directive.Job != nil && directive.Job.ID == jobID {
			return directive.Job
		}
	}
	return nil
}

func fleetCloseTestRelease(t *testing.T, q *Queue, version, hash string) []byte {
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
	if err := q.ConfigureEnrollmentRelease(sign(approved.Manifest), pub, approved.Origin); err != nil {
		t.Fatal(err)
	}
	approved.Manifest.Version = version
	for i := range approved.Manifest.Artifacts {
		approved.Manifest.Artifacts[i].SHA256 = hash
	}
	return sign(approved.Manifest)
}
