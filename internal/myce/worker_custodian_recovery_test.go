package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const fixturePriorBoot = "d163a1ad-93ae-459f-925c-0e012c813aff"

func savePriorBootCustodian(t *testing.T, s *workerStore, started bool) custodianSnapshot {
	t.Helper()
	id := ID()
	dir := custodianDir(s.dir)
	if err := PrepareStateRoots(dir); err != nil {
		t.Fatal(err)
	}
	req := custodianRequest{Protocol: custodianProtocol, ID: id, Machine: Machine{ID: s.state.Job.Machine}, State: s.state}
	v := custodianSnapshot{
		Protocol: custodianProtocol, ID: id, PID: os.Getpid(), Birth: fixturePriorBoot + ":1234",
		Cgroup: "/mycelium-test/" + custodianUnit(id), Started: started, State: req.State,
	}
	if runtime.GOOS == "darwin" {
		v.Birth, v.Cgroup, v.BootID = "1:0", "", fixturePriorBoot
	}
	if started {
		v.State.Identity = ID() // The launch uses its own physical execution ID.
		v.State.PID, v.State.Birth = os.Getpid(), v.Birth
		v.State.Groups = map[int]map[int]string{v.State.PID: {v.State.PID: v.State.Birth}}
		if v.Cgroup != "" {
			v.State.Cgroup = filepath.Join("/sys/fs/cgroup", v.Cgroup, "attempt-"+v.State.Identity)
		}
	} else {
		v.State.InputWriterPending = true
	}
	saved := v.State
	if started {
		// The launch state stores the PID. The separate physical receipt
		// supplies the birth and groups that the helper adds to snapshots.
		receipt := workerState{Identity: saved.Identity, CustodyID: saved.Identity, PID: saved.PID, Groups: saved.Groups, Cgroup: saved.Cgroup}
		if err := saveWorkerJSON(s.dir, "attempt-"+saved.Identity+".json", receipt); err != nil {
			t.Fatal(err)
		}
		saved.Birth, saved.Groups = "", nil
	}
	if err := saveWorkerJSON(s.dir, custodianName(id, "state"), saved); err != nil {
		t.Fatal(err)
	}
	if err := saveWorkerJSON(dir, custodianName(id, "request"), req); err != nil {
		t.Fatal(err)
	}
	if err := saveWorkerJSON(dir, custodianName(id, "snapshot"), v); err != nil {
		t.Fatal(err)
	}
	s.state = v.State
	s.state.Custodian = id
	if err := s.save(); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestWorkerRecoversPriorBootCustodian(t *testing.T) {
	stages := []string{"preparing", "launch-between-snapshots", "started", "started-takeover", "started-takeover-damaged-root"}
	if runtime.GOOS == "darwin" {
		stages = append(stages, "started-before-boot-id") // Snapshot from a build without boot_id.
	}
	for _, stage := range stages {
		t.Run(stage, func(t *testing.T) {
			takeover := strings.HasPrefix(stage, "started-takeover")
			q, clock, _ := fleetFixture(t, "queue-test")
			w := recoveryWorker(t)
			w.Machine.HostID = "recovery-test-host"
			w.Client, w.Clock = retentionClient(t, q), clock
			w.custodianAbsent = func(context.Context, string) error { return nil }
			root, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			rootOpen := true
			defer func() {
				if rootOpen {
					root.close()
				}
			}()
			root.state.Session, root.state.Fresh = w.Machine.Session, false
			if err := root.save(); err != nil {
				t.Fatal(err)
			}
			spec := spec("experiment")
			spec.Resumable = false
			spec.Run.Command = []string{"echo", "replacement"}
			j := submit(t, q, spec)
			lost := check(t, q, w.Machine, nil).Job
			if lost == nil || lost.ID != j.ID {
				t.Fatal("expected an assigned attempt")
			}
			if strings.HasPrefix(stage, "started") {
				if err := q.Started(result(lost, false)); err != nil {
					t.Fatal(err)
				}
			}
			s, err := newAttemptStore(root, *lost)
			if err != nil {
				t.Fatal(err)
			}
			v := savePriorBootCustodian(t, s, stage != "preparing")
			if takeover {
				root.state.Attempts = []string{s.stateName}
				if err := root.save(); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "started-before-boot-id" {
				v.BootID = ""
				if err := saveWorkerJSON(custodianDir(s.dir), custodianName(v.ID, "snapshot"), v); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "launch-between-snapshots" {
				dir := custodianDir(s.dir)
				var req custodianRequest
				if err := readCustodianJSON(dir, custodianName(v.ID, "request"), &req); err != nil {
					t.Fatal(err)
				}
				v.Started, v.State = false, req.State
				if err := saveWorkerJSON(dir, custodianName(v.ID, "snapshot"), v); err != nil {
					t.Fatal(err)
				}
			}
			root.close()
			rootOpen = false
			clock.Advance(LossAfter + time.Second)
			// Contact from a second worker distinguishes an individual loss
			// from queue-wide network silence, which preserves assignments.
			check(t, q, observer(), nil)
			got := job(t, q, j.ID)
			status, err := q.HostMaintenanceStatus(hostID(&w.Machine))
			if got.State != "queued" || err != nil || len(status.PendingReleases) != 1 {
				t.Fatalf("expected a lost attempt with outstanding release, got %s", got.State)
			}
			w.Client.HTTP = &http.Client{Transport: fetchTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/workers/checkin" {
					body, err := r.GetBody()
					if err != nil {
						return nil, err
					}
					defer body.Close()
					var c Checkin
					if err := json.NewDecoder(body).Decode(&c); err != nil {
						return nil, err
					}
					for _, report := range c.Attempts {
						if report.ID == lost.ID && report.Attempt == lost.Attempt && report.Session == lost.Session {
							t.Error("the worker advertised the dead execution for adoption")
						}
					}
				}
				return http.DefaultTransport.RoundTrip(r)
			})}
			replacementPID := 201
			if takeover {
				q.fleetQueue.Proof = fleetTestProof(clock, "queue-old", 100, false)
				// Model the service manager at the fleet runtime boundary. The worker
				// still discovers and accepts the queue's actual takeover instruction.
				instructions := make(chan FleetUpdateInstruction, 1)
				fleet := &workerFleetRuntime{config: ServiceConfig{State: w.StateDir}, client: w.Client, clock: clock,
					collect: func(_ context.Context, _ ServiceConfig, session string) (*FleetRuntimeProof, error) {
						return fleetTestProof(clock, session, 200, false), nil
					},
					launch: func(_ context.Context, _ ServiceConfig, i FleetUpdateInstruction) error {
						instructions <- i
						return nil
					}}
				old := w
				old.fleet, old.ServiceConfig = fleet, &ServiceConfig{}
				old.custodianAbsent = func(context.Context, string) error { return errors.New("manager absence unconfirmed") }
				awaitHold := func(stopped func() bool, pid int) {
					await(t, func() bool {
						if stopped() {
							t.Fatal("unreconciled custody stopped the managed worker")
						}
						clock.Advance(5 * time.Millisecond)
						st, err := q.HostMaintenanceStatus(hostID(&w.Machine))
						if err != nil || len(st.Workers) != 1 {
							t.Fatalf("host status: %v", err)
						}
						m := st.Workers[0].Machine
						if !st.Workers[0].Fresh || m.Session != lost.Session || !m.Recovering ||
							m.AdmissionReason != startupCustodyHold || !fleetProofReady(m.Fleet) ||
							m.Fleet.PID != pid || m.Fleet.Adoption == nil {
							return false
						}
						if len(m.Fleet.Adoption.Attempts) != 0 || len(m.Fleet.HeldAttempts) != 1 ||
							!jobKey(*lost).matches(m.Fleet.HeldAttempts[0]) {
							t.Fatal("unreconciled custody must be reported only as held")
						}
						return true
					})
				}
				damaged := filepath.Join(root.dir, "operator-stop.json")
				if stage == "started-takeover-damaged-root" {
					damaged = filepath.Join(root.dir, "state.json")
				}
				if err := os.WriteFile(damaged, []byte("{"), 0600); err != nil {
					t.Fatal(err)
				}
				stopOld, stopped := startTestForegroundWorker(t, old)
				t.Cleanup(stopOld)
				awaitHold(stopped, 200)
				if _, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: hostID(&w.Machine)}); err != nil {
					t.Fatal(err)
				}
				var i FleetUpdateInstruction
				await(t, func() bool {
					clock.Advance(5 * time.Millisecond)
					select {
					case i = <-instructions:
						return true
					default:
						return false
					}
				})
				st, err := q.HostMaintenanceStatus(hostID(&w.Machine))
				if err != nil || len(st.PendingReleases) != 1 || st.Policy.Mode != "enabled" || job(t, q, j.ID).Attempt != lost.Attempt || i.Session != lost.Session {
					t.Fatalf("takeover did not preserve the held attempt: pending=%d policy=%s instruction session=%s, %v", len(st.PendingReleases), st.Policy.Mode, i.Session, err)
				}
				if err := q.AckFleetUpgrade(FleetUpgradeAck{Operation: i.Operation, Revision: i.Revision, Host: i.Host, Machine: i.Machine, Session: i.Session, Phase: "restarting"}); err != nil {
					t.Fatal(err)
				}
				stopOld()
				await(t, stopped)
				if err := readCustodianJSON(custodianDir(s.dir), custodianName(v.ID, "snapshot"), &v); err != nil || v.Finished {
					t.Fatalf("old runtime changed the unresolved snapshot: %v", err)
				}
				if data, err := os.ReadFile(damaged); err != nil || string(data) != "{" {
					t.Fatalf("old runtime changed the damaged spool record: %v", err)
				}
				// Restore the fixture metadata to isolate the replacement's
				// custodian reconciliation from the startup inventory failure.
				if stage == "started-takeover-damaged-root" {
					if err := root.save(); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Remove(damaged); err != nil {
					t.Fatal(err)
				}
				replacementFleet := func(pid int) *workerFleetRuntime {
					return &workerFleetRuntime{config: fleet.config, client: w.Client, clock: clock,
						collect: func(_ context.Context, _ ServiceConfig, session string) (*FleetRuntimeProof, error) {
							return fleetTestProof(clock, session, pid, true), nil
						}}
				}
				if stage == "started-takeover" {
					old.fleet = replacementFleet(replacementPID)
					stopHeld, stopped := startTestForegroundWorker(t, old)
					t.Cleanup(stopHeld)
					awaitHold(stopped, replacementPID)
					fleetTick(t, q)
					q.mu.Lock()
					handover, fenced := q.s.WorkerHandovers[w.Machine.ID]
					q.mu.Unlock()
					if !fenced || handover.Session != lost.Session || len(handover.Attempts) != 1 ||
						handover.Attempts[0].ID != lost.ID || handover.Attempts[0].Attempt != lost.Attempt {
						t.Fatal("the unreconciled replacement cleared exact handover custody")
					}
					stopHeld()
					await(t, stopped)
					replacementPID++
				}
				w.fleet = replacementFleet(replacementPID)
			}
			_, stopped := startTestForegroundWorker(t, w)
			await(t, func() bool {
				if stopped() {
					t.Fatal("saved custodian prevented worker startup")
				}
				if takeover {
					clock.Advance(100 * time.Millisecond) // Advance the rollout stability window.
				} else {
					clock.Advance(5 * time.Millisecond)
				}
				got := job(t, q, j.ID)
				return got.Attempt == lost.Attempt+1 && got.StartedAt != nil
			})
			r := result(lost, true)
			r.Error = ""
			if err := q.Complete(r); !errors.Is(err, ErrStale) {
				t.Fatalf("prior attempt's success crossed the execution fence: %v", err)
			}
			await(t, func() bool {
				clock.Advance(5 * time.Millisecond)
				got := job(t, q, j.ID)
				return got.Attempt == lost.Attempt+1 && got.State == "succeeded" && got.ReleaseConfirmed
			})
			st, err := q.HostMaintenanceStatus(hostID(&w.Machine))
			if err != nil || len(st.PendingReleases) != 0 || !st.Healthy {
				t.Fatalf("worker did not restore host custody: healthy=%t pending=%d, %v", st.Healthy, len(st.PendingReleases), err)
			}
			if takeover {
				m := st.Workers[0].Machine
				if m.Recovering || !fleetProofReady(m.Fleet) || m.Fleet.PID != replacementPID || m.Fleet.Version != "v1.0.1" {
					t.Fatalf("release was not followed by healthy replacement proof: %+v", m.Fleet)
				}
				q.mu.Lock()
				_, fenced := q.s.WorkerHandovers[w.Machine.ID]
				q.mu.Unlock()
				if fenced {
					t.Fatal("exact release left the handover fence in place")
				}
			}
		})
	}
}

func TestPriorBootCustodianRetainsUncertainCustody(t *testing.T) {
	kinds := []string{"manager", "malformed-birth", "current-process", "missing-physical-receipt", "execution", "scope", "preparation"}
	if runtime.GOOS == "darwin" {
		kinds = append(kinds, "missing-boot")
	}
	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			w := recoveryWorker(t)
			w.custodianAbsent = func(context.Context, string) error { return nil }
			j := Job{ID: ID(), Attempt: 1, Session: "saved", Machine: w.Machine.ID}
			s := &workerStore{dir: t.TempDir(), state: workerState{Job: &j, Session: j.Session, Identity: ID()}}
			v := savePriorBootCustodian(t, s, true)
			switch kind {
			case "manager":
				w.custodianAbsent = func(context.Context, string) error { return errors.New("scope still loaded") }
			case "malformed-birth":
				v.Birth = "not-a-boot:1234"
			case "missing-boot":
				v.BootID, v.Birth = "", fmt.Sprintf("%d:0", time.Now().Unix()) // Started in this boot.
			case "current-process":
				birth, err := processBirth(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				v.State.Groups[v.State.PID][v.State.PID] = birth
			case "missing-physical-receipt":
				if err := os.Remove(filepath.Join(s.dir, "attempt-"+v.State.Identity+".json")); err != nil {
					t.Fatal(err)
				}
			case "execution":
				v.State.Identity = ID()
			case "scope":
				v.State.Cgroup = "/sys/fs/cgroup/another-scope/attempt"
			case "preparation":
				v.State.Preparation = "preparation-outstanding.json"
			}
			dir := custodianDir(s.dir)
			name := custodianName(v.ID, "snapshot")
			if err := saveWorkerJSON(dir, name, v); err != nil {
				t.Fatal(err)
			}
			if p, err := w.recoverAttempt(s); p != nil || err == nil {
				t.Fatalf("uncertain custody released: %v", err)
			}
			if err := readCustodianJSON(dir, name, &v); err != nil || v.Finished {
				t.Fatalf("uncertain custody changed: %v", err)
			}
		})
	}
}
