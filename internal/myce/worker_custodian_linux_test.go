package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const fixturePriorBootBirth = "d163a1ad-93ae-459f-925c-0e012c813aff:1234"

func savePriorBootCustodian(t *testing.T, s *workerStore, started bool) custodianSnapshot {
	t.Helper()
	id := ID()
	dir := custodianDir(s.dir)
	if err := PrepareStateRoots(dir); err != nil {
		t.Fatal(err)
	}
	req := custodianRequest{Protocol: custodianProtocol, ID: id, Machine: Machine{ID: s.state.Job.Machine}, State: s.state}
	v := custodianSnapshot{
		Protocol: custodianProtocol, ID: id, PID: os.Getpid(), Birth: fixturePriorBootBirth,
		Cgroup: "/mycelium-test/" + custodianUnit(id), Started: started, State: req.State,
	}
	if started {
		v.State.Identity = ID() // The launch uses its own physical execution ID.
		v.State.PID, v.State.Birth = os.Getpid(), fixturePriorBootBirth
		v.State.Groups = map[int]map[int]string{v.State.PID: {v.State.PID: v.State.Birth}}
		v.State.Cgroup = filepath.Join("/sys/fs/cgroup", v.Cgroup, "attempt-"+v.State.Identity)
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
	for _, stage := range []string{"preparing", "launch-between-snapshots", "started"} {
		t.Run(stage, func(t *testing.T) {
			q, clock := fixture(t)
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
			if stage == "started" {
				if err := q.Started(result(lost, false)); err != nil {
					t.Fatal(err)
				}
			}
			s, err := newAttemptStore(root, *lost)
			if err != nil {
				t.Fatal(err)
			}
			v := savePriorBootCustodian(t, s, stage != "preparing")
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
			_, stopped := startTestForegroundWorker(t, w)
			await(t, func() bool {
				if stopped() {
					t.Fatal("saved custodian prevented worker startup")
				}
				clock.Advance(5 * time.Millisecond)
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
		})
	}
}

func TestPriorBootCustodianRetainsUncertainCustody(t *testing.T) {
	for _, kind := range []string{"manager", "malformed-birth", "current-process", "missing-physical-receipt", "execution", "scope", "preparation", "external"} {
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
			case "external":
				v.State.Job.Spec.Run.Docker = true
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

// #1709: the CLI guard must recognize an exact custodian scope while keeping
// the ordinary worker-service allowlist closed to scopes and unrelated units.
func TestCustodianEntryScopeIdentity(t *testing.T) {
	id := "0123456789abcdef0123456789abcdef"
	base := "/user.slice/user-1000.slice/user@1000.service/myce-jobs.slice/" + custodianUnit(id)
	for _, suffix := range []string{"", "/worker"} {
		b := []byte("0::" + base + suffix + "\n")
		if got, err := custodianCgroup(b, id); err != nil || got != base {
			t.Fatalf("valid independent scope refused: %q %v", got, err)
		}
		if got := workerUnitFromCgroup(b); got != "" {
			t.Fatalf("scope widened worker allowlist: %s", got)
		}
	}
	for _, path := range []string{"/myce-worker.service", base + "/payload", "/" + custodianUnit("ffffffffffffffffffffffffffffffff")} {
		if _, err := custodianCgroup([]byte("0::"+path), id); err == nil {
			t.Fatal("unrelated cgroup accepted", path)
		}
	}
	if _, err := custodianCgroup([]byte("0::"+base), "../invalid"); err == nil {
		t.Fatal("invalid attempt identity accepted")
	}
}

// systemd-run can exec the helper and then exit on an entry-point refusal.
// Exercise the real launcher/wait path with a test-owned executable, without
// creating or changing any service manager objects.
func TestCustodianLauncherExitProducesRefusal(t *testing.T) {
	q, clock, host := fleetAtStartProbe(t)
	j := job(t, q, host.StartProbe)
	received := clock.Now()
	j.LaunchTimings = &LaunchTimings{AssignmentReceivedAt: received, ObservedAt: received, CurrentPhase: launchDispatch}
	var dbPath string
	if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&dbPath); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "systemd-run"), []byte("#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$MYCE_TEST_LAUNCH_ARGS\"\nexit 23\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	argsPath := filepath.Join(dir, "launcher-args")
	t.Setenv("MYCE_TEST_LAUNCH_ARGS", argsPath)
	s := &workerStore{dir: dir, stateName: "attempt.json", state: workerState{Job: j, Session: j.Session}}
	w := Worker{Clock: clock, Machine: Machine{ID: j.Machine}, ServiceConfig: &ServiceConfig{State: dir, Binary: "/unused", Config: "/unused", Slice: "mycetest0123456789abcdef0123456789abcdef.slice"}}
	p, err := w.startAssignedAttempt(t.Context(), s, *j)
	if err != nil {
		t.Fatal(err)
	}
	defer p.custodian.detach()
	select {
	case f := <-p.done:
		r := f.result
		if r.Error != errCustodianStartup.Error() || r.ReleasePending || r.ExecutionEvidence == nil || r.ExecutionEvidence.Main != executionNotStarted || r.ExecutionEvidence.Sidecars != executionNotStarted || r.ExecutionCause == nil || !r.ExecutionCause.PrelaunchRefused || r.ExecutionCause.LaunchRefusal != custodianStartupFailed {
			t.Fatalf("launcher exit lost startup refusal: %+v", f.result)
		}
		if r.LaunchTimings == nil || !r.LaunchTimings.AssignmentReceivedAt.Equal(received) ||
			r.LaunchTimings.CurrentPhase != "" || r.LaunchTimings.CommandStartAt != nil ||
			r.LaunchTimings.Phases[len(r.LaunchTimings.Phases)-1].Phase != launchCustodianSetup {
			t.Fatalf("launcher refusal lost the launch boundaries: %+v", r.LaunchTimings)
		}
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
		r.ReleaseOnly = true
		if err := q.Complete(r); err != nil {
			t.Fatal("release replay", err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("launcher exit was retained as uncertain startup")
	}
	args, err := os.ReadFile(argsPath)
	if err != nil || !strings.Contains(string(args), "--slice="+w.ServiceConfig.custodianSlice()+"\n") || strings.Contains(string(args), "--slice=myce-jobs.slice") {
		t.Fatalf("custodian escaped configured slice: %s %v", args, err)
	}
	fleetTick(t, q)
	if q.s.FleetUpgrade.State != "stopped" || host.Failure != "worker_start_probe_failed" || host.WorkerDone || q.s.FleetUpgrade.Hosts[1].Phase != "pending" {
		t.Fatalf("refused probe advanced rollout: %+v", q.fleetUpgradeStatus())
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dbPath, q.root, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got := job(t, reopened, j.ID)
	if got.State != "cancelled" || got.Losses != 0 || got.InfrastructureRetries != 0 || !got.ReleaseConfirmed || got.Ledger == nil || !got.Ledger.Complete || len(got.AttemptHistory) != 1 {
		t.Fatalf("probe lost release, history, or accounting: %+v", got)
	}
	a := got.AttemptHistory[0]
	if a.Attempt != j.Attempt || a.ExecutionCause == nil || a.ExecutionCause.LaunchRefusal != custodianStartupFailed || !a.ExecutionCause.PrelaunchRefused || a.ExecutionEvidence == nil || a.ExecutionEvidence.Main != executionNotStarted {
		t.Fatalf("reopened queue lost startup refusal: %+v", a)
	}
}
