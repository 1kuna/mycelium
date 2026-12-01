package installation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestInstallRestoresAfterManagerFailure(t *testing.T) {
	dir := t.TempDir()
	service := Service{OS: "linux", Role: "worker", Binary: filepath.Join(dir, "myce"),
		Config: filepath.Join(dir, "config.json"), Unit: filepath.Join(dir, "myce-worker.service")}
	plan, err := PlanInstall(InstallRequest{Service: service, Binary: []byte("candidate"), Config: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(service.Binary, []byte("previous"), 0700); err != nil {
		t.Fatal(err)
	}
	manager := &faultManager{active: true, failActivation: true}
	state := filepath.Join(dir, "receipts")
	if err := Apply(t.Context(), state, plan, manager); !errors.Is(err, errActivation) {
		t.Fatal("activation did not fail", err)
	}
	got, err := os.ReadFile(service.Binary)
	if err != nil || string(got) != "previous" || !manager.active || !manager.fenced {
		t.Fatal("previous installation did not recover", err)
	}
	for _, path := range []string{service.Config, service.Unit, filepath.Join(state, transactionFile)} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed transaction retained %s", filepath.Base(path))
		}
	}
}

var errActivation = errors.New("manager activation response lost")

type faultManager struct {
	active, fenced, failActivation bool
}

func (*faultManager) CanReplace(context.Context, Service, ServiceState) error { return nil }
func (m *faultManager) Observe(context.Context, Service) (ServiceState, error) {
	return ServiceState{Registration: "enabled", Active: m.active}, nil
}
func (m *faultManager) Activate(context.Context, Service, ServiceState) error {
	m.active = true
	if m.failActivation {
		return errActivation
	}
	return nil
}
func (m *faultManager) FenceRestore(context.Context, Service, ServiceState) error {
	m.fenced, m.active = true, false
	return nil
}
func (m *faultManager) Restore(_ context.Context, _ Service, old ServiceState) error {
	m.active = old.Active
	return nil
}

func TestLostDrainResponseRecoversExactOwner(t *testing.T) {
	queue := &fixtureDrain{status: DrainStatus{Mode: "enabled", CanDrain: true}, loseResponse: true}
	installer := DrainRecovery{State: filepath.Join(t.TempDir(), "state"), Host: "fixture-host", Name: "fixture-worker", Queue: queue}
	if _, err := installer.Start(t.Context(), "fixture-owner"); !errors.Is(err, errActivation) {
		t.Fatal("lost response was not exercised", err)
	}
	owned, err := installer.Recover(t.Context())
	if err != nil || owned.Owner != "fixture-owner" || queue.mutations != 1 {
		t.Fatal("cannot adopt exact committed request", owned, err)
	}
	replacement := owned
	replacement.Updated = replacement.Updated.Add(time.Second)
	if err := installer.Finish(t.Context(), replacement); err == nil || queue.mutations != 1 {
		t.Fatal("replacement revision granted resume", err)
	}
	if err := installer.Finish(t.Context(), owned); err != nil || queue.status.Mode != "enabled" || queue.mutations != 2 {
		t.Fatal("owned request did not resume", err)
	}
}

type fixtureDrain struct {
	status       DrainStatus
	mutations    int
	loseResponse bool
}

func (q *fixtureDrain) Observe(context.Context, string) (DrainStatus, error) {
	return q.status, nil
}
func (q *fixtureDrain) Drain(_ context.Context, _ string, before DrainStatus, owner string) (DrainStatus, error) {
	if before != q.status {
		return DrainStatus{}, errors.New("stale drain")
	}
	q.mutations++
	q.status = DrainStatus{Mode: "drained", Owner: owner, Updated: time.Unix(1, 0), Quiescent: true}
	if q.loseResponse {
		return DrainStatus{}, errActivation
	}
	return q.status, nil
}
func (q *fixtureDrain) Resume(_ context.Context, _ string, owned DrainStatus) error {
	if owned != q.status {
		return errors.New("stale resume")
	}
	q.status = DrainStatus{Mode: "enabled"}
	q.mutations++
	return nil
}

func TestManagedHandoverRecordsRestartBeforeActing(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "worker")
	old, candidate := []byte("old worker"), []byte("verified candidate")
	if err := os.WriteFile(path, old, 0700); err != nil {
		t.Fatal(err)
	}
	record := HandoverRecord{Operation: "fixture", Host: "fixture-host", Machine: "fixture-worker", Revision: 1, Session: "running-worker", Phase: "prepared",
		Config: sha256.Sum256([]byte("settings")), Before: sha256.Sum256(old), Candidate: sha256.Sum256(candidate), Process: 17}
	host := &fixtureHandover{path: path, record: record}
	if err := ApplyHandover(t.Context(), filepath.Join(root, "state"), path, candidate, host); !errors.Is(err, errActivation) {
		t.Fatal("restart response loss was not exercised", err)
	}
	image, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(image, candidate) || host.approvals != 2 || host.restarts != 1 {
		t.Fatal("handover did not preserve approved installation", err)
	}
	if err := ApplyHandover(t.Context(), filepath.Join(root, "state"), path, candidate, host); !errors.Is(err, ErrHandoverPending) || host.restarts != 1 {
		t.Fatal("restart was repeated after a lost response", err)
	}
}

type fixtureHandover struct {
	path                string
	record              HandoverRecord
	approvals, restarts int
}

func (m *fixtureHandover) Load() (HandoverRecord, error) { return m.record, nil }

func (m *fixtureHandover) Observe(context.Context) (InstalledWorker, error) {
	data, err := os.ReadFile(m.path)
	return InstalledWorker{Config: m.record.Config, Binary: sha256.Sum256(data), Process: m.record.Process}, err
}
func (m *fixtureHandover) Authorize(_ context.Context, record HandoverRecord) error {
	if record != m.record {
		return errors.New("stale handover")
	}
	m.approvals++
	return nil
}
func (m *fixtureHandover) Save(record HandoverRecord) error {
	m.record = record
	return nil
}
func (m *fixtureHandover) Restart(context.Context) error {
	if m.record.Phase != "restarting" {
		return errors.New("restart intent not persisted")
	}
	m.restarts++
	return errActivation
}

func TestInstallerCommandsDoNotInheritFleetToken(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "fixture-token")
	out, err := LocalCommand(t.Context(), "/bin/sh", "-c", "printf %s \"${MYCE_TOKEN-unset}\"")
	if err != nil || strings.TrimSpace(string(out)) != "unset" {
		t.Fatal("installer command inherited its caller's token", err)
	}
}

func TestQueueSettingsDoNotActivateService(t *testing.T) {
	dir := t.TempDir()
	s := Service{OS: "linux", Role: "queue", Binary: filepath.Join(dir, "myce"),
		Config: filepath.Join(dir, "config.json"), Unit: filepath.Join(dir, "myce-queue.service")}
	if err := os.WriteFile(s.Binary, []byte("installed"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.Config, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanInstall(InstallRequest{Service: s, Config: []byte("{\"version\":1}"), SettingsOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	// This manager returns an error on any activation.
	if err := Apply(t.Context(), filepath.Join(dir, "locks"), plan, &faultManager{active: true, failActivation: true}); err != nil {
		t.Fatal("settings update tried to activate the queue", err)
	}
	data, err := os.ReadFile(s.Binary)
	if err != nil || string(data) != "installed" {
		t.Fatal("settings update changed the installed executable", err)
	}
}

func TestEnrollmentRestoresBeforeResuming(t *testing.T) {
	dir := t.TempDir()
	s := Service{OS: "linux", Role: "worker", Binary: filepath.Join(dir, "myce"),
		Config: filepath.Join(dir, "config.json"), Unit: filepath.Join(dir, "myce-worker.service")}
	if err := os.WriteFile(s.Binary, []byte("installed"), 0700); err != nil {
		t.Fatal(err)
	}
	plan, err := PlanInstall(InstallRequest{Service: s, Binary: []byte("candidate"), Config: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	queue := &fixtureDrain{status: DrainStatus{Mode: "enabled", CanDrain: true}}
	state := filepath.Join(dir, "state")
	readinessFailure := errors.New("candidate session failed")
	enroll := Enrollment{State: state, Plan: plan, Manager: &faultManager{active: true},
		Drain: &DrainRecovery{State: state, Host: "fixture-host", Name: "fixture-worker", Queue: queue},
		Owner: "fixture-owner", Ready: func(context.Context) error { return readinessFailure },
		PreviousReady: func(context.Context) error {
			data, err := os.ReadFile(s.Binary)
			if err != nil || string(data) != "installed" || queue.status.Mode != "drained" {
				return errors.New("previous release must verify before reopening admission")
			}
			return nil
		},
	}
	if err := enroll.Apply(t.Context()); !errors.Is(err, readinessFailure) || queue.status.Mode != "enabled" || queue.mutations != 2 {
		t.Fatal("enrollment did not restore the previous release and its owned drain", err)
	}
}

func TestInstallKeepsOnePreviousGeneration(t *testing.T) {
	dir := t.TempDir()
	service := Service{OS: "linux", Role: "worker", Binary: filepath.Join(dir, "myce"),
		Config: filepath.Join(dir, "config.json"), Unit: filepath.Join(dir, "myce-worker.service")}
	manager := &faultManager{}
	for _, version := range []string{"first", "second", "third"} {
		plan, err := PlanInstall(InstallRequest{Service: service, Binary: []byte(version), Config: []byte("{}")})
		if err != nil {
			t.Fatal(err)
		}
		if err := Apply(t.Context(), filepath.Join(dir, "state"), plan, manager); err != nil {
			t.Fatal(err)
		}
	}
	backups, err := filepath.Glob(filepath.Join(dir, ".Trash", "*-myce"))
	if err != nil || len(backups) != 1 {
		t.Fatal("previous binary retention differs", err)
	}
	data, err := os.ReadFile(backups[0])
	if err != nil || string(data) != "second" {
		t.Fatal("previous binary was lost", err)
	}
}

func TestRecoveredEnrollmentCommitsOnlyActivatedGeneration(t *testing.T) {
	dir := t.TempDir()
	service := Service{OS: "linux", Role: "worker", Binary: filepath.Join(dir, "myce"),
		Config: filepath.Join(dir, "config.json"), Unit: filepath.Join(dir, "myce-worker.service")}
	plan, err := PlanInstall(InstallRequest{Service: service, Binary: []byte("candidate"), Config: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "state")
	applied, err := Begin(t.Context(), state, plan, &faultManager{})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(service.Config, 0644); err != nil {
		t.Fatal(err)
	}
	if err := CommitRecoveredLocked(state, service); err == nil {
		t.Fatal("accepted an altered generation")
	}
	if err := os.Chmod(service.Config, 0600); err != nil {
		t.Fatal(err)
	}
	// The original owner was interrupted after activation and before commit.
	applied.release()
	unlock, err := lockFile(filepath.Join(state, "fleet-update.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if err := CommitRecoveredLocked(state, service); err != nil {
		t.Fatal(err)
	}
	if pending, err := Pending(state); pending || err != nil {
		t.Fatal("ready install still has a rollback journal", err)
	}
}
