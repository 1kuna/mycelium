package core

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/learn"
	"mycelium/v7/pour"
)

// rig is one queue under test. Tests drive it through the calls workers and
// consumers make.
type rig struct {
	contract.Queue
	*env
}

func liveRig(t *testing.T) *rig {
	t.Helper()
	e := newEnv(t)
	e.cfg.Variants, e.cfg.Register = environment.Variants, environment.Register
	return newRig(t, e)
}

func newRig(t *testing.T, e *env) *rig {
	t.Helper()
	e.cfg.Learn = learn.Build
	if e.cfg.Planner == e.planner { // the stand-in only suits tests of one queue
		e.cfg.Planner = pour.New()
	}
	r := &rig{env: e}
	r.restart(t)
	return r
}

func (r *rig) restart(t *testing.T) {
	t.Helper()
	must(t, r.env.q.Close())
	r.env.open()
	q := r.env.q
	// Plan only when the test says so, not whenever the scheduler gets to it.
	q.wg.Wait()
	q.mu.Lock()
	q.planning = true
	q.mu.Unlock()
	r.Queue = q
}

func (r *rig) plan(t *testing.T) {
	t.Helper()
	r.clock.Advance(time.Second)
	must(t, r.Tick(t.Context()))
}

// react lets the queue plan for what it was just told, if that asked for a
// plan.
func (r *rig) react(t *testing.T) {
	t.Helper()
	q := r.env.q
	q.mu.Lock()
	asked := q.dirty
	q.dirty = false
	q.mu.Unlock()
	if asked {
		must(t, q.planPass())
	}
}

func (r *rig) queue(t *testing.T, s contract.Spec) contract.Job {
	t.Helper()
	j, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: s})
	must(t, err)
	return j
}

func (r *rig) read(t *testing.T, id string) contract.Job {
	t.Helper()
	j, err := r.Job(t.Context(), id)
	must(t, err)
	return j
}

// station is one worker's side of the check-in exchange.
type station struct {
	r *rig
	contract.Checkin
}

func (r *rig) station(machine string) *station {
	c := workerReport()
	c.Machine, c.Session, c.Ledger = machine, machine+"-session", machine+"-ledger"
	return &station{r: r, Checkin: c}
}

func (s *station) report(t *testing.T, attempts ...contract.AttemptReport) contract.CheckinReply {
	t.Helper()
	s.Sample.Sequence++
	s.Sample.At = s.r.clock.Now()
	s.Attempts = attempts
	return s.send(t)
}

func (s *station) send(t *testing.T) contract.CheckinReply {
	t.Helper()
	reply, err := s.r.Queue.Checkin(t.Context(), s.Checkin)
	must(t, err)
	s.Inventory = nil
	return reply
}

// start reports once and requires exactly one start.
func (s *station) start(t *testing.T, attempts ...contract.AttemptReport) contract.AttemptRef {
	t.Helper()
	var refs []contract.AttemptRef
	for _, d := range s.report(t, attempts...).Directives {
		if d.Action == contract.ActStart {
			refs = append(refs, d.Ref)
		}
	}
	if len(refs) != 1 {
		view, err := s.r.View(t.Context())
		must(t, err)
		t.Fatalf("%d starts on %s, want one; plan reasons %+v", len(refs), s.Machine, view.Plan.Reasons)
	}
	return refs[0]
}

// idle reports once and requires that nothing starts.
func (s *station) idle(t *testing.T, attempts ...contract.AttemptReport) contract.CheckinReply {
	t.Helper()
	reply := s.report(t, attempts...)
	if d := find(reply, contract.ActStart); d != nil {
		t.Fatalf("%s was given work: %+v", s.Machine, d)
	}
	return reply
}

func (s *station) finish(t *testing.T, r contract.AttemptResult) {
	t.Helper()
	r.Machine, r.Session = s.Machine, s.Session
	if r.Success {
		r.Outcome = cmp.Or(r.Outcome, contract.OutcomeAccepted)
		if r.StartedAt == nil {
			at := s.r.clock.Now()
			r.StartedAt = &at
		}
	}
	must(t, s.r.Queue.Complete(t.Context(), r))
}

func workerReport() contract.Checkin {
	inv := inventory
	return contract.Checkin{
		Machine: "worker", Session: "first", Ledger: "ledger", LedgerComplete: true,
		Inventory: &inv, Sample: contract.Sample{At: t0, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}},
	}
}

func previewSpec(t *testing.T, view contract.View, s contract.Spec) environment.ResolveReport {
	t.Helper()
	b, err := json.Marshal(map[string]any{"spec": s})
	must(t, err)
	out, err := environment.Resolve(t.Context(), b, view)
	must(t, err)
	return out.(environment.ResolveReport)
}

func demandBundle(version int) contract.Extension {
	doc := fmt.Sprintf(`name: shared
version: '%d'
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      one: {lock_file: requirements.txt, python: '3.12'}
    execution: {main: {command: [run], environment: one}}
`, version)
	return contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(doc), "requirements.txt": []byte(fmt.Sprintf("# revision %d\n", version))}}
}

func isolatedStagingSpec(t *testing.T) contract.Spec {
	t.Helper()
	s := spec("fixture")
	s.Environment = contract.Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{}}
	for _, name := range []string{"pyproject.toml", "uv.lock"} {
		raw, err := os.ReadFile(filepath.Join("..", "env", "testdata", "uv-locks", "registry", name))
		must(t, err)
		s.Environment.Files[name] = raw
	}
	lock := string(s.Environment.Files["uv.lock"])
	lock = strings.Replace(lock, "size = 25901", "size = 178956970", 1)
	const root = "\n\n[[package]]\nname = \"environment-fixture\""
	const wheel = `wheels = [{ url = "https://example.org/docopt-0.6.2-py3-none-win_amd64.whl", hash = "sha256:49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491", size = 1431655765 }]`
	s.Environment.Files["uv.lock"] = []byte(strings.Replace(lock, root, "\n"+wheel+root, 1))
	return s
}

// Arm both queue implementations before the same decision. A disconnected
// wait might finish after the replacement is already listening.
func watchHints(t *testing.T, hints contract.CheckinHints, c contract.Checkin) func(int) {
	t.Helper()
	id := contract.WorkerSession{Machine: c.Machine, Session: c.Session}
	_, disconnected := hints.WatchCheckin(id)
	ready, stop := hints.WatchCheckin(id)
	disconnected()
	t.Cleanup(stop)
	id.Session += "-retired"
	stale, retire := hints.WatchCheckin(id)
	t.Cleanup(retire)
	return func(want int) {
		t.Helper()
		if len(ready) != want || len(stale) != 0 {
			t.Fatalf("%T check-in hints current=%d (want %d) retired=%d", hints, len(ready), want, len(stale))
		}
		if want == 1 {
			<-ready
		}
	}
}
