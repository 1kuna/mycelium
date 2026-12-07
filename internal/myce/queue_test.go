package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// HTTP observation samples time outside q.mu, including before lock acquisition.
// Queue fixtures therefore need the same synchronized clock as worker fixtures.
type fakeClock = workerFakeClock

// Explicit policies and historical spans used by regression fixtures. These
// are intentionally not production retention defaults.
const AttemptFilesGrace = 24 * time.Hour

const jobHistoryRetention = 7 * 24 * time.Hour
const submissionRetention = 30 * 24 * time.Hour

const testFileRetention = 7 * 24 * time.Hour
const testLogRetention = 7 * 24 * time.Hour

func fixture(t testing.TB) (*Queue, *fakeClock) {
	t.Helper()
	c := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	fakeCheckpointAvailability(t, q, true)
	q.fileRetention, q.logRetention = testFileRetention, testLogRetention
	// These fixtures exercise explicit historical operator minimums.
	q.lossTimeouts = [3]time.Duration{ProductionLossAfter, DeadlineLossAfter, LossAfter}
	return q, c
}

// Whole-state rollback comparisons include asynchronous diagnostic commits.
// Join those commits before taking a locked snapshot of the transaction state.
func marshalQueueState(t *testing.T, q *Queue) ([]byte, error) {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()
	return json.Marshal(q.s)
}

// Scheduling and recovery tests model availability without timing filesystem I/O.
func fakeCheckpointAvailability(t testing.TB, q *Queue, available bool) {
	t.Helper()
	// Evidence publication also calls the probe, outside q.mu. Join it before
	// replacing the callback; locking only the state write cannot protect it.
	// Join Open's pending observation before replacing its probe seam.
	await(t, func() bool {
		_, err := q.nasProbe.run(q.root, func() (bool, error) { return true, nil })
		return err == nil
	})
	q.checkpointProbe = func() bool { return available }
	q.mu.Lock()
	q.nasAvailable = available
	q.mu.Unlock()
}

func spec(priority string) Spec {
	s := Spec{Name: "job", Project: "test", Priority: priority, Resumable: true}
	s.Run.Command = []string{"echo", "done"}
	s.Needs.MemoryGB = 8
	s.Needs.Platform.Any = true
	if priority == "deadline" {
		d := time.Date(2026, 10, 9, 12, 0, 0, 0, time.UTC)
		s.Deadline = &d
	}
	return s
}
func submit(t testing.TB, q *Queue, s Spec) *Job {
	t.Helper()
	j, err := submitRetained(q, s)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// spec() is a resumable job without a checkpoint policy: work accepted before
// the MY-73 cutoff, which new submissions refuse. Seed such a spec as the
// queue holds retained work; every other spec is an ordinary submission.
func submitRetained(q *Queue, s Spec) (*Job, error) {
	legacy := s
	if _, err := legacy.FoldAdvanced(); err != nil || validateCheckpointPolicy(legacy) == nil {
		return q.Submit(s)
	}
	accepted := legacy
	accepted.Resumable, accepted.CheckpointPolicy = false, ""
	j, err := q.Submit(accepted)
	if err != nil {
		return j, err
	}
	err = q.update(func() error {
		stored := q.touchJob(j.ID)
		stored.Spec.Resumable, stored.Spec.CheckpointPolicy = legacy.Resumable, legacy.CheckpointPolicy
		stored.FileTransport = stored.FileTransport || legacy.localFirst()
		*j = cloneJob(stored)
		return nil
	})
	return j, err
}
func machine(id, gpu string, host ...string) Machine {
	var physicalHost string
	if len(host) > 0 {
		physicalHost = host[0]
	}
	return Machine{Capabilities: []string{"native_isolation_landlock"}, CPUIsolation: "select-none", HostID: physicalHost, ID: id, Session: "session-" + id, GPU: gpu, FreeMemoryGB: 8, HostMemoryMeasured: true, HostAvailableMemoryGB: 64, FreeHostMemoryGB: 64, CapabilityProfile: &CapabilityProfile{Version: 0, OS: "linux", Arch: "amd64", LogicalCPUs: 64, MemoryLayout: "separate", SystemMemoryBytes: 64 << 30, Accelerators: []AcceleratorProfile{{Type: gpu, MemoryBytes: 64 << 30}}}}
}
func check(t testing.TB, q *Queue, m Machine, r *Job) Reply {
	t.Helper()
	c := Checkin{Machine: m, period: time.Second} // Simulate the current worker timing header.
	if r != nil {
		c.Running = &Execution{ID: r.ID, Attempt: r.Attempt}
		c.Machine.FreeMemoryGB = max(0, m.FreeMemoryGB-r.Spec.Needs.MemoryGB)
	}
	v, err := q.Checkin(c)
	if err != nil {
		t.Fatal(err)
	}
	// Resolve checkpoints as a worker does against the queue's root, so tests
	// that hand the job to worker internals never write into the package
	// directory.
	// Job and Attempts may share one record; resolve each path once.
	resolve := func(j *Job) {
		if j != nil && j.Checkpoint != "" && !filepath.IsAbs(j.Checkpoint) {
			j.Checkpoint = filepath.Join(q.root, j.Checkpoint)
		}
	}
	resolve(v.Job)
	for i := range v.Attempts {
		resolve(v.Attempts[i].Job)
	}
	return v
}

func finish(t *testing.T, q *Queue, j *Job, success bool) {
	t.Helper()
	err := q.Complete(result(j, success))
	if err != nil {
		t.Fatal(err)
	}
}

// Synthetic acknowledgement of a delivered planned stop, distinct from an
// independently failing payload. Real adapters establish this through D5 facts.
func finishInterrupted(t *testing.T, q *Queue, j *Job) {
	t.Helper()
	r := result(j, false)
	r.Interrupted = true
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
}
// Snapshot is the writer's own unredacted document after maintenance, with
// every settled row, for tests that inspect queue state through status rows.
func (q *Queue) Snapshot() (Snapshot, error) {
	ctx := context.Background()
	var out Snapshot
	err := q.updateRequest(ctx, func() error {
		q.maintain()
		p := &publishedPlan{order: map[string]int{}}
		p.plan, _ = q.placementPlan()
		for i, start := range p.plan.Starts {
			p.order[start.Job] = i + 1
		}
		var err error
		out, err = q.statusDocument(ctx, statusSelection{private: true}, planRead{plan: p}, false)
		return err
	})
	if err != nil {
		return out, err
	}
	listed := make(map[string]bool, len(out.Jobs))
	for _, j := range out.Jobs {
		listed[j.ID] = true
	}
	err = scanJobRows(ctx, q.committedReader(), func(id string, _ []byte, j *Job) error {
		if !listed[id] {
			projectCommandStarted(j)
			j.Spec.Class = jobClass(j.Spec)
			out.Jobs = append(out.Jobs, j)
		}
		return nil
	})
	sort.SliceStable(out.Jobs, func(i, k int) bool { return statusBefore(out.Jobs[i], out.Jobs[k]) })
	if err == nil {
		out.Usage, err = readUsage(ctx, q.usageReader, out.Now)
	}
	return out, err
}

// statusDoc is the public status document o selects; nil is all of it.
func statusDoc(q *Queue, o *statusOptions) (Snapshot, error) {
	p, err := q.projectStatus(context.Background(), o, false)
	return p.doc, err
}

func result(j *Job, success bool) Result {
	return Result{Machine: j.Machine, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Success: success, Error: "test error"}
}
func job(t *testing.T, q *Queue, id string) *Job {
	t.Helper()
	s, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range s.Jobs {
		if j.ID == id {
			return j
		}
	}
	settled := storedTestJob(t, q, id) // Snapshot lists resident jobs.
	return &settled
}

// Inspect raw stored state without Snapshot's maintenance/projections. Async
// admission evidence can update a live job after its submitting call returns.
func storedTestJob(t testing.TB, q *Queue, id string) Job {
	t.Helper()
	q.mu.RLock()
	defer q.mu.RUnlock()
	j := q.retainedJob(id) // A settled job's committed row.
	if j == nil {
		t.Fatalf("missing stored job %q", id)
	}
	return cloneJob(j)
}

// testJob is a job as the caller's transaction or the last commit left it:
// resident from memory, settled from its committed row.
func testJob(q *Queue, id string) *Job {
	if j := q.s.Jobs[id]; j != nil {
		return j
	}
	_, j, _ := readCommittedJob(q.committedReader(), id)
	return j
}

func requireState(t *testing.T, q *Queue, id, state string) {
	t.Helper()
	if j := job(t, q, id); j.State != state {
		t.Fatalf("state=%s want=%s: %s", j.State, state, j.Reason)
	}
}

func TestMakingRoom(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, waiting   string
		resumable, stop bool
	}{{"production stops experiment", "production", true, true}, {"deadline stops experiment", "deadline", true, true}, {"production stops nonresumable", "production", false, true}, {"deadline preserves nonresumable", "deadline", false, false}, {"experiment cannot stop peer", "experiment", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			s := spec("experiment")
			s.Resumable = tc.resumable
			submit(t, q, s)
			m := machine("one", "fake")
			running := check(t, q, m, nil).Job
			submit(t, q, spec(tc.waiting))
			reply := check(t, q, m, running)
			if reply.Stop != tc.stop {
				t.Fatalf("stop=%v want=%v", reply.Stop, tc.stop)
			}
			grace := 10.0
			if tc.stop && reply.GraceSeconds != grace {
				t.Fatalf("grace=%v", reply.GraceSeconds)
			}
		})
	}
	t.Run("production stops deadline", func(t *testing.T) {
		q, _ := fixture(t)
		submit(t, q, spec("deadline"))
		m := machine("one", "fake")
		r := check(t, q, m, nil).Job
		submit(t, q, spec("production"))
		if !check(t, q, m, r).Stop {
			t.Fatal("production must stop resumable deadline")
		}
	})
	t.Run("no preempt when reclaimed memory insufficient", func(t *testing.T) {
		q, _ := fixture(t)
		submit(t, q, spec("experiment"))
		m := machine("one", "fake")
		r := check(t, q, m, nil).Job
		s := spec("production")
		s.Needs.MinDeviceMemoryGB = 9
		submit(t, q, s)
		if check(t, q, m, r).Stop {
			t.Fatal("machine cannot fit even after stopping")
		}
	})
	t.Run("only one victim per waiting job", func(t *testing.T) {
		q, _ := fixture(t)
		submit(t, q, spec("experiment"))
		a := machine("one", "fake")
		r := check(t, q, a, nil).Job
		submit(t, q, spec("experiment"))
		b := machine("two", "fake")
		r2 := check(t, q, b, nil).Job
		submit(t, q, spec("production"))
		check(t, q, a, r)
		check(t, q, b, r2)
		s, _ := q.Snapshot()
		n := 0
		for _, j := range s.Jobs {
			if j.State == "stopping" {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("stopped %d jobs", n)
		}
	})
}
func TestSuddenLossAndLateReturn(t *testing.T) {
	t.Parallel()
	for _, resumable := range []bool{true, false} {
		t.Run("resumable="+stringBool(resumable), func(t *testing.T) {
			q, c := fixture(t)
			s := spec("experiment")
			s.Resumable = resumable
			submit(t, q, s)
			a := machine("one", "fake")
			old := check(t, q, a, nil).Job
			c.Advance(59 * time.Second)
			requireState(t, q, old.ID, "running")
			c.Advance(time.Second)
			check(t, q, observer(), nil)
			requireState(t, q, old.ID, "queued")
			snap, _ := q.Snapshot()
			for _, lost := range snap.Machines {
				if lost.ID == a.ID && !lost.Gone {
					t.Fatal("lost inventory not cleared")
				}
			}
			next := check(t, q, machine("two", "fake"), nil).Job
			if next.Attempt != 2 || next.Checkpoint != old.Checkpoint {
				t.Fatal("retry lost checkpoint or attempt")
			}
			reply := check(t, q, a, old)
			if !reply.Stop || !reply.Kill {
				t.Fatal("returning stale copy must be killed")
			}
			oldKey := releaseKey(HostRelease{Job: old.ID, Machine: old.Machine, Session: old.Session, Attempt: old.Attempt})
			if release, ok := q.s.HostReleases[oldKey]; !ok || release.CPUCores != 1 {
				t.Fatal("loss did not retain the old attempt's default core")
			}
			if err := q.Complete(result(old, true)); !errors.Is(err, ErrStale) {
				t.Fatalf("old completion accepted: %v", err)
			}
			if _, ok := q.s.HostReleases[oldKey]; ok {
				t.Fatal("rejected result did not settle its exact release")
			}
			current := job(t, q, next.ID)
			if current.State != "running" || current.Attempt != next.Attempt || current.Machine != next.Machine || current.Session != next.Session || current.ReleaseConfirmed {
				t.Fatal("old completion changed replacement attempt", current)
			}
			if err := q.Complete(result(old, true)); !errors.Is(err, ErrStale) {
				t.Fatalf("repeated old completion accepted: %v", err)
			}
			if err := q.AppendLog(LogChunk{Result: result(old, true), Text: "late"}); !errors.Is(err, ErrStale) {
				t.Fatal("old logs accepted")
			}
			finish(t, q, next, true)
		})
	}
}
func stringBool(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

// compactStatusFinding reads the public status endpoint as a consumer would.
func compactStatusFinding(t *testing.T, q *Queue, path, id string) *JobFinding {
	t.Helper()
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Authorization", "Bearer secret")
	API{Queue: q, Token: "secret"}.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("status %s: %d", path, w.Code)
	}
	if path == "/api/status" {
		// The default compact view: the finding is its own field and its own
		// unclipped text line, not a tail cut off the reason.
		var view CompactStatus
		if err := json.Unmarshal(w.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		for _, j := range view.Jobs {
			if j.ID == id {
				if j.Finding != nil && (strings.Contains(j.Reason, "finding (") || !slices.Contains(view.Lines(true), "  "+j.Finding.Text())) {
					t.Fatalf("compact finding duplicated or clipped: %q %q", j.Reason, view.Lines(true))
				}
				return j.Finding
			}
		}
		t.Fatalf("compact status omitted job %s", id)
	}
	var snap Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatalf("status %s: %v", path, err)
	}
	for _, j := range snap.Jobs {
		if j.ID == id {
			return j.Finding
		}
	}
	t.Fatalf("status %s omitted job %s", path, id)
	return nil
}

func TestThreeAttempts(t *testing.T) {
	t.Parallel()
	q, c := fixture(t)
	s := spec("experiment")
	s.Resumable = false
	j := submit(t, q, s)
	m := machine("one", "fake")
	for i := 1; i <= 3; i++ {
		r := check(t, q, m, nil).Job
		if r == nil || r.Attempt != i {
			t.Fatalf("attempt %d: %+v", i, r)
		}
		advanceReportingPeer(t, q, c, observer(), LossAfter)
		if err := q.Tick(); err != nil {
			t.Fatal(err)
		}
		// Reusing the same worker requires cleanup of its exact lost copy.
		released := result(r, false)
		released.ReleaseOnly = true
		if err := q.Complete(released); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			// The owner sees a Mycelium-side requeue, not a command failure.
			if public, _, err := q.jobSnapshotRead(j.ID); err != nil || public.Finding == nil || public.Finding.Code != "infrastructure_retry" {
				t.Fatalf("requeue finding: %+v %v", public, err)
			}
			if f := compactStatusFinding(t, q, "/api/status", j.ID); f == nil || f.Code != "infrastructure_retry" {
				t.Fatalf("default compact status lost the requeue finding: %+v", f)
			}
		}
	}
	requireState(t, q, j.ID, "failed")
	if !strings.Contains(job(t, q, j.ID).Reason, "3 infrastructure losses") {
		t.Fatal("missing plain failure reason")
	}
	public, _, err := q.jobSnapshotRead(j.ID)
	if err != nil || public.Finding == nil || public.Finding.Owner != "mycelium" || !strings.Contains(public.Finding.What, "3 attempts") {
		t.Fatalf("exhaustion finding: %+v %v", public, err)
	}
	if f := compactStatusFinding(t, q, "/api/status?jobs=recent", j.ID); f == nil || *f != *public.Finding {
		t.Fatalf("recent compact status lost the failure finding: %+v", f)
	}
	waited, err := q.waitIndex().wait(t.Context(), WaitRequest{IDs: []string{j.ID}})
	if err != nil || len(waited.Jobs) != 1 || waited.Jobs[0].Finding == nil || *waited.Jobs[0].Finding != *public.Finding {
		t.Fatalf("wait finding differs from job GET: %+v %v", waited, err)
	}
	if check(t, q, m, nil).Job != nil {
		t.Fatal("fourth attempt assigned")
	}
}
func TestPersistenceAndAssignmentRedelivery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	clock := &fakeClock{now: time.Date(2026, 10, 8, 0, 0, 0, 0, time.UTC)}
	q, err := Open(path, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	fakeCheckpointAvailability(t, q, true)
	j := submit(t, q, spec("experiment"))
	m := machine("one", "fake")
	// A slow checkpoint probe can temporarily withhold either assignment response.
	assignment := func() *Job {
		var assigned *Job
		await(t, func() bool {
			assigned = check(t, q, m, nil).Job
			return assigned != nil
		})
		return assigned
	}
	r := assignment()
	if r.ID != j.ID || r.Attempt != 1 {
		t.Fatalf("assignment %+v want job %s attempt 1", r, j.ID)
	}
	if retry := assignment(); retry.ID != r.ID || retry.Attempt != 1 {
		t.Fatal("assignment response lost")
	}
	if err := q.AppendLog(LogChunk{Result: result(r, true), Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	q.Close()
	q, err = Open(path, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	fakeCheckpointAvailability(t, q, true)
	requireState(t, q, j.ID, "running")
	if reply := check(t, q, m, r); reply.Stop {
		t.Fatal("queue restart lost running job")
	}
	logs, err := q.Logs(j.ID, 0)
	if err != nil || len(logs) != 1 || logs[0].Text != "hello" {
		t.Fatalf("logs %+v %v", logs, err)
	}
	finish(t, q, r, true)
	requireState(t, q, j.ID, "succeeded")
}
func TestValidationAndYAML(t *testing.T) {
	for _, p := range []string{"[cuda]", "any", "{required: [xpu]}", "{preferred: [metal]}", "{any: true}"} {
		s := projectSpec("test", false)
		data := "name: demo\nproject: test\npriority: experiment\nrun:\n  command: [echo, hello]\nneeds:\n  memory_gb: 8\n  platform: " + p + "\nenvironment: torch-cuda\n"
		if err := yaml.Unmarshal([]byte(data), &s); err != nil {
			t.Fatal(err)
		}
		if err := s.Validate(); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
	}
	for _, change := range []func(*Spec){func(s *Spec) { s.Needs.MemoryGB = -1 }, func(s *Spec) { s.Priority = "unknown" }, func(s *Spec) { s.Priority = "deadline"; s.Deadline = nil }, func(s *Spec) { s.Needs.Platform = Platform{} }, func(s *Spec) { s.Needs.Platform = Platform{Required: []string{"unknown"}} }, func(s *Spec) { s.Needs.Platform.Required = []string{"cuda"} }, func(s *Spec) { s.Environment = Environment{Name: "a", LockFile: "b"} }, func(s *Spec) { s.Run.Command = nil }} {
		s := projectSpec("test", false)
		change(&s)
		if s.Validate() == nil {
			t.Fatal("invalid job accepted")
		}
	}
}

func observer() Machine {
	m := machine("observer", "metal")
	// Report contact without taking work. An undersized accelerator can
	// still take a first attempt when the requested size is only a hint.
	m.FreeMemoryGB, m.HostAvailableMemoryGB, m.FreeHostMemoryGB = 0, 0, 0
	return m
}
