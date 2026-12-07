package scenario

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Backend exposes the runtime's test seam. Close owns only fixture teardown.
type Backend struct {
	Handler http.Handler
	Tick    func() error
	Close   func() error
}

type Clock struct {
	mu  sync.RWMutex
	now time.Time
}

func (c *Clock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type Open func(root string, clock *Clock) (Backend, error)

// suite runs on one backend.
type suite struct {
	open Open
}

type method struct {
	name string
	run  func(*testing.T)
}

// Run checks the same consumer and worker HTTP journeys against any backend.
func Run(t *testing.T, open Open) {
	s := suite{open: open}
	for _, method := range []method{
		{"Submit", s.submit}, {"RunAnywhere", s.runAnywhere}, {"Wait", s.wait},
		{"Results", s.results}, {"Cancel", s.cancel}, {"Leave", s.leave},
		{"Production", s.production}, {"SaveAndMove", s.saveAndMove},
		{"Pipeline", s.pipeline}, {"Restart", s.restart},
		{"Placement", s.placement}, {"Waits", s.waits}, {"Memory", s.memory},
		{"Files", s.files}, {"Idle", s.idle}, {"RankOrder", s.rankOrder}, {"RankPaths", s.rankPaths}, {"RankBypass", s.rankBypass},
		{"Admission", s.admission}, {"Custody", s.custody},
	} {
		t.Run(method.name, method.run)
	}
}

// RunPlacement checks the placement, memory and custody promises the planner
// rewrite keeps (plan item 4). Exclusive runs only here until the swap: main
// refuses whole-host exclusivity.
func RunPlacement(t *testing.T, open Open) {
	s := suite{open: open}
	for _, m := range []method{{"Admission", s.admission}, {"Custody", s.custody}, {"Exclusive", s.exclusive},
		{"RunAnywhere", s.runAnywhere}, {"Memory", s.memory}, {"Production", s.production}, {"Placement", s.placement}, {"Waits", s.waits},
		{"RankOrder", s.rankOrder}, {"RankPaths", s.rankPaths}, {"RankBypass", s.rankBypass}} {
		t.Run(m.name, m.run)
	}
}

const (
	localFilesProtocol    = "checkpoint-local-files-v1"
	saveAndExitCapability = "checkpoint_save_and_exit_v1"
	keyedAttemptProtocol  = "keyed-attempt-v1"
	workerSleepPath       = "/api/workers/sleep"
	generationMarker      = "generation.json"
	generationAccepted    = "accepted"
)

func generationDirectory(n int64) string { return "generation-" + strconv.FormatInt(n, 10) }

// scenarioFleet drives the consumer API and the current worker wire protocol.
// A worker double reports custody and uploads bytes; scheduling, wait, file
// verification, checkpoint acceptance and results all belong to the real queue.
type scenarioFleet struct {
	root    string
	t       *testing.T
	ctx     context.Context
	client  Client
	workers map[fleetRole]Machine
	advance func(time.Duration)
	restart func()
	now     func() time.Time
	labels  map[string]string // job ID to a readable name, for failures
}

type fleetRole string

const (
	cpuNode    fleetRole = "cpu"
	peerCPU    fleetRole = "peer-cpu"
	smallGPU   fleetRole = "small-accelerator"
	largeGPU   fleetRole = "large-accelerator"
	largeCUDA  fleetRole = "large-cuda"
	unifiedGPU fleetRole = "unified-accelerator"
	peerGPU    fleetRole = "peer-accelerator"
)

func (suite suite) newScenarioFleet(t *testing.T, roles ...fleetRole) *scenarioFleet {
	t.Helper()
	root := t.TempDir()
	clock := &Clock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	open := func() (Backend, *httptest.Server) {
		t.Helper()
		backend, err := suite.open(root, clock)
		if err != nil {
			t.Fatal(err)
		}
		return backend, httptest.NewServer(backend.Handler)
	}
	backend, server := open()
	closeQueue := func() {
		server.Close()
		if err := backend.Close(); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(closeQueue)
	// Requests end with the test. A hung route fails under go test's own
	// timeout rather than a wall-clock deadline a loaded host can trip.
	f := &scenarioFleet{
		root: root, t: t, ctx: t.Context(), client: Client{URL: server.URL, HTTP: server.Client(), Token: Token},
		workers: make(map[fleetRole]Machine), now: clock.Now,
		advance: func(d time.Duration) {
			t.Helper()
			clock.Advance(d)
			if err := backend.Tick(); err != nil {
				t.Fatal(err)
			}
		},
	}
	f.restart = func() {
		closeQueue()
		backend, server = open()
		f.client.URL, f.client.HTTP = server.URL, server.Client()
	}
	for _, role := range roles {
		f.join(role)
	}
	return f
}

func (f *scenarioFleet) join(role fleetRole) {
	f.t.Helper()
	// Keep capacity relative. Only the role that needs a large card knows
	// the ratio between the cards.
	const unit = 8
	gpu, osName, arch, layout := "cuda", "linux", "amd64", "separate"
	size := float64(unit)
	switch role {
	case cpuNode, peerCPU:
		gpu = "cpu"
	case largeGPU:
		gpu, size = "xpu", 4*unit
	case largeCUDA:
		size = 4 * unit
	case unifiedGPU:
		gpu, osName, arch, layout = "metal", "darwin", "arm64", "unified"
	}
	id := string(role)
	const hostSize = 8 * unit
	m := Machine{
		ID: id, HostID: id, Session: "session-" + id, GPU: gpu, MaxJobs: 1,
		CPUIsolation: "select-none", Capabilities: []string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability},
		FreeMemoryGB: size, TotalMemoryGB: size, UnifiedMemory: layout == "unified",
		HostMemoryMeasured: true, HostAvailableMemoryGB: hostSize, FreeHostMemoryGB: hostSize,
		CapabilityProfile: &CapabilityProfile{
			OS: osName, Arch: arch, MemoryLayout: layout, LogicalCPUs: hostSize, SystemMemoryBytes: hostSize << 30,
			Accelerators: []AcceleratorProfile{{Type: gpu, MemoryBytes: uint64(size) << 30}},
		},
	}
	f.workers[role] = m
	f.check(role)
}

func scenarioJob() Spec {
	s := Spec{Name: "report", Project: "scenarios", Outputs: map[string]string{"result.txt": "results"}}
	s.Run.Command = []string{"sh", "-c", "printf 'result\n' > result.txt"}
	return s
}

func scenarioAccelerator() Spec {
	s := scenarioJob()
	s.Needs.Platform.Any = true
	return s
}

func (f *scenarioFleet) call(path string, in, out any) {
	f.t.Helper()
	if err := f.client.Call(f.ctx, http.MethodPost, path, in, out); err != nil {
		f.t.Fatal(path, err)
	}
}

func (f *scenarioFleet) submit(spec Spec) *Job {
	f.t.Helper()
	j, err := f.requestSubmit(spec)
	if err != nil {
		f.t.Fatal(err)
	}
	if j.ID == "" {
		f.t.Fatal("submit returned no job ID")
	}
	return j
}

func (f *scenarioFleet) requestSubmit(spec Spec) (*Job, error) {
	f.t.Helper()
	// An inline run ships its source as an input blob.
	if spec.Files == nil {
		spec.Files = FileManifest{"source.txt": f.put("source\n", "job-input")}
	}
	return f.client.Submit(f.ctx, spec)
}

func (f *scenarioFleet) check(role fleetRole, active ...*Job) Reply {
	f.t.Helper()
	m := f.workers[role]
	c := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	for _, j := range active {
		c.Attempts = append(c.Attempts, AttemptReport{
			Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: m.Session, Started: true,
		})
	}
	var reply Reply
	f.call("/api/workers/checkin", c, &reply)
	return reply
}

func (f *scenarioFleet) noOffer(role fleetRole, active ...*Job) Reply {
	f.t.Helper()
	reply := f.check(role, active...)
	for _, directive := range reply.Attempts {
		if directive.Job != nil && !slices.ContainsFunc(active, func(j *Job) bool { return j.ID == directive.ID }) {
			f.t.Fatalf("%s received an unexpected assignment for %s", role, directive.ID)
		}
	}
	return reply
}

func (f *scenarioFleet) start(role fleetRole, id string) *Job {
	f.t.Helper()
	return f.launch(role, f.offer(role, id))
}

func (f *scenarioFleet) offer(role fleetRole, id string) *Job {
	f.t.Helper()
	reply := f.check(role)
	var j *Job
	for _, directive := range reply.Attempts {
		if directive.Job != nil && (id == "" || directive.ID == id) {
			j = directive.Job
		}
	}
	if j == nil || id != "" && j.ID != id || j.Machine != string(role) {
		f.t.Fatalf("%s did not receive job %s", role, id)
	}
	return j
}

func (f *scenarioFleet) launch(role fleetRole, j *Job) *Job {
	f.t.Helper()
	f.call("/api/workers/launch", HostLaunch{Kind: "batch", Key: j.ID, Attempt: strconv.Itoa(j.Attempt), Machine: j.Machine, Session: j.Session}, nil)
	f.call("/api/workers/started", scenarioResult(j), nil)
	return f.expect(j.ID, "running", role)
}

func scenarioResult(j *Job) Result {
	return Result{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session}
}

func (f *scenarioFleet) upload(data string) FileRef {
	f.t.Helper()
	return f.put(data, "")
}

func (f *scenarioFleet) put(data, purpose string) FileRef {
	f.t.Helper()
	ref, err := f.client.upload(f.ctx, []byte(data), purpose)
	if err != nil {
		f.t.Fatal(err)
	}
	return ref
}

func (f *scenarioFleet) finish(j *Job, files map[string]string) {
	f.t.Helper()
	result := scenarioResult(j)
	result.Success = true
	result.OutputRefs = make(FileManifest)
	for name, data := range files {
		result.OutputRefs[name] = f.upload(data)
	}
	f.call("/api/workers/complete", result, nil)
}

func (f *scenarioFleet) expect(id, state string, role fleetRole) *Job {
	f.t.Helper()
	j, err := f.client.GetJobForStatus(f.ctx, id)
	if err != nil {
		f.t.Fatal(err)
	}
	if j.ID != id || j.State != state || (role != "" && j.Machine != string(role)) {
		f.t.Fatalf("status for %s = %s on %s, want %s on %s", id, j.State, j.Machine, state, role)
	}
	return j
}

func (f *scenarioFleet) waitStates(ids ...string) []WaitState {
	f.t.Helper()
	reply, err := f.client.WaitBatch(f.ctx, ids, nil, 0)
	if err != nil {
		f.t.Fatal(err)
	}
	if len(reply.Jobs) != len(ids) {
		f.t.Fatalf("wait returned %d jobs, want %d", len(reply.Jobs), len(ids))
	}
	return reply.Jobs
}

func (f *scenarioFleet) expectResult(id, state string, role fleetRole, files map[string]string) {
	f.t.Helper()
	j := f.expect(id, state, role)
	wait := f.waitStates(id)[0]
	if wait.ID != id || wait.State != state {
		f.t.Fatalf("wait returned %s/%s, want %s/%s", wait.ID, wait.State, id, state)
	}
	if len(j.OutputRefs) != len(files) {
		f.t.Fatalf("result listed %d files, want %d", len(j.OutputRefs), len(files))
	}
	for name, want := range files {
		path := filepath.Join(f.t.TempDir(), "download")
		if err := f.client.DownloadResult(f.ctx, id, name, path); err != nil {
			f.t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil || string(data) != want {
			f.t.Fatalf("result %s = %q (%v), want %q", name, data, err, want)
		}
	}
}

func (f *scenarioFleet) succeed(j *Job, role fleetRole) {
	f.t.Helper()
	files := map[string]string{"result.txt": "result\n"}
	f.finish(j, files)
	f.expectResult(j.ID, "succeeded", role, files)
}

func (f *scenarioFleet) expectRefusal(err error, status int) {
	f.t.Helper()
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.Status != status {
		f.t.Fatalf("expected HTTP %d refusal, got %v", status, err)
	}
}

func (f *scenarioFleet) control(id, action string, in any) {
	f.t.Helper()
	f.call("/api/jobs/"+id+"/"+action, in, nil)
}

func (f *scenarioFleet) stop(j *Job, role fleetRole) AttemptDirective {
	f.t.Helper()
	for _, directive := range f.noOffer(role, j).Attempts {
		if directive.ID == j.ID && (directive.Stop || directive.Kill || directive.SaveAndExit || directive.PriorityStop != nil) {
			return directive
		}
	}
	f.t.Fatalf("%s did not receive a stop for %s", role, j.ID)
	return AttemptDirective{}
}

func (f *scenarioFleet) leave(role fleetRole, now bool) {
	f.t.Helper()
	f.call("/api/workers/"+string(role)+"/leave", map[string]bool{"now": now}, nil)
}

func (f *scenarioFleet) checkpoint(j *Job, generation int64, data string) FileRef {
	f.t.Helper()
	p, ref := f.checkpointPublication(j, generation, data)
	f.call("/api/files/checkpoint", p, nil)
	var state string
	f.call("/api/files/checkpoint/status", p, &state)
	if state != generationAccepted {
		f.t.Fatalf("generation %d did not become durable: %s", generation, state)
	}
	return ref
}

func (f *scenarioFleet) checkpointPublication(j *Job, generation int64, data string) (checkpointPublication, FileRef) {
	f.t.Helper()
	ref := f.upload(data)
	save := FileCheckpoint{Generation: generation,
		Files: FileManifest{generationDirectory(generation) + "/state.bin": ref}}
	marker := timedFileGeneration{Protocol: localFilesProtocol}
	marker.Checkpoint.FileCheckpoint = save
	marker.Checkpoint.SaveSeconds = 1
	body, err := json.Marshal(marker)
	if err != nil {
		f.t.Fatal(err)
	}
	save.Files[generationMarker] = f.upload(string(body))
	return checkpointPublication{Result: scenarioResult(j), Checkpoint: save}, ref
}

func (f *scenarioFleet) resume(role fleetRole, id string, generation int64, want FileRef, data string) *Job {
	f.t.Helper()
	j := f.offer(role, id)
	key := generationDirectory(generation) + "/state.bin"
	if j.ResumeFiles == nil || j.ResumeFiles.Generation != generation || j.ResumeFiles.Files[key] != want {
		f.t.Fatalf("%s did not receive accepted generation %d for %s", role, generation, id)
	}
	path := filepath.Join(f.t.TempDir(), "checkpoint")
	if err := f.client.downloadCheckpoint(f.ctx, j, j.ResumeFiles.Files[key], path); err != nil {
		f.t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != data {
		f.t.Fatalf("checkpoint content = %q (%v), want %q", got, err, data)
	}
	return f.launch(role, j)
}

func (f *scenarioFleet) expectCancelledWait(id string) {
	f.t.Helper()
	revision := f.waitStates(id)[0].Revision
	entered := make(chan struct{})
	watcher := f.client
	transport := watcher.HTTP.Transport
	watcher.HTTP = &http.Client{Transport: scenarioTransport(func(req *http.Request) (*http.Response, error) {
		close(entered)
		return transport.RoundTrip(req)
	})}
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := watcher.WaitBatch(ctx, []string{id}, map[string]uint64{id: revision}, 1)
		done <- err
	}()
	select {
	case <-f.ctx.Done():
		f.t.Fatal(f.ctx.Err())
	case <-entered:
		cancel()
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		f.t.Fatalf("canceling a watch of a running job returned %v", err)
	}
}

func (suite suite) submit(t *testing.T) {
	t.Run("without sizes", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.submit(scenarioJob())
		if j.State != "queued" {
			t.Fatal("submission receipt did not report queued", j.State)
		}
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
	})
	t.Run("retry adopts queued job", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.SubmissionKey = "report"
		j := f.submit(s)
		if retry := f.submit(s); retry.ID != j.ID || retry.State != "queued" {
			t.Fatal("keyed retry replaced the queued job")
		}
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
		f.noOffer(cpuNode)
	})
	t.Run("retry adopts finished job", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.SubmissionKey = "report"
		j := f.submit(s)
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
		retry := f.submit(s)
		if retry.ID != j.ID || retry.State != "succeeded" {
			t.Fatal("keyed retry replaced the successful job")
		}
		f.noOffer(cpuNode)
	})
	t.Run("changed command needs a new key", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.SubmissionKey = "report"
		j := f.submit(s)
		s.Run.Command = append(s.Run.Command, "different")
		_, err := f.requestSubmit(s)
		f.expectRefusal(err, http.StatusConflict)
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
		f.noOffer(cpuNode)
	})
}

func (suite suite) runAnywhere(t *testing.T) {
	for _, role := range []fleetRole{smallGPU, largeGPU, unifiedGPU} {
		t.Run("portable accelerator on "+string(role), func(t *testing.T) {
			f := suite.newScenarioFleet(t, cpuNode, role)
			j := f.submit(scenarioAccelerator())
			f.noOffer(cpuNode)
			f.succeed(f.start(role, j.ID), role)
		})
	}
	t.Run("CPU can run on an accelerator host", func(t *testing.T) {
		f := suite.newScenarioFleet(t, largeGPU)
		j := f.submit(scenarioJob())
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})
	t.Run("software target picks a compatible OS", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, unifiedGPU)
		s := scenarioJob()
		s.Targets = []ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
		j := f.submit(s)
		f.noOffer(cpuNode)
		f.succeed(f.start(unifiedGPU, j.ID), unifiedGPU)
	})
	t.Run("hard memory floor skips smaller card", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU, largeGPU)
		s := scenarioAccelerator()
		s.Needs.MemoryGB = 2 * f.workers[smallGPU].TotalMemoryGB
		j := f.submit(s)
		f.noOffer(smallGPU)
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})
	t.Run("waiting job starts when a compatible worker joins", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.submit(scenarioAccelerator())
		f.noOffer(cpuNode)
		f.expectResult(j.ID, "queued", "", nil)
		f.advance(time.Second)
		f.join(largeGPU)
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})
}

func (suite suite) wait(t *testing.T) {
	t.Run("shows queued running and accepted completion", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.submit(scenarioJob())
		queued := f.waitStates(j.ID)[0]
		if queued.State != "queued" {
			t.Fatal("wait missed queued receipt")
		}
		run := f.start(cpuNode, j.ID)
		next, err := f.client.WaitBatch(f.ctx, []string{j.ID}, map[string]uint64{j.ID: queued.Revision}, 0)
		if err != nil || len(next.Jobs) != 1 || next.Jobs[0].State != "running" || next.Jobs[0].Revision <= queued.Revision {
			t.Fatal("wait missed running revision", next, err)
		}
		f.succeed(run, cpuNode)
	})
	t.Run("batch reports each outcome", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, largeGPU)
		a := f.submit(scenarioJob())
		b := f.submit(scenarioAccelerator())
		cpu, gpu := f.start(cpuNode, a.ID), f.start(largeGPU, b.ID)
		f.succeed(gpu, largeGPU)
		states := f.waitStates(a.ID, b.ID)
		if states[0].ID != a.ID || states[0].State != "running" || states[1].ID != b.ID || states[1].State != "succeeded" {
			t.Fatal("batch wait lost an independent outcome", states)
		}
		f.succeed(cpu, cpuNode)
	})
	t.Run("canceling the watcher keeps the job", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		f.expectCancelledWait(j.ID)
		f.expect(j.ID, "running", cpuNode)
		f.succeed(j, cpuNode)
	})
	t.Run("failed command reaches the waiting caller", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		result := scenarioResult(j)
		result.Error = "command exited with status 7"
		f.call("/api/workers/complete", result, nil)
		f.expectResult(j.ID, "failed", cpuNode, nil)
	})
	t.Run("a recipe that fails on the only builder fails the job with its finding", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		builder := f.workers[cpuNode]
		builder.EnvironmentBuilder = true
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)
		s := scenarioJob()
		s.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture==1.0.0\n")}}
		j := f.submit(s)
		reply := f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 {
			t.Fatalf("no recipe to build: %+v", reply.EnvironmentPlan)
		}
		plan := reply.EnvironmentPlan[0]
		builder.EnvironmentReports = []EnvironmentReport{{Key: plan.Key, Attempt: plan.Launch.Attempt, State: "failed", FailureKind: "deterministic"}}
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)
		f.advance(0)
		failed := func(id string) {
			t.Helper()
			if j := f.expect(id, "failed", ""); j.DiagnosticCode != "dead_end_wait" || !strings.Contains(j.Reason, "preparation failed") {
				t.Fatalf("job %s failed with %q: %s", id, j.DiagnosticCode, j.Reason)
			}
		}
		failed(j.ID)
		builder.EnvironmentReports = nil // A missed report does not clear retained evidence.
		f.workers[cpuNode] = builder
		f.noOffer(cpuNode)
		f.advance(time.Second)
		again := f.submit(s)
		f.advance(0)
		failed(again.ID)
	})
}

func (suite suite) results(t *testing.T) {
	t.Run("downloads each declared file including empty files", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := scenarioJob()
		s.Outputs["nested/empty"] = "results"
		j := f.start(cpuNode, f.submit(s).ID)
		files := map[string]string{"result.txt": "finished", "nested/empty": ""}
		f.finish(j, files)
		f.expectResult(j.ID, "succeeded", cpuNode, files)
	})
	t.Run("cannot fetch before acceptance", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		ref := f.upload("result\n")
		path := filepath.Join(t.TempDir(), "pending-result")
		if err := f.client.DownloadResult(f.ctx, j.ID, "result.txt", path); err == nil {
			t.Fatal("uploaded bytes were visible as a result before acceptance")
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("pending result left a download", err)
		}
		r := scenarioResult(j)
		r.Success, r.OutputRefs = true, FileManifest{"result.txt": ref}
		f.call("/api/workers/complete", r, nil)
		f.expectResult(j.ID, "succeeded", cpuNode, map[string]string{"result.txt": "result\n"})
	})
	t.Run("rejects manifest for an absent blob", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		r := scenarioResult(j)
		r.Success = true
		ref := f.upload("unrelated payload")
		ref.SizeBytes++
		r.OutputRefs = FileManifest{"result.txt": ref}
		if err := f.client.Call(f.ctx, http.MethodPost, "/api/workers/complete", r, nil); err == nil {
			t.Fatal("accepted an invalid result manifest")
		}
		f.succeed(j, cpuNode)
	})
	t.Run("only accepted names are downloadable", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		f.succeed(j, cpuNode)
		if err := f.client.DownloadResult(f.ctx, j.ID, "unlisted", filepath.Join(t.TempDir(), "file")); err == nil {
			t.Fatal("downloaded an unlisted result")
		}
	})
}

func (suite suite) cancel(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry bool
	}{
		{name: "queued job never starts"},
		{name: "repeated cancel preserves outcome", retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := suite.newScenarioFleet(t, cpuNode)
			j := f.submit(scenarioJob())
			f.control(j.ID, "cancel", nil)
			if tc.retry {
				f.control(j.ID, "cancel", nil)
			}
			f.noOffer(cpuNode)
			f.expectResult(j.ID, "cancelled", "", nil)
		})
	}
	t.Run("running attempt stops and cannot publish a result", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		f.control(j.ID, "cancel", nil)
		if stop := f.stop(j, cpuNode); !stop.UserCancel {
			t.Fatal("worker did not receive cancellation")
		}
		f.finish(j, map[string]string{"result.txt": "too late"})
		f.expectResult(j.ID, "cancelled", cpuNode, nil)
	})
	t.Run("paused job retains its ID through resume", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.submit(scenarioJob())
		f.control(j.ID, "pause", PauseJobRequest{Reason: "operator request"})
		f.noOffer(cpuNode)
		got := f.expect(j.ID, "paused", "")
		if got.Pause == nil {
			t.Fatal("submitter did not see the pause")
		}
		f.control(j.ID, "resume", ResumeJobRequest{IfRevision: got.PauseRevision})
		f.succeed(f.start(cpuNode, j.ID), cpuNode)
	})
}

func (suite suite) leave(t *testing.T) {
	t.Run("idle worker takes no more jobs", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU, peerGPU)
		f.leave(smallGPU, false)
		j := f.submit(scenarioAccelerator())
		f.noOffer(smallGPU)
		f.succeed(f.start(peerGPU, j.ID), peerGPU)
	})
	t.Run("draining worker may finish current work", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		j := f.start(cpuNode, f.submit(scenarioJob()).ID)
		f.leave(cpuNode, false)
		reply := f.noOffer(cpuNode, j)
		for _, directive := range reply.Attempts {
			if directive.ID == j.ID && (directive.Stop || directive.Kill) {
				t.Fatal("drain interrupted a non-saving command")
			}
		}
		f.succeed(j, cpuNode)
	})
	t.Run("forced leave moves work to a peer", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		j := f.start(smallGPU, f.submit(scenarioAccelerator()).ID)
		f.join(peerGPU)
		f.leave(smallGPU, true)
		f.stop(j, smallGPU)
		f.call("/api/workers/complete", scenarioResult(j), nil)
		f.expectResult(j.ID, "queued", "", nil)
		f.succeed(f.start(peerGPU, j.ID), peerGPU)
	})
}

func (suite suite) production(t *testing.T) {
	production := func() Spec {
		s := scenarioAccelerator()
		s.Class = "production"
		return s
	}
	t.Run("a disabled host keeps production queued until resumed", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		path := "/api/hosts/" + string(smallGPU) + "/maintenance"
		j := f.submit(production())
		f.call(path, map[string]string{"action": "disable"}, nil)
		f.noOffer(smallGPU)
		f.advance(3 * time.Minute)
		f.noOffer(smallGPU)
		if waiting := f.expect(j.ID, "queued", ""); waiting.Attempt != 0 {
			t.Fatalf("disabled host acquired production custody: %+v", waiting)
		}
		f.call(path, map[string]string{"action": "resume"}, nil)
		f.succeed(f.start(smallGPU, j.ID), smallGPU)
	})
	t.Run("takes the next offer before lower class", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		a, b := f.submit(scenarioAccelerator()), f.submit(production())
		f.succeed(f.start(smallGPU, b.ID), smallGPU)
		f.succeed(f.start(smallGPU, a.ID), smallGPU)
	})
	t.Run("arriving production uses idle capacity before interruption", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		a := f.start(smallGPU, f.submit(scenarioAccelerator()).ID)
		f.join(peerGPU)
		b := f.submit(production())
		reply := f.noOffer(smallGPU, a)
		for _, directive := range reply.Attempts {
			if directive.ID == a.ID && (directive.Stop || directive.Kill) {
				t.Fatal("production interrupted work despite an idle compatible worker")
			}
		}
		f.succeed(f.start(peerGPU, b.ID), peerGPU)
		f.succeed(a, smallGPU)
	})
	for _, tc := range []struct {
		name      string
		resumable bool
		sidecars  []Sidecar
	}{
		{name: "resumes a saver", resumable: true},
		{name: "releases an ordinary command"},
		{name: "releases a command with its sidecar", sidecars: []Sidecar{{Name: "helper", Command: []string{"helper"}, MemoryGB: 1}}},
	} {
		t.Run("preemption waits for exact release and "+tc.name, func(t *testing.T) {
			f := suite.newScenarioFleet(t, smallGPU)
			worker := f.workers[smallGPU]
			worker.MaxJobs = 0
			f.workers[smallGPU] = worker
			f.check(smallGPU)
			low := scenarioAccelerator()
			low.Needs.MemoryGB, low.Run.Sidecars = worker.TotalMemoryGB, tc.sidecars
			if len(tc.sidecars) != 0 {
				low.Needs.HostMemoryGB = 2
			}
			if tc.resumable {
				low.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			}
			a := f.start(smallGPU, f.submit(low).ID)
			const progress = "saved before preemption"
			var saved FileRef
			if tc.resumable {
				saved = f.checkpoint(a, 1, progress)
			}
			same := f.submit(low)
			for _, d := range f.noOffer(smallGPU, a).Attempts {
				if d.ID == a.ID && (d.Stop || d.Kill || d.PriorityStop != nil) {
					t.Fatal("equal-class work stopped the current attempt")
				}
			}
			high := production()
			high.Needs.MemoryGB = low.Needs.MemoryGB
			at := f.now()
			b := f.submit(high)
			f.advance(time.Second)
			stop := f.stop(a, smallGPU)
			if grace := f.now().Sub(at).Seconds() + stop.GraceSeconds; !tc.resumable && grace != 10 {
				t.Fatalf("accelerator stop grace %g, want 10 seconds", grace)
			}
			f.expect(a.ID, "stopping", smallGPU)
			f.expect(b.ID, "queued", "")
			release := scenarioResult(a)
			release.Interrupted = true
			generation := int64(1)
			if tc.resumable {
				release.PoliteStop, release.FinalCheckpointGeneration = true, &generation
			}
			f.call("/api/workers/complete", release, nil)
			f.succeed(f.start(smallGPU, b.ID), smallGPU)
			f.expect(same.ID, "queued", "")
			if tc.resumable {
				f.join(peerGPU)
				f.leave(smallGPU, false)
				f.succeed(f.resume(peerGPU, a.ID, generation, saved, progress), peerGPU)
			}
		})
	}
	for _, target := range []string{"legacy device", "reported device", "fan-out"} {
		t.Run("release frees capacity while publishing on "+target, func(t *testing.T) {
			role := smallGPU
			if target == "fan-out" {
				role = cpuNode
			}
			f := suite.newScenarioFleet(t, role)
			worker := f.workers[role]
			worker.MaxJobs = 0
			if target == "reported device" {
				worker.Devices = []Device{{ID: "0", Platform: worker.GPU, Identity: "fixture-device", Fingerprint: "fixture-runtime",
					Selector: "0", MemoryMode: "fixed", TotalMemoryGB: worker.TotalMemoryGB, BudgetGB: worker.TotalMemoryGB, FreeMemoryGB: worker.TotalMemoryGB}}
			}
			f.workers[role] = worker
			f.noOffer(role)
			low, high := scenarioAccelerator(), production()
			low.Needs.MemoryGB, high.Needs.MemoryGB = worker.TotalMemoryGB, worker.TotalMemoryGB
			if target == "fan-out" {
				low, high = scenarioJob(), scenarioJob()
				high.Class = "production"
				high.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "first"}, {Key: "second"}}}
			}
			low.Needs.CPUCores, high.Needs.CPUCores = worker.CapabilityProfile.LogicalCPUs, worker.CapabilityProfile.LogicalCPUs
			a := f.start(role, f.submit(low).ID)
			f.advance(time.Second)
			release := scenarioResult(a)
			release.ReleaseOnly = true
			f.call("/api/workers/complete", release, nil)
			pending := f.expect(a.ID, "running", "")
			if !pending.ReleaseConfirmed || len(pending.Copies) != 1 || !pending.Copies[0].ReleaseConfirmed ||
				len(pending.OutputRefs) != 0 || !strings.Contains(pending.Reason, "awaiting final result") {
				t.Fatalf("release lost custody evidence or accepted a result: %+v", pending)
			}

			demand := f.submit(high)
			var b *Job
			if target == "fan-out" {
				b = f.start(role, "")
				if b.Batch == nil || b.Batch.Parent != demand.ID {
					t.Fatalf("free capacity did not materialize a production piece: %+v", b)
				}
			} else {
				b = f.start(role, demand.ID)
			}
			if got := f.expect(a.ID, "running", ""); got.PreemptionCount != 0 {
				t.Fatalf("publication was preempted: %+v", got)
			}
			f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/workers/started", scenarioResult(a), nil), http.StatusConflict)
			launch := HostLaunch{Kind: "batch", Key: a.ID, Attempt: strconv.Itoa(a.Attempt), Machine: a.Machine, Session: a.Session}
			f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/workers/launch", launch, nil), http.StatusConflict)
			f.succeed(a, role)
			f.expect(b.ID, "running", role)
		})
	}
	t.Run("lower class waits while production runs", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		b := f.start(smallGPU, f.submit(production()).ID)
		a := f.submit(scenarioAccelerator())
		f.noOffer(smallGPU, b)
		f.expectResult(a.ID, "queued", "", nil)
		f.succeed(b, smallGPU)
		f.succeed(f.start(smallGPU, a.ID), smallGPU)
	})
}

func (suite suite) saveAndMove(t *testing.T) {
	for _, tc := range []struct {
		name      string
		finalSave bool
	}{
		{name: "graceful leave resumes from last periodic save"},
		{name: "graceful leave resumes from final save", finalSave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := suite.newScenarioFleet(t, smallGPU)
			s := scenarioAccelerator()
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			a := f.start(smallGPU, f.submit(s).ID)
			generation, data := int64(1), "periodic progress"
			ref := f.checkpoint(a, generation, data)
			f.join(peerGPU)
			f.leave(smallGPU, false)
			if stop := f.stop(a, smallGPU); !stop.SaveAndExit {
				t.Fatal("departing saver did not get a save-and-exit request")
			}
			f.expectResult(a.ID, "stopping", smallGPU, nil)
			f.noOffer(peerGPU)
			if tc.finalSave {
				generation, data = 2, "final progress"
				ref = f.checkpoint(a, generation, data)
			}
			r := scenarioResult(a)
			r.PoliteStop, r.Interrupted = true, true
			r.FinalCheckpointGeneration = &generation
			f.call("/api/workers/complete", r, nil)
			f.expectResult(a.ID, "queued", "", nil)
			b := f.resume(peerGPU, a.ID, generation, ref, data)
			if a.Attempt == b.Attempt {
				t.Fatal("move reused old attempt identity")
			}
			f.succeed(b, peerGPU)
		})
	}
	t.Run("sleep resumes the last accepted save on another worker", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		s := scenarioAccelerator()
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
		a := f.start(smallGPU, f.submit(s).ID)
		const progress = "last accepted periodic save"
		saved := f.checkpoint(a, 1, progress)
		f.join(peerGPU)
		f.advance(time.Second)
		f.call(workerSleepPath, workerSleepNotice{
			Machine: a.Machine, Session: a.Session,
			Epoch: workerPowerEpoch{Incarnation: 1, Transition: 1},
		}, nil)
		f.expectResult(a.ID, "queued", "", nil)
		b := f.resume(peerGPU, a.ID, 1, saved, progress)
		if b.Attempt == a.Attempt {
			t.Fatal("sleep reused the former attempt")
		}
		stale := scenarioResult(a)
		stale.Success = true
		stale.OutputRefs = FileManifest{"result.txt": f.upload("old attempt")}
		f.expectRefusal(f.client.Call(f.ctx, http.MethodPost, "/api/workers/complete", stale, nil), http.StatusConflict)
		f.succeed(b, peerGPU)
	})
	t.Run("late result from former worker cannot replace accepted files", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU)
		a := f.start(smallGPU, f.submit(scenarioAccelerator()).ID)
		f.join(peerGPU)
		f.leave(smallGPU, true)
		f.stop(a, smallGPU)
		f.call("/api/workers/complete", scenarioResult(a), nil)
		b := f.start(peerGPU, a.ID)
		files := map[string]string{"result.txt": "accepted peer output"}
		f.finish(b, files)
		old := scenarioResult(a)
		old.Success, old.OutputRefs = true, FileManifest{"result.txt": f.upload("stale old output")}
		// Stale completion may be refused or treated as an idempotent report.
		_ = f.client.Call(f.ctx, http.MethodPost, "/api/workers/complete", old, nil)
		f.expectResult(a.ID, "succeeded", peerGPU, files)
	})
}

// A transport lets the cancellation case synchronize with a wait request.
type scenarioTransport func(*http.Request) (*http.Response, error)

func (r scenarioTransport) RoundTrip(req *http.Request) (*http.Response, error) { return r(req) }

func (suite suite) pipeline(t *testing.T) {
	t.Run("consumer gets the accepted producer bytes on another worker", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, largeGPU)
		a := f.start(cpuNode, f.submit(scenarioJob()).ID)
		next := scenarioAccelerator()
		next.After = &PieceDependency{Job: a.ID, Outputs: map[string]string{"upstream.txt": "result.txt"}}
		b := f.submit(next)
		f.noOffer(largeGPU)
		f.expectResult(b.ID, "queued", "", nil)

		const data = "accepted upstream content"
		files := map[string]string{"result.txt": data}
		f.finish(a, files)
		f.expectResult(a.ID, "succeeded", cpuNode, files)
		run := f.offer(largeGPU, b.ID)
		if run.Dependency == nil || run.Dependency.Execution.ID != a.ID {
			t.Fatal("consumer did not bind the accepted producer execution")
		}
		ref, present := run.Dependency.Files["upstream.txt"]
		if !present {
			t.Fatal("consumer received no bound producer file")
		}
		path := filepath.Join(t.TempDir(), "upstream.txt")
		if err := f.client.DownloadFile(f.ctx, ref, path); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != data {
			t.Fatal("consumer did not get accepted producer bytes", err)
		}
		f.finish(f.launch(largeGPU, run), map[string]string{"result.txt": string(got) + " processed"})
		f.expectResult(b.ID, "succeeded", largeGPU, map[string]string{"result.txt": data + " processed"})
		// A consumer submitted after its producer succeeded binds at once.
		late := f.offer(largeGPU, f.submit(next).ID)
		if late.Dependency == nil || late.Dependency.Execution.ID != a.ID {
			t.Fatal("a later consumer did not bind the accepted producer execution")
		}
	})
	t.Run("pieces on different workers return one keyed result", func(t *testing.T) {
		f := suite.newScenarioFleet(t, smallGPU, peerGPU)
		s := scenarioAccelerator()
		s.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "left"}, {Key: "right"}}}
		parent := f.submit(s)
		first, second := f.offer(smallGPU, ""), f.offer(peerGPU, "")
		if first.ID == second.ID || first.Batch == nil || second.Batch == nil ||
			first.Batch.Parent != parent.ID || second.Batch.Parent != parent.ID ||
			len(first.Batch.Pieces) != 1 || len(second.Batch.Pieces) != 1 ||
			first.Batch.Pieces[0].Key == second.Batch.Pieces[0].Key {
			t.Fatal("parallel offers do not cover distinct pieces of the submitted job")
		}
		a, b := f.launch(smallGPU, first), f.launch(peerGPU, second)
		f.finish(a, map[string]string{"result.txt": a.ID})
		if f.waitStates(parent.ID)[0].State == "succeeded" {
			t.Fatal("wait finished before all pieces were accepted")
		}
		f.finish(b, map[string]string{"result.txt": b.ID})
		f.expectResult(parent.ID, "succeeded", "", map[string]string{
			first.Batch.Pieces[0].Key + "/result.txt": a.ID, second.Batch.Pieces[0].Key + "/result.txt": b.ID,
		})
	})
}

func (suite suite) restart(t *testing.T) {
	f := suite.newScenarioFleet(t, cpuNode)
	s := scenarioJob()
	s.SubmissionKey = "durable-receipt"
	j := f.start(cpuNode, f.submit(s).ID)
	f.restart()
	retry := f.submit(s)
	if retry.ID != j.ID || retry.Attempt != j.Attempt || retry.State != "running" {
		t.Fatal("restart lost the running attempt or keyed receipt")
	}
	f.noOffer(cpuNode, j)
	f.succeed(j, cpuNode)
	f.noOffer(cpuNode)
}
