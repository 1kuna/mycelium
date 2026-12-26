package scenario

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func (f *fleet) completionReceiver() <-chan map[string]any {
	f.t.Helper()
	deliveries := make(chan map[string]any, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event map[string]any
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			f.t.Error(err)
		}
		select {
		case deliveries <- event:
		default:
			f.t.Errorf("unexpected extra completion: %v", event)
		}
	}))
	f.t.Cleanup(receiver.Close)
	if err := f.node.Queue.SetReceiver(f.ctx, "proj", "agent", contract.Receiver{URL: receiver.URL}); err != nil {
		f.t.Fatal(err)
	}
	return deliveries
}

func (f *fleet) startDelivery() func() {
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() { done <- api.Deliver(ctx, f.node.Queue, "", []string{"127.0.0.0/8"}, f.clock) }()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			f.t.Error(err)
		}
	})
	f.t.Cleanup(stop)
	return stop
}

func nextCompletion(t *testing.T, deliveries <-chan map[string]any) map[string]any {
	t.Helper()
	select {
	case event := <-deliveries:
		return event
	case <-time.After(time.Minute):
		t.Fatal("timed out waiting for a completion webhook")
		return nil
	}
}

func TestLaunchRefusalCompletesAndNotifies(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	m.mu.Lock()
	m.refuse = &contract.Cause{Operation: "input_staging", Class: "not_found", Reason: `shared input "sample" (NAS path "missing.bin")`}
	m.mu.Unlock()
	deliveries := f.completionReceiver()
	stop := f.startDelivery()
	s := keyed(command("not-started"), "missing-input")
	s.Project = "proj"
	j, err := f.c.Submit(f.ctx, s, "agent")
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan int, 1)
	go func() {
		var out, stderr bytes.Buffer
		waited <- cli.Main([]string{"wait", j.ID, "--queue", f.srv.URL, "--token", f.token, "--timeout", "1m"}, nil, &out, &stderr)
	}()
	f.until("the refused attempt is released", func() bool {
		return f.job(j.ID).ReleaseConfirmed
	})
	got := f.job(j.ID)
	if got.State != contract.StateFailed || got.DiagnosticCode != "input_not_found" || got.Starts != 0 || got.Attempt != 1 || !got.ReleaseConfirmed {
		t.Errorf("refusal settled as %+v", got)
	}
	if code := <-waited; code != 1 {
		t.Errorf("myce wait exited %d, want 1", code)
	}
	event := nextCompletion(t, deliveries)
	stop()
	if len(deliveries) != 0 {
		t.Error("refusal sent a second completion")
	}
	if event["delivery_id"] != "job-completion/"+j.ID || event["status"] != "failed" ||
		event["diagnostic_code"] != "input_not_found" || event["reason"] != got.Reason ||
		!strings.Contains(got.Reason, "missing.bin") || !strings.Contains(got.Reason, "resubmit") || event["next"] == "" {
		t.Fatalf("notification = %v", event)
	}
}

// Submission identity (spec §2.2): a keyed repeat returns the same job, even
// a finished one, and never reruns it; a different spec under the key is a
// conflict. A job states no sizes and still runs.
func TestSubmit(t *testing.T) {
	t.Parallel()
	t.Run("collects independent preflight findings before admitting a job", func(t *testing.T) {
		f := newFleet(t)
		s := keyed(command("invalid"), "preflight")
		s.Run.Workdir = "../invalid"
		s.Files = contract.FileManifest{"a.bin": refOf("first"), "b.bin": refOf("second")}
		s.Environment = contract.Environment{LockFile: "uv.lock"}
		s.After = &contract.PieceDependency{Job: "bad-producer", Outputs: map[string]string{"input": "out"}}
		j, err := f.c.Submit(f.ctx, s, "agent")
		if j.ID != "" || code(err) != "job_spec_invalid" {
			t.Fatalf("job %s, error %v", j.ID, err)
		}
		for _, finding := range []string{"workdir_invalid", "a.bin", "b.bin", "uv.lock", "pyproject.toml", "Python version", "after.job"} {
			if !strings.Contains(err.Error(), finding) {
				t.Errorf("missing %q from %v", finding, err)
			}
		}
		// The rejected request left the key free for a corrected submission.
		if j := f.submit(keyed(command("fixed"), "preflight")); j.State != contract.StateQueued {
			t.Fatalf("corrected submission = %s", j.State)
		}
	})
	t.Run("without sizes", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		j := f.submit(command("plain"))
		f.until("it starts", f.machine("cpu-a").runsAny(j.ID))
	})
	t.Run("keyed repeat returns the queued job", func(t *testing.T) {
		f := newFleet(t)
		a, b := f.submit(keyed(command("k"), "k-1")), f.submit(keyed(command("k"), "k-1"))
		if a.ID != b.ID {
			t.Fatalf("repeat made %s, want %s", b.ID, a.ID)
		}
	})
	t.Run("keyed repeat returns the finished job and never reruns it", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(keyed(command("k"), "k-2"))
		f.until("it starts", m.runsAny(j.ID))
		if err := m.exit(j.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until("it succeeds", f.is(j.ID, contract.StateSucceeded))
		again := f.submit(keyed(command("k"), "k-2"))
		f.step()
		if again.ID != j.ID || again.State != contract.StateSucceeded || m.starts != 1 {
			t.Fatalf("repeat %s %s, starts %d", again.ID, again.State, m.starts)
		}
		if want := (contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}); again.ExecutionTarget == nil || *again.ExecutionTarget != want {
			t.Fatalf("the finished job names target %+v, want %+v", again.ExecutionTarget, want)
		}
	})
	t.Run("a changed command under the key is a conflict", func(t *testing.T) {
		f := newFleet(t)
		f.submit(keyed(command("k"), "k-3"))
		_, err := f.c.Submit(f.ctx, keyed(command("k", "--other"), "k-3"), "")
		if code(err) != contract.CodeSubmissionConflict {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("a keyed repeat wins over validation", func(t *testing.T) {
		f := newFleet(t)
		j := f.submit(keyed(resumable(command("r")), "k-4"))
		again := resumable(command("r"))
		again.SubmissionKey = "k-4"
		if got := f.submit(again); got.ID != j.ID {
			t.Fatalf("repeat %s", got.ID)
		}
	})
}

// History (spec §2.8, §3.7): `myce status JOB --history` prints the job's
// ledger, read exactly as the CLI reads it.
func TestHistory(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	j := f.submit(command("traced"))
	f.until("it starts", m.runsAny(j.ID))
	if err := m.exit(j.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("it succeeds", f.is(j.ID, contract.StateSucceeded))
	page := func(query string) contract.LedgerPage {
		t.Helper()
		var p contract.LedgerPage
		if err := f.c.Call(f.ctx, http.MethodGet, client.JobPath(j.ID, "/ledger"+query), nil, &p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	all := page("")
	var states []string
	for _, e := range all.Entries {
		states = append(states, e.State)
		if e.State == string(contract.StateRunning) && (e.Machine != "cpu-a" || e.Attempt != 1) {
			t.Fatalf("running entry %+v", e)
		}
	}
	if !slices.Contains(states, string(contract.StateQueued)) || !slices.Contains(states, string(contract.StateRunning)) ||
		states[len(states)-1] != string(contract.StateSucceeded) || all.HighWater != all.Entries[len(all.Entries)-1].Sequence {
		t.Fatalf("ledger %+v", all)
	}
	// Paging to a fixed high water walks the same entries.
	first := page("?limit=1")
	rest := page(fmt.Sprintf("?after=%d&high_water=%d", first.Next, first.HighWater))
	if len(first.Entries) != 1 || first.HighWater != all.HighWater || len(rest.Entries) != len(all.Entries)-1 {
		t.Fatalf("pages %+v then %+v", first, rest)
	}
}

// Run anywhere (spec §2.2, §2.4): a job states needs, not hosts.
func TestRunAnywhere(t *testing.T) {
	t.Parallel()
	t.Run("an accelerator job with platform any runs on whatever card there is", func(t *testing.T) {
		for _, k := range []kind{smallGPU, macGPU} {
			f := newFleet(t, k)
			s := command("portable")
			s.Needs.Platform = contract.Platform{Any: true}
			s.Needs.MemoryGB = 4
			j := f.submit(s)
			f.until("it starts on "+k.name, f.machine(k.name+"-a").runsAny(j.ID))
		}
	})
	t.Run("CPU work runs on an accelerator host when that is the only machine", func(t *testing.T) {
		f := newFleet(t, smallGPU)
		j := f.submit(command("cpu-work"))
		f.until("it starts", f.machine("small-gpu-a").runsAny(j.ID))
	})
	t.Run("a software target picks a machine of that OS", func(t *testing.T) {
		f := newFleet(t, cpuBox, macGPU)
		s := command("mac-only")
		s.Targets = []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
		j := f.submit(s)
		f.until("it starts on the mac", f.machine("mac-b").runsAny(j.ID))
		if f.machine("cpu-a").runs(j.ID) {
			t.Fatal("ran on linux")
		}
	})
	t.Run("a hard device memory floor skips the smaller card", func(t *testing.T) {
		f := newFleet(t, smallGPU, largeGPU)
		s := gpu("big", 4)
		s.Needs.MinDeviceMemoryGB = 40
		j := f.submit(s)
		f.until("it starts on the large card", f.machine("large-gpu-b").runsAny(j.ID))
	})
	t.Run("a job naming a tool runs where a worker reports it, and check-ins carry only named tools", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		a, b := f.machine("cpu-a"), f.machine("cpu-b")
		a.path, b.path = []string{"git", "sh"}, []string{"ffmpeg", "git", "sh"}
		s := command("encode")
		s.Needs.Tools = []string{"ffmpeg"}
		j := f.submit(s)
		f.until("it starts where ffmpeg is", b.runsAny(j.ID))
		if a.starts != 0 || !slices.Equal(b.tools, []string{"ffmpeg"}) || len(a.tools) != 0 {
			t.Fatalf("starts a=%d, reported a=%v b=%v", a.starts, a.tools, b.tools)
		}
	})
	t.Run("a job no machine can run waits for one that can, and a contradictory one is refused", func(t *testing.T) {
		for _, kinds := range [][]kind{nil, {cpuBox}} {
			f := newFleet(t, kinds...)
			j := f.submit(gpu("needs-cuda", 4))
			waits(f, j)
			g := f.join(smallGPU, "late-gpu")
			f.until("it starts on the new machine", g.runsAny(j.ID))
		}
		f := newFleet(t, cpuBox)
		s := command("nowhere")
		s.AllowedMachines, s.ExcludedMachines = []string{"cpu-a"}, []string{"cpu-a"}
		if _, err := f.c.Submit(f.ctx, s, ""); err == nil || !strings.Contains(err.Error(), contract.CodeNoQualifiedTarget) {
			t.Fatalf("expected %s error, got %v", contract.CodeNoQualifiedTarget, err)
		}
	})
}

// Waiting (spec §3.1 myce wait, §3.2 POST /api/wait).
func TestWait(t *testing.T) {
	t.Parallel()
	t.Run("wait sees running and the accepted completion", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(command("w"))
		f.until("running", m.runsAny(j.ID))
		if st := f.state(j.ID); st != contract.StateRunning {
			t.Fatalf("held by its machine but %s", st)
		}
		if err := m.exit(j.ID, 0, map[string]string{"r.txt": "done"}); err != nil {
			t.Fatal(err)
		}
		reply, err := f.c.Wait(f.ctx, contract.WaitRequest{IDs: []string{j.ID}, After: map[string]uint64{j.ID: f.job(j.ID).Revision - 1}, Seconds: 1})
		if err != nil || len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateSucceeded {
			t.Fatalf("wait %+v %v", reply, err)
		}
	})
	t.Run("a batch wait reports each outcome", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		ok, bad := f.submit(command("ok")), f.submit(command("bad"))
		held := func(id string) bool { return f.machine("cpu-a").runs(id) || f.machine("cpu-b").runs(id) }
		f.until("both run", func() bool { return held(ok.ID) && held(bad.ID) })
		for _, m := range f.m {
			if m.runs(ok.ID) {
				if err := m.exit(ok.ID, 0, nil); err != nil {
					t.Fatal(err)
				}
			}
			if m.runs(bad.ID) {
				if err := m.exit(bad.ID, 3, nil); err != nil {
					t.Fatal(err)
				}
			}
		}
		reply, err := f.c.Wait(f.ctx, contract.WaitRequest{IDs: []string{ok.ID, bad.ID}})
		if err != nil || reply.Jobs[0].State != contract.StateSucceeded || reply.Jobs[1].State != contract.StateFailed {
			t.Fatalf("wait %+v %v", reply, err)
		}
		if j := f.job(bad.ID); j.ExitCode == nil || *j.ExitCode != 3 {
			t.Fatalf("exit code %v", j.ExitCode)
		}
	})
}

func TestResultDoesNotPublishATruncatedArchiveMember(t *testing.T) {
	// A command can leave a truncated tar in an attempt's returned files.
	// The queue can verify that exact blob while its last member is incomplete.
	const name, old = "résultat, notes.txt", "previous verified result"
	var archive bytes.Buffer
	tarWriter := tar.NewWriter(&archive)
	if err := tarWriter.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: 100, Format: tar.FormatPAX}); err != nil {
		t.Fatal(err)
	}
	if _, err := tarWriter.Write([]byte("incomplete")); err != nil {
		t.Fatal(err)
	}

	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	spec := command("archive")
	spec.Outputs = map[string]string{author.WrittenFiles: "results"}
	j := f.submit(spec)
	f.until("running", m.runsAny(j.ID))
	if err := m.exit(j.ID, 0, map[string]string{author.WrittenFiles: archive.String()}); err != nil {
		t.Fatal(err)
	}
	for _, existing := range []bool{false, true} {
		dir := t.TempDir()
		destination := filepath.Join(dir, name)
		wantEntries := 0
		if existing {
			wantEntries = 1
			if err := os.WriteFile(destination, []byte(old), 0600); err != nil {
				t.Fatal(err)
			}
		}
		var out, diagnostic bytes.Buffer
		status := cli.Main([]string{"result", j.ID, "--out", dir, "--queue", f.srv.URL, "--token", f.token}, nil, &out, &diagnostic)
		if status == 0 || !strings.Contains(diagnostic.String(), "unexpected EOF") {
			t.Fatalf("result exit %d, stdout %s, stderr %s", status, &out, &diagnostic)
		}
		data, err := os.ReadFile(destination)
		if existing && (err != nil || string(data) != old) || !existing && !os.IsNotExist(err) {
			t.Errorf("existing=%v: destination contains %q, read error %v", existing, data, err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != wantEntries {
			t.Errorf("existing=%v: result folder contains %v, read error %v", existing, entries, err)
		}
	}
}

// Results (spec §3.4): only the accepted attempt's verified outputs.
func TestResults(t *testing.T) {
	t.Parallel()
	t.Run("every declared file downloads verified, empty files too", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s := command("out")
		s.Outputs = map[string]string{"a.txt": "a.txt", "empty": "empty"}
		j := f.submit(s)
		f.until("running", m.runsAny(j.ID))
		m.exit(j.ID, 0, map[string]string{"a.txt": "alpha", "empty": ""})
		done := f.job(j.ID)
		for name, want := range map[string]string{"a.txt": "alpha", "empty": ""} {
			if got, err := f.fetch(done.OutputRefs[name]); err != nil || got != want {
				t.Fatalf("%s: %q %v", name, got, err)
			}
		}
	})
	t.Run("nothing is a result before acceptance", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		j := f.submit(command("slow"))
		f.until("running", f.machine("cpu-a").runsAny(j.ID))
		if got := f.job(j.ID); len(got.OutputRefs) != 0 {
			t.Fatalf("outputs before acceptance %v", got.OutputRefs)
		}
	})
	t.Run("a result naming bytes the store lacks is refused", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(command("liar"))
		f.until("running", m.runsAny(j.ID))
		a := m.attempt(j.ID)
		zero := 0
		err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, Success: true, ExitCode: &zero,
			Outcome: contract.OutcomeAccepted, Released: true, Outputs: contract.FileManifest{"r": refOf("never uploaded")}})
		if code(err) != contract.CodeArtifactUnknown || f.state(j.ID) == contract.StateSucceeded {
			t.Fatalf("got %v, state %s", err, f.state(j.ID))
		}
	})
	t.Run("files expire after retention", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s := command("old")
		s.Outputs = map[string]string{"r": "r"}
		j := f.submit(s)
		f.until("running", m.runsAny(j.ID))
		m.exit(j.ID, 0, map[string]string{"r": "result"})
		f.clock.Advance(73 * time.Hour)
		f.tick()
		if got := f.job(j.ID); !got.FilesExpired {
			t.Fatal("files not expired after 73 h")
		}
	})
}

// Cancellation (spec §2.2) is idempotent and confirms exact release.
func TestCancel(t *testing.T) {
	t.Parallel()
	t.Run("a queued job will not run and needs no release", func(t *testing.T) {
		f := newFleet(t)
		j := f.submit(command("c"))
		c, err := f.c.Cancel(f.ctx, j.ID)
		if err != nil || !c.WillNotRun || c.Release == nil || *c.Release != "not_applicable" {
			t.Fatalf("cancel %+v %v", c, err)
		}
		if again, _ := f.c.Cancel(f.ctx, j.ID); !again.WillNotRun {
			t.Fatal("a repeated cancel changed its answer")
		}
	})
	t.Run("an unseen key is reserved as cancelled", func(t *testing.T) {
		f := newFleet(t)
		c, err := f.c.CancelKey(f.ctx, "proj", "later")
		if err != nil || c.JobID != nil || c.State != "absent" || !c.WillNotRun || c.Release == nil || *c.Release != "not_applicable" {
			t.Fatalf("%+v %v", c, err)
		}
		j := f.submit(keyed(command("x"), "later"))
		if j.State != contract.StateCancelled || j.Reason != "cancelled before submission" {
			t.Fatalf("submit under a cancelled key: %s %q", j.State, j.Reason)
		}
		if again := f.submit(keyed(command("x"), "later")); again.ID != j.ID {
			t.Fatalf("a repeat under the cancelled key made %s, want %s", again.ID, j.ID)
		}
		if other := f.submit(command("x")); other.State != contract.StateQueued {
			t.Fatalf("the same command without the key: %s", other.State)
		}
	})
	t.Run("a running attempt stays pending until exact release, and its result is refused", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(keyed(command("long"), "running"))
		f.until("running", m.runsAny(j.ID))
		c, err := f.c.Cancel(f.ctx, j.ID)
		if err != nil || !c.WillNotRun || c.Release == nil || *c.Release != "pending" || c.State != string(contract.StateStopping) {
			t.Fatalf("cancel %+v %v", c, err)
		}
		f.until("the stop reaches the machine", func() bool { return m.stopped(j.ID) != nil })
		if stop := m.stopped(j.ID); stop.Cause != contract.StopCancel {
			t.Fatalf("stopped for %s", stop.Cause)
		}
		f.restart()
		revision := f.job(j.ID).Revision
		again, err := f.c.CancelKey(f.ctx, "proj", "running")
		if err != nil || again.JobID == nil || *again.JobID != j.ID || *again.Release != "pending" ||
			!again.AcknowledgedAt.Equal(*c.AcknowledgedAt) || f.job(j.ID).Revision != revision {
			t.Fatalf("a repeat by key after a queue restart changed the cancellation: %+v %v", again, err)
		}
		f.clock.Advance(time.Hour)
		f.tick()
		if c, _ := f.c.Cancel(f.ctx, j.ID); *c.Release != "pending" {
			t.Fatal("release confirmed by elapsed time")
		}
		if err := m.exit(j.ID, 143, nil); code(err) != contract.CodeRequestStale {
			t.Fatalf("result after cancellation: %v", err)
		}
		f.until("release confirmed", func() bool { c, _ := f.c.Cancel(f.ctx, j.ID); return *c.Release == "confirmed" })
		if got := f.job(j.ID); got.State != contract.StateCancelled || got.Losses != 0 || got.InfrastructureRetries != 0 {
			t.Fatalf("state %s, losses %d, retries %d", got.State, got.Losses, got.InfrastructureRetries)
		}
	})
	t.Run("a paused job keeps its ID through resume", func(t *testing.T) {
		f := newFleet(t)
		j := f.submit(command("p"))
		p, err := f.pause(j.ID, contract.PauseJobRequest{Reason: "later"})
		if err != nil || p.State != contract.StatePaused || p.Hold == nil || p.Hold.Kind != contract.ReasonPaused {
			t.Fatalf("pause %+v %v", p, err)
		}
		if _, err := f.resume(j.ID, p.PauseRevision-1); code(err) != "job_pause_revision_conflict" {
			t.Fatalf("resume from an older pause: %v", err)
		}
		r, err := f.resume(j.ID, p.PauseRevision)
		if err != nil || r.ID != j.ID || r.State != contract.StateQueued || !r.Queued.Equal(j.Queued) {
			t.Fatalf("resume %+v %v", r, err)
		}
		if _, err := f.resume(j.ID, p.PauseRevision); err == nil {
			t.Fatal("a delayed repeat of the resume was accepted")
		}
	})
	t.Run("paused time never counts against a start window", func(t *testing.T) {
		f := newFleet(t)
		s := command("windowed")
		s.Class, s.StartWindow = "production", "150s"
		j := f.submit(s)
		p, err := f.pause(j.ID, contract.PauseJobRequest{Reason: "later"})
		if err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(10 * time.Minute)
		f.tick()
		if _, err := f.resume(j.ID, p.PauseRevision); err != nil {
			t.Fatal(err)
		}
		f.clock.Advance(2 * time.Minute)
		f.tick()
		if got := f.job(j.ID); got.State != contract.StateQueued {
			t.Fatalf("two minutes into its window: %s %s", got.State, got.DiagnosticCode)
		}
		f.clock.Advance(time.Minute)
		f.tick()
		if got := f.job(j.ID); got.State != contract.StateFailed || got.DiagnosticCode != "start_deadline_exceeded" {
			t.Fatalf("after its window: %s %s", got.State, got.DiagnosticCode)
		}
	})
}

func TestPortabilityCPUCheckCommand(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	if registered, err := l.node.Queue.AddExtension(l.ctx, fixtureExtension()); err != nil || !registered.OK {
		t.Fatalf("register: %+v %v", registered, err)
	}
	run := func(args ...string) string {
		t.Helper()
		var out, diagnostic bytes.Buffer
		args = append(args, "--queue", l.srv.URL, "--token", "live-token")
		if code := cli.Main(args, nil, &out, &diagnostic); code != 0 {
			t.Fatalf("exit %d: %s %s", code, out.String(), diagnostic.String())
		}
		return out.String()
	}
	summary := run("portability", "--extension", "fixture@1", "--summary")
	_, action, ok := strings.Cut(summary, "myce extension check ")
	action, _, _ = strings.Cut(action, "\n")
	if !ok || !strings.Contains(action, "--gpu cpu --digest ") || strings.Contains(action, "--device") {
		t.Fatalf("missing CPU qualification command: %s", summary)
	}
	args := strings.NewReplacer("HOST", "fake-1", "NEW_ID", "cpu-check").Replace(action)
	if out := run(append([]string{"extension", "check"}, strings.Fields(args)...)...); !strings.Contains(out, "PASS check fixture@1") {
		t.Fatalf("check output: %s", out)
	}
}

// Completion webhooks (spec §3.2) come from the queue's own retained view:
// a finished job has left the live set, and its --notify receiver still
// gets exactly one delivery, also when the queue restarts afterwards.
func TestCompletionWebhook(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	deliveries := f.completionReceiver()
	finish := func(key string, exitCode int) string {
		t.Helper()
		s := keyed(command("notified"), key)
		s.Project = "proj"
		j, err := f.c.Submit(f.ctx, s, "agent")
		if err != nil {
			t.Fatal(err)
		}
		f.until("it runs", m.runsAny(j.ID))
		if err := m.exit(j.ID, exitCode, nil); err != nil {
			t.Fatal(err)
		}
		return j.ID
	}

	stop := f.startDelivery()
	id := finish("hook-1", 23)
	event := nextCompletion(t, deliveries)
	stop() // flush the acknowledgement to disk before reopening the queue
	if event["delivery_id"] != "job-completion/"+id || event["status"] != "failed" || event["job_id"] != id {
		t.Fatalf("delivery %v", event)
	}
	if event["diagnostic_code"] != "command_failed" || event["reason"] != "the command exited with code 23" ||
		event["next"] != "read myce logs "+id+", fix the reported cause and resubmit" {
		t.Fatalf("failure delivery did not identify the error and next action: %v", event)
	}
	for _, field := range []string{"key", "submission_key"} {
		if _, exists := event[field]; exists {
			t.Fatalf("completion payload exposed %s", field)
		}
	}

	f.restart()
	f.wait(5 * time.Second)
	// The same receiver sees its oldest pending completion first. A second
	// job proves that the restarted sender actually ran a delivery pass.
	next := finish("hook-2", 0)
	stop = f.startDelivery()
	event = nextCompletion(t, deliveries)
	stop()
	if event["delivery_id"] != "job-completion/"+next || event["status"] != "succeeded" || len(deliveries) != 0 {
		t.Fatalf("expected only the new completion after restart, got %v and %d more", event, len(deliveries))
	}
}

// waitFor polls cond in real time, for work the queue does on its own
// goroutines.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
