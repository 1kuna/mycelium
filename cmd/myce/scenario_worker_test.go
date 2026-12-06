package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/scenario"
)

func TestScenarioWorker(t *testing.T) {
	if scenarioName := os.Getenv("TEST_MYCE_WORKER_SCENARIO"); scenarioName != "" {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		client := scenario.Client{URL: os.Getenv("MYCE_QUEUE"), Token: os.Getenv("MYCE_TOKEN")}
		root := t.TempDir()
		runCLI := func(endpoint string, args ...string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, os.Getenv("TEST_MYCE_SCENARIO_BINARY"), args...)
			cmd.Dir = root
			cmd.Env = []string{"HOME=" + root, "PATH=/usr/bin:/bin", "GORACE=atexit_sleep_ms=0",
				"MYCE_QUEUE=" + endpoint, "MYCE_TOKEN=" + client.Token}
			return cmd.CombinedOutput()
		}
		switch scenarioName {
		case "checkpoint-move":
			runWorkerMoveScenario(t, ctx, client, root, runCLI)
		case "cancel-by-key":
			runWorkerCancelScenario(t, ctx, client, runCLI)
		case "source-staging":
			runWorkerSourceScenario(t, client, root, runCLI)
		default:
			t.Fatalf("unknown dev worker scenario %q", scenarioName)
		}
		return
	}
	t.Run("locked-cache-miss", func(t *testing.T) {
		for _, tool := range []string{"node", "npm"} {
			if _, err := exec.LookPath(tool); err != nil {
				t.Skipf("%s is required for the locked npm smoke scenario", tool)
			}
		}
		registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Errorf("offline smoke reached the package registry: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}))
		defer registry.Close()
		root := t.TempDir()
		requireNoError(t, os.Mkdir(filepath.Join(root, "source"), 0700))
		for name, data := range map[string]string{
			"adapter.yaml": `project: scenarios
entries:
  stage:
    source: {directory: source}
    run: {command: [node, probe.js]}
    environment: {backend: npm, lock_file: package-lock.json}
`,
			"source/probe.js": `require("fixture")`,
			"package.json":    `{"name":"smoke","version":"1.0.0","dependencies":{"fixture":"1.0.0"}}`,
			"package-lock.json": fmt.Sprintf(`{"name":"smoke","version":"1.0.0","lockfileVersion":3,"packages":{
"":{"name":"smoke","version":"1.0.0","dependencies":{"fixture":"1.0.0"}},
"node_modules/fixture":{"version":"1.0.0","resolved":%q}}}`, registry.URL+"/fixture.tgz"),
		} {
			requireNoError(t, os.WriteFile(filepath.Join(root, name), []byte(data), 0600))
		}
		binary := devTestBinary(t)
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "spec", "check", "--smoke", "adapter.yaml", "--", "node", "probe.js")
		cmd.Dir, cmd.Env = root, []string{"HOME=" + root, "PATH=" + os.Getenv("PATH"), "GORACE=atexit_sleep_ms=0"}
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "ENOTCACHED") {
			t.Fatalf("smoke with an empty npm cache: %v\n%s", err, out)
		}
	})
	for _, scenarioName := range []string{"checkpoint-move", "source-staging", "cancel-by-key"} {
		t.Run(scenarioName, func(t *testing.T) { runDevWorkerScenario(t, scenarioName) })
	}
}

func runDevWorkerScenario(t *testing.T, scenarioName string) {
	helper, err := os.Executable()
	requireNoError(t, err)
	python, err := exec.LookPath("python3")
	requireNoError(t, err)
	module, err := filepath.Abs("../../clients/python/src")
	requireNoError(t, err)
	binary := devTestBinary(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "dev", "--", helper, "-test.run=^TestScenarioWorker$")
	root := t.TempDir()
	cmd.Dir = root
	cmd.Env = []string{
		"HOME=" + root, "TMPDIR=" + root, "PATH=/usr/bin:/bin", "GORACE=atexit_sleep_ms=0",
		"TEST_MYCE_WORKER_SCENARIO=" + scenarioName, "TEST_MYCE_SCENARIO_PYTHON=" + python,
		"TEST_MYCE_SCENARIO_MODULE=" + module, "TEST_MYCE_SCENARIO_BINARY=" + binary,
	}
	cmd.WaitDelay = 5 * time.Second
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dev worker scenario: %v\n%s", err, data)
	}
}

func runWorkerMoveScenario(t *testing.T, ctx context.Context, client scenario.Client, root string, runCLI func(string, ...string) ([]byte, error)) {
	inline, err := runCLI(client.URL, "run", "--detach", "--", "echo", "scenario")
	if err != nil {
		t.Fatalf("detached run: %v\n%s", err, inline)
	}
	if data, err := runCLI(client.URL, "wait", strings.TrimSpace(string(inline))); err != nil {
		t.Fatalf("wait for inline command: %v\n%s", err, data)
	}
	input, err := client.PutInput(ctx, []byte("fixture"))
	requireNoError(t, err)
	spec := scenario.Spec{
		Name: "moving-command", Project: "scenarios",
		Advanced: &scenario.Advanced{Resumable: true, CheckpointPolicy: "local_files"},
		Files:    scenario.FileManifest{"source.txt": input}, Outputs: map[string]string{"result.txt": "results"},
	}
	spec.Run.Env = map[string]string{"PYTHONPATH": os.Getenv("TEST_MYCE_SCENARIO_MODULE"), "PYTHONDONTWRITEBYTECODE": "1"}
	spec.Run.Command = []string{os.Getenv("TEST_MYCE_SCENARIO_PYTHON"), "-c", `
import os
import time
from pathlib import Path
from mycelium import Checkpoint, StopSignal

assert "MYCE_TOKEN" not in os.environ
assert Path("source.txt").read_text() == "fixture"
checkpoint = Checkpoint()
if int(os.environ["MYCE_ATTEMPT"]) > 1:
    assert checkpoint.load(0) == 8
    Path("result.txt").write_text("resumed:8")
else:
    with StopSignal() as stop:
        checkpoint.save(7)
        print("ready-for-move", flush=True)
        while not stop.requested:
            time.sleep(.02)
        checkpoint.save(8)
`}
	receipt, err := client.Submit(ctx, spec)
	requireNoError(t, err)
	var first *scenario.Job
	for {
		first, err = client.GetJobForStatus(ctx, receipt.ID)
		requireNoError(t, err)
		var logs []struct {
			Text string `json:"text"`
		}
		requireNoError(t, client.Call(ctx, http.MethodGet, "/api/jobs/"+receipt.ID+"/logs", nil, &logs))
		ready := false
		for _, line := range logs {
			ready = ready || strings.Contains(line.Text, "ready-for-move")
		}
		if ready && first.StartedAt != nil && first.State == "running" {
			break
		}
		if first.State == "failed" || first.State == "cancelled" {
			t.Fatalf("command stopped before saving: %s", first.State)
		}
		requireNoError(t, waitPause(ctx, 50*time.Millisecond))
	}
	health, err := runCLI(client.URL, "host", "status", "dev-host")
	var activeHost struct {
		Healthy   bool            `json:"healthy"`
		Quiescent bool            `json:"quiescent"`
		DeviceUse json.RawMessage `json:"device_use"`
		Attempts  []struct {
			ID string `json:"id"`
		} `json:"attempts"`
	}
	if err != nil || json.Unmarshal(health, &activeHost) != nil || !activeHost.Healthy || activeHost.Quiescent || len(activeHost.Attempts) != 1 || activeHost.Attempts[0].ID != receipt.ID || activeHost.DeviceUse != nil {
		t.Fatalf("host status should show the running attempt: %v\n%s", err, health)
	}
	hostHistory, err := runCLI(client.URL, "host", "status", "dev-host", "--history")
	if err != nil || json.Unmarshal(hostHistory, &activeHost) != nil || activeHost.DeviceUse == nil {
		t.Fatalf("host status --history should include assignment history: %v\n%s", err, hostHistory)
	}
	dependent := scenario.Spec{Name: "pending", Project: "scenarios",
		After: &scenario.PieceDependency{Job: receipt.ID, Outputs: map[string]string{"upstream.txt": "result.txt"}}}
	dependent.Run.Command = []string{"true"}
	source, err := json.Marshal(dependent)
	requireNoError(t, err)
	specPath := filepath.Join(root, "pending.json")
	requireNoError(t, os.WriteFile(specPath, source, 0600))
	sent, err := runCLI(client.URL, "submit", specPath)
	if err != nil {
		t.Fatalf("submit: %v\n%s", err, sent)
	}
	pending := strings.TrimSpace(string(sent))
	if pending == "" {
		t.Fatal("submit omitted job identity")
	}
	for _, control := range []struct {
		args  []string
		state string
	}{
		{[]string{"pause", pending, "--reason", "scenario hold"}, "paused"},
		{[]string{"resume", pending}, "queued"},
		{[]string{"cancel", pending, "--wait"}, "cancelled"},
	} {
		if out, err := runCLI(client.URL, control.args...); err != nil {
			t.Fatalf("%s: %v\n%s", control.args[0], err, out)
		}
		job, err := client.GetJobForStatus(ctx, pending)
		if err != nil || job.State != control.state {
			t.Fatalf("%s: expected %s, got %+v (%v)", control.args[0], control.state, job, err)
		}
	}
	if data, err := runCLI(client.URL, "wait", receipt.ID, "--timeout", "100ms"); exitStatus(err) != 3 || !strings.Contains(string(data), "jobs continue") {
		t.Fatalf("wait should time out without cancelling the job: %v\n%s", err, data)
	}
	leaveUpstream, err := url.Parse(client.URL)
	requireNoError(t, err)
	leaveProxy := httputil.NewSingleHostReverseProxy(leaveUpstream)
	leaveOnly := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/workers/"+first.Machine+"/leave" {
			t.Errorf("leave sent an unexpected request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "expected leave", http.StatusBadRequest)
			return
		}
		leaveProxy.ServeHTTP(w, r)
	}))
	defer leaveOnly.Close()
	if data, err := runCLI(leaveOnly.URL, "leave", "--name", first.Machine); err != nil {
		t.Fatalf("leave: %v\n%s", err, data)
	}
	if data, err := runCLI(client.URL, "wait", receipt.ID[:8], receipt.ID); err != nil ||
		strings.Count(string(data), receipt.ID+" succeeded") != 1 {
		t.Fatalf("wait should report the moved job once: %v\n%s", err, data)
	}
	var finished scenario.Job
	requireNoError(t, client.Call(ctx, http.MethodGet, "/api/jobs/"+receipt.ID, nil, &finished))
	if finished.State != "succeeded" || finished.Machine == first.Machine || finished.Attempt != first.Attempt+1 {
		t.Fatalf("expected the same job to finish on a peer, got %s attempt %d on %s", finished.State, finished.Attempt, finished.Machine)
	}
	released := false
	for _, copy := range finished.Copies {
		if copy.Attempt == first.Attempt && copy.Machine == first.Machine {
			released = copy.ReleaseConfirmed
		}
	}
	if !released {
		t.Fatal("former worker did not confirm the stopped attempt's release")
	}
	summary, err := runCLI(client.URL, "status", finished.ID, "--full")
	if err != nil || !strings.HasPrefix(string(summary), finished.ID+" succeeded") ||
		strings.Count(string(summary), "\n") != 1 {
		t.Fatalf("job status: %v\n%s", err, summary)
	}
	data, err := runCLI(client.URL, "status", finished.ID, "--history")
	var history scenario.Job
	if err != nil || json.Unmarshal(data, &history) != nil || history.ID != finished.ID ||
		history.Attempt != finished.Attempt || len(history.Copies) != len(finished.Copies) {
		t.Fatalf("job status history: %v\n%s", err, data)
	}
	result := func(endpoint, dest string) ([]byte, error) {
		return runCLI(endpoint, "result", "--out", dest, finished.ID)
	}
	accepted := filepath.Join(root, "accepted")
	if data, err := result(client.URL, accepted); err != nil {
		t.Fatalf("myce result: %v\n%s", err, data)
	}
	if data, err := os.ReadFile(filepath.Join(accepted, "result.txt")); err != nil || string(data) != "resumed:8" {
		t.Fatalf("peer result = %q (%v)", data, err)
	}

	upstream, err := url.Parse(client.URL)
	requireNoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	proxy.ModifyResponse = func(res *http.Response) error {
		if res.Request.Method == http.MethodGet && res.StatusCode == http.StatusOK &&
			strings.HasPrefix(res.Request.URL.Path, "/api/files/blobs/") {
			res.Body.Close()
			res.Body = io.NopCloser(strings.NewReader("resumed:9"))
		}
		return nil
	}
	corrupt := httptest.NewServer(proxy)
	defer corrupt.Close()
	rejected := filepath.Join(root, "rejected")
	if _, err = result(corrupt.URL, rejected); err == nil {
		t.Fatal("client accepted a different digest at the same length")
	}
	if _, err = os.Stat(filepath.Join(rejected, "result.txt")); !os.IsNotExist(err) {
		t.Fatal("client installed a corrupt result", err)
	}
}

func runWorkerCancelScenario(t *testing.T, ctx context.Context, client scenario.Client, runCLI func(string, ...string) ([]byte, error)) {
	// A caller can cancel a running submission even if it lost the submit reply.
	cancellable := scenario.Spec{Name: "cancellable-command", Project: "scenarios", SubmissionKey: "cancel-running"}
	cancellable.Run.Command = []string{"sleep", "300"}
	cancelled, err := client.Submit(ctx, cancellable)
	requireNoError(t, err)
	for {
		job, err := client.GetJobForStatus(ctx, cancelled.ID)
		requireNoError(t, err)
		if job.StartedAt != nil && job.State == "running" {
			break
		}
		if err = waitPause(ctx, 50*time.Millisecond); err != nil {
			t.Fatalf("cancellable job did not start (state %s): %v", job.State, err)
		}
	}
	ack, err := runCLI(client.URL, "cancel", "--project", cancellable.Project, "--key", cancellable.SubmissionKey, "--wait")
	var release struct {
		JobID      string `json:"job_id"`
		State      string `json:"state"`
		Release    string `json:"release"`
		WillNotRun bool   `json:"will_not_run"`
	}
	if err != nil || json.Unmarshal(ack, &release) != nil || release.JobID != cancelled.ID ||
		release.State != "cancelled" || release.Release != "confirmed" || !release.WillNotRun {
		t.Fatalf("cancel by key: %v\n%s", err, ack)
	}
	replay, err := client.Submit(ctx, cancellable)
	if err != nil || replay.ID != cancelled.ID || replay.State != "cancelled" || replay.Attempt != 1 {
		t.Fatalf("cancelled submission replay: %+v (%v)", replay, err)
	}
}

func runWorkerSourceScenario(t *testing.T, client scenario.Client, root string, runCLI func(string, ...string) ([]byte, error)) {
	const document = `project: scenarios
entries:
  stage:
    source: {git: HEAD, paths: [%s]}
    run: {command: [sh, -c, 'snapshot=$(sh run.sh) && printf "%%s\n" "$snapshot" > result.txt']}
    inputs: {input.txt: fixture.txt}
    shared_inputs: {data: {local: fixture.txt}}
    needs: {cpu_cores: 1, memory_gb: 1}
    targets: [{os: %s, arch: %s, platform: cpu}]
    outputs: {result.txt: results}
`
	adapter := filepath.Join(root, "adapter.yaml")
	writeAdapter := func(scope string) {
		requireNoError(t, os.WriteFile(adapter, fmt.Appendf(nil, document, scope, runtime.GOOS, runtime.GOARCH), 0600))
	}
	for path, contents := range map[string]string{
		"run.sh": `set -eu
test -z "${MYCE_TOKEN:-}"
. ./dependency.sh
cat input.txt
printf "\n"
grep -q '"data"' "$MYCE_BINDINGS_FILE"
find . -type f ! -name '.myce-bindings-*' -exec cksum {} \; | sort`,
		"dependency.sh": `test "$(cat input.txt)" = "staged input"`,
		"input.txt":     "source copy",
		"fixture.txt":   "staged input",
	} {
		requireNoError(t, os.WriteFile(filepath.Join(root, path), []byte(contents), 0600))
	}
	for _, args := range [][]string{
		{"init", "-q"},
		{"add", "run.sh", "dependency.sh", "input.txt"},
		{"-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir, cmd.Env = root, []string{"HOME=" + root, "PATH=/usr/bin:/bin"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git fixture: %v\n%s", err, out)
		}
	}
	writeAdapter("run.sh, input.txt")
	out, err := runCLI(client.URL, "portability", "--adapter", "adapter.yaml", "--entry", "stage", "--json")
	if err != nil || !json.Valid(out) {
		t.Fatalf("portability did not return a JSON review: %v\n%s", err, out)
	}
	before, err := os.ReadFile(filepath.Join(root, "adapter.yaml"))
	requireNoError(t, err)
	upstream, err := url.Parse(client.URL)
	requireNoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	readOnly := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/resolve" {
			proxy.ServeHTTP(w, r)
			return
		}
		t.Errorf("spec check sent an unexpected request: %s %s", r.Method, r.URL.Path)
		http.Error(w, "expected read-only resolve", http.StatusBadRequest)
	}))
	defer readOnly.Close()
	out, err = runCLI(readOnly.URL, "spec", "check", "--resolve", "--entry", "stage", "--json", "adapter.yaml")
	var report myce.ResolveReport
	if err != nil || json.Unmarshal(out, &report) != nil || !slices.ContainsFunc(report.Targets, func(t myce.ResolveTarget) bool { return t.Eligible }) {
		t.Fatalf("spec check: %v\n%s", err, out)
	}
	after, err := os.ReadFile(filepath.Join(root, "adapter.yaml"))
	if err != nil || string(before) != string(after) {
		t.Fatal("spec check changed adapter", err)
	}
	smoke := []string{"spec", "check", "--smoke", "--entry", "stage", "adapter.yaml", "--", "sh", "run.sh"}
	if out, err := runCLI("unavailable", smoke...); err == nil || !strings.Contains(string(out), "dependency.sh") {
		t.Fatalf("smoke with missing import: %v\n%s", err, out)
	}
	writeAdapter("run.sh, input.txt, dependency.sh")
	local, err := runCLI("unavailable", smoke...)
	if err != nil {
		t.Fatalf("local smoke: %v\n%s", err, local)
	}
	dest := filepath.Join(root, "adapter-outputs")
	out, err = runCLI(client.URL, "run", "--adapter", "adapter.yaml", "--wait", "--out", dest)
	if err != nil {
		t.Fatalf("run adapter: %v\n%s", err, out)
	}
	if bytes, err := os.ReadFile(filepath.Join(dest, "result.txt")); err != nil || string(bytes) != string(local) {
		t.Fatalf("worker staged tree = %q (%v), local = %q", bytes, err, local)
	}
	t.Run("inline-output", func(t *testing.T) {
		dest := filepath.Join(root, "inline-outputs")
		out, err := runCLI(client.URL, "run", "--out", dest, "--output", "result.txt", "--",
			"sh", "-c", `test -z "$MYCE_TOKEN" && printf done > result.txt && echo final-log`)
		if err != nil || !strings.Contains(string(out), "final-log") {
			t.Fatalf("inline output: %v\n%s", err, out)
		}
		if data, err := os.ReadFile(filepath.Join(dest, "result.txt")); err != nil || string(data) != "done" {
			t.Fatalf("verified inline output = %q (%v)", data, err)
		}
		out, err = runCLI(client.URL, "run", "--wait", "--", "sh", "-c", "echo before-exit; exit 7")
		if exitStatus(err) != 7 || !strings.Contains(string(out), "before-exit") {
			t.Fatalf("command exit and logs: %v\n%s", err, out)
		}
	})

	t.Run("submit-files", func(t *testing.T) {
		job := `name: submit-files
project: scenarios
run: {command: [sh, -c, 'test -z "$MYCE_TOKEN" && cat payload > result.txt']}
inputs: {payload: fixture.txt}
outputs: {result.txt: results}
`
		requireNoError(t, os.WriteFile(filepath.Join(root, "job.yaml"), []byte(job), 0600))
		out, err := runCLI(client.URL, "submit", "job.yaml", "--files-from", root)
		if err != nil {
			t.Fatalf("submit local inputs: %v\n%s", err, out)
		}
		id := strings.TrimSpace(string(out))
		if out, err = runCLI(client.URL, "wait", id); err != nil {
			t.Fatalf("wait for submitted job: %v\n%s", err, out)
		}
		dest := filepath.Join(root, "submitted-outputs")
		if out, err = runCLI(client.URL, "result", id, "--out", dest); err != nil {
			t.Fatalf("fetch submitted result: %v\n%s", err, out)
		}
		if data, err := os.ReadFile(filepath.Join(dest, "result.txt")); err != nil || string(data) != "staged input" {
			t.Fatalf("staged submission result = %q (%v)", data, err)
		}
	})
}

func exitStatus(err error) int {
	var status *exec.ExitError
	if errors.As(err, &status) {
		return status.ExitCode()
	}
	return 0
}

func waitPause(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
