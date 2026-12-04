package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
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
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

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
			// We join each subprocess. Race reports still fail the command;
			// omit the runtime's one-second sleep on every successful exit.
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
		case "npm-variant":
			runWorkerVariantScenario(t, client, root, runCLI, true)
		default:
			t.Fatalf("unknown dev worker scenario %q", scenarioName)
		}
		return
	}
	for _, scenarioName := range []string{"checkpoint-move", "source-staging", "cancel-by-key"} {
		t.Run(scenarioName, func(t *testing.T) { runDevWorkerScenario(t, scenarioName) })
	}
	t.Run("npm-variant", func(t *testing.T) {
		for _, tool := range []string{"node", "npm"} {
			if _, err := exec.LookPath(tool); err != nil {
				t.Skipf("%s required for a real frozen npm install", tool)
			}
		}
		runDevWorkerScenario(t, "npm-variant")
	})
}

func runDevWorkerScenario(t *testing.T, scenarioName string) {
	helper, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	module, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	binary := devTestBinary(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "dev", "--", helper, "-test.run=^TestScenarioWorker$")
	root := t.TempDir()
	cmd.Dir = root
	path := "/usr/bin:/bin"
	if scenarioName == "npm-variant" {
		path = os.Getenv("PATH")
	}
	cmd.Env = []string{
		"HOME=" + root, "TMPDIR=" + root, "PATH=" + path, "GORACE=atexit_sleep_ms=0",
		"TEST_MYCE_WORKER_SCENARIO=" + scenarioName, "TEST_MYCE_SCENARIO_PYTHON=" + python,
		"TEST_MYCE_SCENARIO_MODULE=" + module, "TEST_MYCE_SCENARIO_BINARY=" + binary,
	}
	cmd.WaitDelay = 5 * time.Second
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	started := time.Now()
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("dev worker scenario: %v\n%s", err, data)
	}
	t.Logf("dev worker scenario completed in %s", time.Since(started).Round(time.Millisecond))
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
	if err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
	var first *scenario.Job
	for {
		first, err = client.GetJobForStatus(ctx, receipt.ID)
		if err != nil {
			t.Fatal(err)
		}
		var logs []struct {
			Text string `json:"text"`
		}
		if err = client.Call(ctx, http.MethodGet, "/api/jobs/"+receipt.ID+"/logs", nil, &logs); err != nil {
			t.Fatal(err)
		}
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
		if err = waitPause(ctx, 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	health, err := runCLI(client.URL, "host", "status", "dev-host")
	var activeHost struct {
		Healthy   bool `json:"healthy"`
		Quiescent bool `json:"quiescent"`
	}
	if err != nil || json.Unmarshal(health, &activeHost) != nil || !activeHost.Healthy || activeHost.Quiescent {
		t.Fatalf("host status should show the running attempt: %v\n%s", err, health)
	}
	dependent := scenario.Spec{Name: "pending", Project: "scenarios",
		After: &scenario.PieceDependency{Job: receipt.ID, Outputs: map[string]string{"upstream.txt": "result.txt"}}}
	dependent.Run.Command = []string{"true"}
	source, err := json.Marshal(dependent)
	if err != nil {
		t.Fatal(err)
	}
	specPath := filepath.Join(root, "pending.json")
	if err := os.WriteFile(specPath, source, 0600); err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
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
		strings.Count(string(data), receipt.ID+" succeeded\n") != 1 {
		t.Fatalf("wait should report the moved job once: %v\n%s", err, data)
	}
	var finished scenario.Job
	if err = client.Call(ctx, http.MethodGet, "/api/jobs/"+receipt.ID, nil, &finished); err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
	for {
		job, err := client.GetJobForStatus(ctx, cancelled.ID)
		if err != nil {
			t.Fatal(err)
		}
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
	for _, tc := range []struct{ kind, document string }{
		{
			"adapter",
			fmt.Sprintf(`project: scenarios
entries:
  stage:
    source: {directory: source}
    run: {command: [sh, run.sh]}
    inputs: {input.txt: fixture.txt}
    needs: {cpu_cores: 1, memory_gb: 1}
    targets: [{os: %s, arch: %s, platform: cpu}]
    outputs: {result.txt: results}
`, runtime.GOOS, runtime.GOARCH),
		},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			source := filepath.Join(root, "source")
			if err := os.MkdirAll(source, 0700); err != nil {
				t.Fatal(err)
			}
			for path, contents := range map[string]string{
				"source/run.sh":   `test -z "$MYCE_TOKEN" && cat input.txt > result.txt`,
				"fixture.txt":     "staged input",
				tc.kind + ".yaml": tc.document,
			} {
				if err := os.WriteFile(filepath.Join(root, path), []byte(contents), 0600); err != nil {
					t.Fatal(err)
				}
			}
			for _, args := range [][]string{
				{"spec", "check", "--resolve", "--entry", "stage", "--json", "adapter.yaml"},
				{"portability", "--adapter", "adapter.yaml", "--entry", "stage", "--json"},
			} {
				out, err := runCLI(client.URL, args...)
				if err != nil || !json.Valid(out) {
					t.Fatalf("%s did not return a JSON review: %v\n%s", args[0], err, out)
				}
			}
			before, err := os.ReadFile(filepath.Join(root, "adapter.yaml"))
			if err != nil {
				t.Fatal(err)
			}
			upstream, err := url.Parse(client.URL)
			if err != nil {
				t.Fatal(err)
			}
			proxy := httputil.NewSingleHostReverseProxy(upstream)
			readOnly := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/api/ping" || r.Method == http.MethodPost && r.URL.Path == "/api/resolve" {
					proxy.ServeHTTP(w, r)
					return
				}
				t.Errorf("doctor sent an unexpected request: %s %s", r.Method, r.URL.Path)
				http.Error(w, "expected read-only diagnosis", http.StatusBadRequest)
			}))
			defer readOnly.Close()
			out, err := runCLI(readOnly.URL, "doctor", "--project", "--adapter", "adapter.yaml", "--json")
			var report struct{ State string }
			if err != nil || json.Unmarshal(out, &report) != nil || report.State != "ready" {
				t.Fatalf("project doctor: %v\n%s", err, out)
			}
			after, err := os.ReadFile(filepath.Join(root, "adapter.yaml"))
			if err != nil || string(before) != string(after) {
				t.Fatal("doctor changed adapter", err)
			}
			dest := filepath.Join(root, tc.kind+"-outputs")
			out, err = runCLI(client.URL, "run", "--adapter", "adapter.yaml", "--wait", "--out", dest)
			if err != nil {
				t.Fatalf("run %s: %v\n%s", tc.kind, err, out)
			}
			if bytes, err := os.ReadFile(filepath.Join(dest, "result.txt")); err != nil || string(bytes) != "staged input" {
				t.Fatalf("%s staged result = %q (%v)", tc.kind, bytes, err)
			}
		})
	}
	t.Run("removed-authoring", func(t *testing.T) {
		for _, tc := range []struct {
			args []string
			want string
		}{
			{[]string{"run", "--profile", "old"}, "flag provided but not defined"},
			{[]string{"adapter", "convert", "--profile", "old"}, "flag provided but not defined"},
			{[]string{"extension", "init", "obsolete"}, "unknown extension command"},
		} {
			if out, err := runCLI(client.URL, tc.args...); err == nil || !strings.Contains(string(out), tc.want) {
				t.Fatalf("%v: expected generic command or flag failure: %v\n%s", tc.args, err, out)
			}
		}
	})

	runWorkerVariantScenario(t, client, root, runCLI, false)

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
		if err := os.WriteFile(filepath.Join(root, "job.yaml"), []byte(job), 0600); err != nil {
			t.Fatal(err)
		}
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

func runWorkerVariantScenario(t *testing.T, client scenario.Client, root string, runCLI func(string, ...string) ([]byte, error), npm bool) {
	run := func(t *testing.T, sidecar bool) {
		var helpers string
		if err := os.MkdirAll(filepath.Join(root, "source"), 0700); err != nil {
			t.Fatal(err)
		}
		files := map[string]string{
			"source/reference.txt": "qualified output",
		}
		var environments, binding string
		command := `[sh, -ec, 'test -z "$MYCE_TOKEN" && cat "{extension}/reference.txt" > result.txt']`
		check := `[sh, -ec, 'cat "$MYCE_CHECK_INPUT" > "$MYCE_CHECK_OUTPUT"']`
		if npm {
			files["source/package.json"] = `{"name":"fixture","version":"1.0.0"}`
			files["source/package-lock.json"] = `{"name":"fixture","version":"1.0.0","lockfileVersion":3,"packages":{"":{"name":"fixture","version":"1.0.0"}}}`
			files["source/run.cjs"] = `if (process.env.MYCE_TOKEN) process.exit(1); require("node:fs").writeFileSync("result.txt", "qualified output")`
			files["source/check.cjs"] = `const fs = require("node:fs");
if (fs.realpathSync("../node_modules") !== fs.realpathSync(process.env.NODE_PATH)) process.exit(1);
fs.copyFileSync(process.env.MYCE_CHECK_INPUT,process.env.MYCE_CHECK_OUTPUT)`
			environments = "\n        environments: {app: {backend: npm, lock_file: package-lock.json}}"
			binding = "\n            environment: app"
			command = "[node, '{extension}/run.cjs']"
			check = "[node, '{extension}/check.cjs']"
		}
		if sidecar {
			packages := http.NewServeMux()
			packages.Handle("/first.tgz", workerNPMTarball(t, "qualified"))
			packages.Handle("/second.tgz", workerNPMTarball(t, " output"))
			registry := httptest.NewServer(packages)
			t.Cleanup(registry.Close)
			for _, name := range []string{"first", "second"} {
				dir := filepath.Join("source", name)
				if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
					t.Fatal(err)
				}
				files[filepath.Join(dir, "package.json")] = `{"name":"fixture","version":"1.0.0","dependencies":{"fixture-esm":"1.0.0"}}`
				files[filepath.Join(dir, "package-lock.json")] = fmt.Sprintf(`{"name":"fixture","version":"1.0.0","lockfileVersion":3,"packages":{"":{"name":"fixture","version":"1.0.0","dependencies":{"fixture-esm":"1.0.0"}},"node_modules/fixture-esm":{"version":"1.0.0","resolved":%q}}}`, registry.URL+"/"+name+".tgz")
			}
			files["source/sidecar.mjs"] = `import { value } from "fixture-esm";
import { writeFileSync } from "node:fs";
if (process.env.MYCE_TOKEN) process.exit(1);
writeFileSync(process.argv[2], value);
setInterval(() => {}, 1000);`
			environments = `
        environments:
          first: {backend: npm, lock_file: first/package-lock.json}
          second: {backend: npm, lock_file: second/package-lock.json}`
			binding = ""
			check = `[sh, -ec, 'cat "$MYCE_CHECK_INPUT" > "$MYCE_CHECK_OUTPUT"']`
			helpers = `
          sidecars:
            - name: first
              environment: first
              command: [node, '{extension}/sidecar.mjs', first-ready]
            - name: second
              environment: second
              command: [node, '{extension}/sidecar.mjs', second-ready]`
			command = `[sh, -ec, 'for i in $(seq 1 10); do if test -s first-ready && test -s second-ready; then cat first-ready second-ready > result.txt; exit; fi; sleep 1; done; exit 1']`
		}
		files["variant.yaml"] = fmt.Sprintf(`project: scenarios
entries:
  qualified:
    source: {directory: source}
    advanced:
      isolation: unsandboxed
      reason: Disposable test with synthetic source and no credentials
    outputs: {result.txt: results}
    variants:
      - target: {os: %s, arch: %s, platform: fake}
        needs: {memory_gb: 1, host_memory_gb: 1}%s
        execution:
          main:%s
            command: %s%s
        checks:
          qualification: %s
        baselines:
          extension:qualified: {input: reference.txt, output: reference.txt, measure: exact, native: synthetic, variation: exact}
`, runtime.GOOS, runtime.GOARCH, environments, binding, command, helpers, check)
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
		}
		out, err := runCLI(client.URL, "portability", "--adapter", "variant.yaml", "--json")
		if err != nil || !json.Valid(out) || !strings.Contains(string(out), "frozen registration required") {
			t.Fatalf("variant advice before registration: %v\n%s", err, out)
		}
		dest := t.TempDir()
		out, err = runCLI(client.URL, "run", "--adapter", "variant.yaml", "--out", dest)
		if err != nil {
			seen := map[string]bool{}
			for _, match := range regexp.MustCompile(`([0-9a-f]{32}) (?:submitted:|\(attempt [0-9]+\))`).FindAllSubmatch(out, -1) {
				id := string(match[1])
				if seen[id] {
					continue
				}
				seen[id] = true
				logs, logErr := runCLI(client.URL, "logs", id)
				t.Logf("variant job %s logs (%v):\n%s", id, logErr, logs)
			}
			t.Fatalf("qualify and run variant: %v\n%s", err, out)
		}
		if data, err := os.ReadFile(filepath.Join(dest, "result.txt")); err != nil || string(data) != "qualified output" {
			t.Fatalf("qualified variant result = %q (%v)", data, err)
		}
	}
	t.Run("qualified-variant", func(t *testing.T) { run(t, false) })
	if npm {
		t.Run("sidecar-only-npm", func(t *testing.T) { run(t, true) })
	}
}

func workerNPMTarball(t *testing.T, value string) http.Handler {
	t.Helper()
	var archive bytes.Buffer
	compressed := gzip.NewWriter(&archive)
	files := tar.NewWriter(compressed)
	for name, body := range map[string]string{
		"package/package.json": `{"name":"fixture-esm","version":"1.0.0","type":"module","exports":"./index.js"}`,
		"package/index.js":     fmt.Sprintf("export const value = %q;", value),
	} {
		if err := files.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(files, body); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(files.Close(), compressed.Close()); err != nil {
		t.Fatal(err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(archive.Bytes())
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
