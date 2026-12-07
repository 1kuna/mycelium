package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/command"
	"mycelium/internal/myce"
)

func TestStatusJSONQueueCapabilities(t *testing.T) {
	root := t.TempDir()
	q, err := myce.Open(filepath.Join(root, "queue.db"), root, myce.RealClock{})
	requireNoError(t, err)
	t.Cleanup(func() { q.Close() })
	current := httptest.NewServer(myce.API{Queue: q, Token: "test-only"}.Handler())
	defer current.Close()
	older := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"hyphas":[]}`)
	}))
	defer older.Close()
	frozenOnly := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"hyphas":[],"queue_capabilities":["paused_start_window_frozen"]}`)
	}))
	defer frozenOnly.Close()
	for _, tc := range []struct {
		name, queue string
		flags       []string
		frozen      bool
	}{
		{name: "compact", queue: current.URL, frozen: true},
		{name: "sections", queue: current.URL, flags: []string{"--sections", "machines"}, frozen: true},
		{name: "idle", queue: current.URL, flags: []string{"--sections", "idle"}, frozen: true},
		{name: "full", queue: current.URL, flags: []string{"--history"}, frozen: true},
		{name: "legacy frozen windows", queue: frozenOnly.URL, frozen: true},
		{name: "legacy compact", queue: older.URL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"status", "--json", "--queue", tc.queue, "--token", "test-only"}, tc.flags...)
			output, _, err := captureUsageOutput(t, args)
			requireNoError(t, err)
			var status struct {
				QueueCapabilities []string `json:"queue_capabilities"`
			}
			requireNoError(t, json.Unmarshal([]byte(output), &status))
			if slices.Contains(status.QueueCapabilities, "paused_start_window_frozen") != tc.frozen {
				t.Fatalf("queue_capabilities = %v, want frozen windows = %t", status.QueueCapabilities, tc.frozen)
			}
		})
	}
}

func TestStatusDefaultIsStateSentenceAndAction(t *testing.T) {
	for _, tc := range []struct{ document, want string }{
		{`{"hyphas":[{"id":"a","gpu":"cpu","availability":"available for work"},{"id":"b","gpu":"cpu","availability":"disabled by operator"}],"counts":{"running":1},
"jobs":[{"id":"run-0123","name":"work","project":"p","state":"running","attempt":1}]}`,
			"ok: 1 running, 0 waiting, 0 paused; 1 of 2 hyphae available.\nnext: none\n"},
		{`{"hyphas":[],"counts":{"waiting":1},"jobs":[{"id":"held-0123","state":"queued","reason":"no hypha has  a cuda GPU","next":"add needs.platform: [cuda, cpu]"}],"alert_groups":[{"kind":"x","count":2}]}`,
			"attention: 0 running, 1 waiting, 0 paused; 0 of 0 hyphae available; job held-0123 queued: no hypha has a cuda GPU.\nnext: add needs.platform: [cuda, cpu]\n"},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, tc.document)
		}))
		out, _, err := captureUsageOutput(t, []string{"status", "--queue", server.URL, "--token", "test-only"})
		server.Close()
		if err != nil || out != tc.want {
			t.Errorf("status = %q (%v), want %q", out, err, tc.want)
		}
	}
}

func TestLogsNoneOperatorOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/jobs/private-job" {
			fmt.Fprint(w, `{"id":"private-job","state":"succeeded","spec":{"logs":"none"}}`)
			return
		}
		t.Errorf("unexpected request for disabled logs: %s", r.URL.Path)
	}))
	defer server.Close()
	out, _, err := captureUsageOutput(t, []string{"logs", "private-job", "--follow", "--queue", server.URL, "--token", "test-only"})
	if err != nil || !strings.Contains(out, "logs are disabled") {
		t.Fatal(out, err)
	}
}

func TestStatusJobShowsMissingCheckpointFloor(t *testing.T) {
	job := myce.Job{ID: "checkpoint-job", State: "paused", Pause: &myce.JobPause{
		CheckpointFloor: &myce.CheckpointFloorMissing{Required: 7, Observed: 6},
	}}
	job.Hold = myce.JobHold(&job)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(job)
	}))
	defer server.Close()
	args := []string{"status", "--queue", server.URL, "--token", "test-only"}
	out := captureJoiningOutput(t, func() error { return command.Run(append(args, job.ID)) })
	for _, want := range []string{"generation 6 is below accepted generation 7", "myce resume checkpoint-job", "new submission key"} {
		if !strings.Contains(out, want) {
			t.Errorf("status missing %q: %s", want, out)
		}
	}
	out = captureJoiningOutput(t, func() error { return command.Run(append(args, "--json", job.ID)) })
	var got myce.Job
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.Hold == nil || got.Hold.Kind != "checkpoint_floor_missing" {
		t.Fatalf("JSON status missing checkpoint_floor_missing: %v %s", err, out)
	}
}

func TestStatusJobShowsOneReasonLine(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"waiting-job-0123456789","state":"queued","queued":"2026-11-12T00:00:00Z","isolation":"unsandboxed: evidence-isolation",
"hold":{"kind":"host_disabled","owner":"queue","reason":"host-a is disabled for maintenance","clears":"the host is on","next":"operator: run myce host resume host-a when maintenance is done","detail":"evidence-detail"},
"priority_policy":{"tier":"experiment","selector":"*/*","revision":1},
"spec":{"name":"waiting sample","project":"p","class":"deadline"}}`)
	}))
	defer server.Close()
	read := func(args ...string) string {
		t.Helper()
		args = append([]string{"status", "--queue", server.URL, "--token", "test-only"}, args...)
		return captureJoiningOutput(t, func() error { return command.Run(args) })
	}
	out := read("waiting-job-0123456789")
	if !strings.Contains(out, "host-a is disabled for maintenance: evidence-detail; next: operator: run myce host resume host-a when maintenance is done") ||
		strings.Count(out, "\n") != 1 || strings.Contains(out, "evidence-isolation") {
		t.Fatalf("expected one state, reason and action: %s", out)
	}
	detail := read("--history", "waiting-job-0123456789")
	for _, want := range []string{"evidence-detail", "evidence-isolation"} {
		if !strings.Contains(detail, want) {
			t.Errorf("--history lost %q", want)
		}
	}
}

func TestStatusReportsLocalHealthDuringQueueOutage(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".local", "share", "mycelium", "worker")
	requireNoError(t, os.MkdirAll(dir, 0700))
	config, _ := json.Marshal(myce.ServiceConfig{Role: "worker", Config: filepath.Join(dir, "config.json"),
		Service: filepath.Join(home, "myce-worker@absent-fixture.service"), Detection: myce.Detection{OS: "linux"}})
	requireNoError(t, os.WriteFile(filepath.Join(dir, "config.json"), config, 0600))
	binary := devTestBinary(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "status")
	cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin", "MYCE_QUEUE=http://127.0.0.1:1", "MYCE_TOKEN=fixture"}
	stdout, err := cmd.StdoutPipe()
	requireNoError(t, err)
	requireNoError(t, cmd.Start())
	defer cmd.Process.Kill()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "health: worker service:") {
		t.Fatalf("no local health finding before the queue answered: %q %v", line, err)
	}
}
