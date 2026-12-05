package main

import (
	"bufio"
	"compress/gzip"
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

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func TestStatusJSONQueueCapabilities(t *testing.T) {
	root := t.TempDir()
	q, err := myce.Open(filepath.Join(root, "queue.db"), root, myce.RealClock{})
	requireNoError(t, err)
	t.Cleanup(func() { q.Close() })
	requireNoError(t, q.Tick())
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
	text, _, err := captureUsageOutput(t, []string{"status", "--queue", current.URL, "--token", "test-only", "--sections", "idle"})
	requireNoError(t, err)
	if !strings.Contains(text, "placement plan age: ") {
		t.Fatalf("idle status lacks placement plan age: %s", text)
	}
}

func TestStatusFullIDsAndOneBasedAttempts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"hyphas":[{"id":"sample-worker","gpu":"cpu","free_memory_gb":0,"availability":"disabled by operator"}],"counts":{"running":1,"waiting":1},"jobs":[{"id":"12345678abcdef","name":"work","project":"p","state":"running","attempt":1,"command_started":true},{"id":"abcdefgh123456","name":"waiting","project":"p","state":"queued","command_started":false}]}`)
	}))
	defer server.Close()
	for _, full := range []bool{false, true} {
		args := []string{"status", "--queue", server.URL, "--token", "test-only"}
		if full {
			args = append(args, "--full")
		}
		output, _, err := captureUsageOutput(t, args)
		requireNoError(t, err)
		if strings.Contains(output, "12345678abcdef") != full {
			t.Fatal(output)
		}
		if !strings.Contains(output, "disabled by operator") {
			t.Fatal(output)
		}
		if !strings.Contains(output, "running · attempt 1") || strings.Contains(output, "attempt 0") {
			t.Fatal(output)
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
	job.Hold = &myce.Hold{Kind: "needs_owner", Reason: job.Pause.CheckpointFloor.Error(),
		Next: "myce resume checkpoint-job after restoring the checkpoint, or submit with a new submission key"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(job)
	}))
	defer server.Close()
	args := []string{"status", "--queue", server.URL, "--token", "test-only"}
	out := captureJoiningOutput(t, func() error { return cli.Run(append(args, job.ID)) })
	for _, want := range []string{"generation 6 is below accepted generation 7", "myce resume checkpoint-job", "new submission key"} {
		if !strings.Contains(out, want) {
			t.Errorf("status missing %q: %s", want, out)
		}
	}
	out = captureJoiningOutput(t, func() error { return cli.Run(append(args, "--json", job.ID)) })
	var got myce.Job
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.Hold == nil || got.Hold.Kind != "needs_owner" {
		t.Fatalf("JSON status missing needs_owner: %v %s", err, out)
	}
}

func TestStatusJobShowsOneReasonLine(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"waiting-job-0123456789","state":"queued","queued":"2026-11-12T00:00:00Z","isolation":"unsandboxed: evidence-isolation",
"hold":{"kind":"needs_owner","owner":"operator","reason":"host-a is disabled for maintenance","clears":"the host is on","next":"operator: run myce host resume host-a when maintenance is done","detail":"evidence-detail"},
"priority_policy":{"tier":"experiment","selector":"*/*","revision":1},
"spec":{"name":"waiting sample","project":"p","class":"deadline"}}`)
	}))
	defer server.Close()
	read := func(args ...string) string {
		t.Helper()
		args = append([]string{"status", "--queue", server.URL, "--token", "test-only"}, args...)
		return captureJoiningOutput(t, func() error { return cli.Run(args) })
	}
	out := read("waiting-job-0123456789")
	if !strings.Contains(out, "host-a is disabled for maintenance; next: operator: run myce host resume host-a when maintenance is done; evidence-detail") ||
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

func TestStatusAdviceWithR674Queue(t *testing.T) {
	// r6.74 projects maintenanceHold.Next into compact rows and keeps
	// Hold.Next in per-job, sections and full-history documents.
	const old = "operator: run myce exclude remove host=example when maintenance is done"
	const want = "operator: use the owner API to remove exclusion host=example when maintenance is done"
	job := fmt.Sprintf(`{"id":"waiting-job","state":"queued","hold":{"kind":"host_disabled","reason":"host is disabled for planned maintenance","next":%q},"spec":{"name":"example"}}`, old)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RequestURI() {
		case "/api/status":
			fmt.Fprintf(w, `{"hyphas":[],"jobs":[{"id":"waiting-job","state":"queued","reason":"host is disabled for planned maintenance","next":%q}]}`, old)
		case "/api/jobs/waiting-job?view=status", "/api/jobs/waiting-job":
			fmt.Fprint(w, job)
		case "/api/status?compact_evidence=true&sections=jobs", "/api/status?detail=full&jobs=all":
			fmt.Fprintf(w, `{"hyphas":[],"jobs":[%s]}`, job)
		default:
			t.Errorf("unexpected request %s", r.URL.RequestURI())
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	for name, flags := range map[string][]string{
		"compact text": nil,
		"compact JSON": {"--json"},
		"job text":     {"waiting-job"},
		"job JSON":     {"--json", "waiting-job"},
		"job history":  {"--history", "waiting-job"},
		"job sections": {"--json", "--sections", "jobs"},
		"JSON history": {"--json", "--history", "--jobs", "all"},
		"text history": {"--history", "--jobs", "all"},
	} {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"status", "--queue", server.URL, "--token", "test-only"}, flags...)
			out, _, err := captureUsageOutput(t, args)
			requireNoError(t, err)
			if !strings.Contains(out, want) || strings.Contains(out, "myce exclude remove") {
				t.Errorf("expected adapted advice, got %s", out)
			}
		})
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

func TestStatusJSONWithPreviousQueue(t *testing.T) {
	file, err := os.Open(filepath.Join("testdata", "status-r6.72.1.json.gz"))
	requireNoError(t, err)
	defer file.Close()
	unzipped, err := gzip.NewReader(file)
	requireNoError(t, err)
	var fixture struct {
		Responses map[string]string `json:"responses"`
		Cases     map[string]struct {
			Flags  []string `json:"flags"`
			Stdout string   `json:"stdout"`
		} `json:"cases"`
	}
	requireNoError(t, json.NewDecoder(unzipped).Decode(&fixture))
	requireNoError(t, unzipped.Close())
	if len(fixture.Cases) < 8 {
		t.Fatalf("fixture has %d cases", len(fixture.Cases))
	}
	requests := make(chan string, len(fixture.Cases))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.RequestURI()
		body, ok := fixture.Responses[r.URL.RequestURI()]
		if !ok {
			t.Errorf("unrecorded request %s", r.URL.RequestURI())
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
	defer server.Close()
	for name, tc := range fixture.Cases {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"status", "--json", "--queue", server.URL, "--token", "test-only"}, tc.Flags...)
			output, _, err := captureUsageOutput(t, args)
			requireNoError(t, err)
			got := strings.ReplaceAll(output, server.URL, "QUEUE_URL")
			want := tc.Stdout
			request := <-requests
			if slices.Contains(tc.Flags, "--sections") {
				want = fixture.Responses[request]
			}
			if strings.TrimSpace(got) != strings.TrimSpace(want) {
				t.Errorf("myce status --json %v\n got: %.600s\nwant: %.600s", tc.Flags, got, want)
			}
		})
	}
}
