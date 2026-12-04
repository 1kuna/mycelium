package main

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"mycelium/internal/cli"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestStatusJSONQueueCapabilities(t *testing.T) {
	root := t.TempDir()
	q, err := myce.Open(filepath.Join(root, "queue.db"), root, myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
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
			if err != nil {
				t.Fatal(err)
			}
			var status struct {
				QueueCapabilities []string `json:"queue_capabilities"`
			}
			if err := json.Unmarshal([]byte(output), &status); err != nil {
				t.Fatal(err)
			}
			if slices.Contains(status.QueueCapabilities, "paused_start_window_frozen") != tc.frozen {
				t.Fatalf("queue_capabilities = %v, want frozen windows = %t", status.QueueCapabilities, tc.frozen)
			}
		})
	}
}

func TestStatusFullIDsAndOneBasedAttempts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"hyphas":[{"id":"sample-worker","gpu":"cpu","free_memory_gb":0,"availability":"disabled by operator"}],"counts":{"running":1,"waiting":1},"jobs":[{"id":"12345678abcdef","name":"work","project":"p","state":"running","attempt":1,"command_started":true},{"id":"abcdefgh123456","name":"waiting","project":"p","state":"queued","command_started":false}]}`)
	}))
	defer server.Close()
	saved := os.Stdout
	defer func() { os.Stdout = saved }()
	for _, full := range []bool{false, true} {
		f, e := os.CreateTemp(t.TempDir(), "status")
		if e != nil {
			t.Fatal(e)
		}
		os.Stdout = f
		args := []string{"status", "--queue", server.URL, "--token", "test-only"}
		if full {
			args = append(args, "--full")
		}
		if e = cli.Run(args); e != nil {
			t.Fatal(e)
		}
		f.Close()
		data, e := os.ReadFile(f.Name())
		if e != nil {
			t.Fatal(e)
		}
		output := string(data)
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
		if r.URL.Path == "/api/status" {
			fmt.Fprint(w, `{"jobs":[{"id":"private-job","state":"succeeded","spec":{"name":"private","logs":"none"}},{"id":"default-job","state":"queued","spec":{"name":"default"}}]}`)
			return
		}
		fmt.Fprint(w, `[]`)
	}))
	defer server.Close()
	out, _, err := captureUsageOutput(t, []string{"logs", "private-job", "--follow", "--queue", server.URL, "--token", "test-only"})
	if err != nil || !strings.Contains(out, "logs are disabled") {
		t.Fatal(out, err)
	}
}

// Default status for one job has one reason line: its binding reason and next action.
// Evidence, the isolation note and variant rows once
// filled a dozen lines and 700 characters per read (gap 3); --history keeps them.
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
	out := captureJoiningOutput(t, func() error { return cli.Run(append(args, job.ID)) })
	for _, want := range []string{"generation 6 is below accepted generation 7", "myce resume checkpoint-job", "new submission key"} {
		if !strings.Contains(out, want) {
			t.Errorf("status missing %q: %s", want, out)
		}
	}
	out = captureJoiningOutput(t, func() error { return cli.Run(append(args, "--json", job.ID)) })
	var got myce.Job
	if err := json.Unmarshal([]byte(out), &got); err != nil || got.Hold == nil || got.Hold.Kind != "checkpoint_floor_missing" {
		t.Fatalf("JSON status missing checkpoint_floor_missing: %v %s", err, out)
	}
}

func TestStatusJobShowsOneReasonLine(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"waiting-job-0123456789","state":"queued","queued":"2026-11-12T00:00:00Z","isolation":"unsandboxed: evidence-isolation",
"hold":{"kind":"native_qualification","owner":"queue","reason":"its native check abc on host-a is queued","clears":"the native check passes","next":"wait; nothing to do","detail":"evidence-detail"},
"variant_eligibility":[{"extension":"x@1","host":"host-b","reasons":["evidence-variant"]}],
"priority_policy":{"tier":"experiment","selector":"*/*","revision":1},
"deadline_guidance":{"deadline_policy":{"tier":"deadline"},"eta":"unknown","message":"evidence-advisory"},
"spec":{"name":"waiting sample","project":"p","class":"deadline"}}`)
	}))
	defer server.Close()
	read := func(args ...string) string {
		t.Helper()
		saved := os.Stdout
		defer func() { os.Stdout = saved }()
		f, err := os.CreateTemp(t.TempDir(), "status")
		if err != nil {
			t.Fatal(err)
		}
		os.Stdout = f
		if err = cli.Run(append([]string{"status", "--queue", server.URL, "--token", "test-only"}, args...)); err != nil {
			t.Fatal(err)
		}
		f.Close()
		data, err := os.ReadFile(f.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	out := read("waiting-job-0123456789")
	if !strings.Contains(out, "its native check abc on host-a is queued; next: wait; nothing to do") ||
		strings.Count(out, "\n") != 1 || strings.Contains(out, "evidence-") {
		t.Fatalf("expected one state, reason and action: %s", out)
	}
	detail := read("--history", "waiting-job-0123456789")
	for _, want := range []string{"evidence-detail", "evidence-isolation", "evidence-variant"} {
		if !strings.Contains(detail, want) {
			t.Errorf("--history lost %q", want)
		}
	}
}

// Local health findings print before status contacts the queue, so they
// still report this machine's broken service while the queue is down.
func TestStatusReportsLocalHealthDuringQueueOutage(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".local", "share", "mycelium", "worker")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// A Linux unit name no manager on the test host is running.
	config, _ := json.Marshal(myce.ServiceConfig{Role: "worker", Config: filepath.Join(dir, "config.json"),
		Service: filepath.Join(home, "myce-worker@absent-fixture.service"), Detection: myce.Detection{OS: "linux"}})
	if err := os.WriteFile(filepath.Join(dir, "config.json"), config, 0600); err != nil {
		t.Fatal(err)
	}
	binary := devTestBinary(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "status")
	cmd.Env = []string{"HOME=" + home, "PATH=/usr/bin:/bin", "MYCE_QUEUE=http://127.0.0.1:1", "MYCE_TOKEN=fixture"}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "health: worker service:") {
		t.Fatalf("no local health finding before the queue answered: %q %v", line, err)
	}
}

// Replay older queue responses. Preserve the CLI's compact and job views and
// print selected sections exactly as the queue projected them.
func TestStatusJSONWithPreviousQueue(t *testing.T) {
	file, err := os.Open(filepath.Join("testdata", "status-r6.72.1.json.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	unzipped, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Responses map[string]string `json:"responses"`
		Cases     map[string]struct {
			Flags  []string `json:"flags"`
			Stdout string   `json:"stdout"`
		} `json:"cases"`
	}
	if err := json.NewDecoder(unzipped).Decode(&fixture); err != nil {
		t.Fatal(err)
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
	if len(fixture.Cases) < 8 {
		t.Fatalf("fixture has %d cases", len(fixture.Cases))
	}
	for name, tc := range fixture.Cases {
		t.Run(name, func(t *testing.T) {
			args := append([]string{"status", "--json", "--queue", server.URL, "--token", "test-only"}, tc.Flags...)
			output, _, err := captureUsageOutput(t, args)
			if err != nil {
				t.Fatal(err)
			}
			got := strings.ReplaceAll(output, server.URL, "QUEUE_URL")
			want := tc.Stdout
			request := <-requests
			// The CLI no longer projects queue JSON, even when an older queue
			// includes fields the current queue leaves out of a selected section.
			if slices.Contains(tc.Flags, "--sections") {
				want = fixture.Responses[request]
			}
			if strings.TrimSpace(got) != strings.TrimSpace(want) {
				t.Errorf("myce status --json %v\n got: %.600s\nwant: %.600s", tc.Flags, got, want)
			}
		})
	}
}
