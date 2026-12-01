package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestCLIHelp(t *testing.T) {
	help, _, err := captureUsageOutput(t, []string{"help"})
	if err != nil {
		t.Fatal(err)
	}
	var commands []string
	for _, line := range strings.Split(help, "\n") {
		if strings.HasPrefix(line, "  ") {
			commands = append(commands, strings.Fields(line)[0])
		}
	}
	if got := strings.Join(commands, " "); got != "join leave run status wait result cancel" {
		t.Fatalf("unexpected command list: %s", got)
	}
	for _, args := range [][]string{{"resolve-native", "--help"}, {"resolve-custodian-startup", "--help"}, {"gpu-telemetry-client", "--help"}, {"detect", "--help"}} {
		_, help, err := captureUsageOutput(t, args)
		if !strings.Contains(help, "Usage") {
			t.Fatalf("%s is no longer callable: %v", args[0], err)
		}
	}
	for _, command := range []string{"status", "logs"} {
		_, help, _ := captureUsageOutput(t, []string{command, "--help"})
		option := "-full"
		if command == "logs" {
			option = "-follow"
		}
		for _, want := range []string{"Usage of myce " + command, "-queue", "-token", "-joining-file", option} {
			if !strings.Contains(help, want) {
				t.Fatalf("%s help omits %s: %s", command, want, help)
			}
		}
		if strings.Contains(help, "-nas") || strings.Contains(help, "-listen") || strings.Contains(help, "-memory-gb") {
			t.Fatalf("%s help includes unrelated flags: %s", command, help)
		}
	}
}

const devTestTimeout = 60 * time.Second

func wait(t *testing.T, ctx context.Context, f func() bool) {
	t.Helper()
	for {
		if f() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: dev job condition not met within %s: %v", t.Name(), devTestTimeout, ctx.Err())
		case <-time.After(30 * time.Millisecond):
		}
	}
}
func readLogs(t *testing.T, ctx context.Context, c myce.Client, id string) string {
	t.Helper()
	var ls []myce.Log
	if err := c.Call(ctx, "GET", "/api/jobs/"+id+"/logs", nil, &ls); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, l := range ls {
		b.WriteString(l.Text)
	}
	return b.String()
}

func TestDevModelEndToEnd(t *testing.T) {
	c := startDevModelFixture(t, currentTestStateRoot(t))
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	call := func(phase string) {
		status, body, err := callDevModelFixture(ctx, c)
		if err != nil || status != http.StatusOK || !strings.Contains(string(body), "fake answer") {
			t.Fatalf("%s: %s", phase, devModelFixtureDiagnostic(t.Context(), c, status, body, err))
		}
	}
	var s myce.Snapshot
	if e := c.Call(ctx, "GET", "/api/status", nil, &s); e != nil {
		t.Fatal(e)
	}
	if len(s.LoadedModels) != 0 {
		t.Fatal("model was already loaded")
	}
	call("first model call")
	if e := c.Call(ctx, "GET", "/api/status", nil, &s); e != nil {
		t.Fatal(e)
	}
	// A successful answer requires a ready engine. Do not race its one-second
	// idle expiry with a second HTTP request; exact ready/idle status is covered
	// by TestModelReadyIdleReloadStatusFakeClock.
	wait(t, ctx, func() bool {
		if e := c.Call(ctx, "GET", "/api/status", nil, &s); e != nil {
			t.Fatal(e)
		}
		return len(s.LoadedModels) == 0
	})
	call("model call after idle unload")
	if e := c.Call(ctx, "GET", "/api/status", nil, &s); e != nil {
		t.Fatal(e)
	}
	// The previous unloaded status followed by another successful answer proves
	// the real CLI worker reloaded; no transient post-call status window needed.
	t.Log("real myce dev: unloaded model loaded on first OpenAI call, answered, unloaded after idle, and loaded again for second call")
}

func TestDevModelEndToEndLoadDiagnostic(t *testing.T) {
	dir := currentTestStateRoot(t)
	const marker = "private-fixture-model-path"
	// Force the real worker's fake model load to fail when preparation
	// opens the deliberately absent weights. The worker's raw error
	// contains the private path. The test diagnostic uses the safe status report.
	model := filepath.Join(dir, marker)
	config := filepath.Join(dir, "models.yaml")
	catalog := fmt.Sprintf("models:\n- name: dev-model\n  engine: fake\n  path: %q\n  memory_gb: 1\n  platforms: [fake]\n  size_bytes: 1\n  sha256: %q\n", model, strings.Repeat("0", 64))
	if err := os.WriteFile(config, []byte(catalog), 0600); err != nil {
		t.Fatal(err)
	}
	c := startDevModelFixture(t, dir, "--model-config", config)
	ctx, cancel := context.WithTimeout(t.Context(), devTestTimeout)
	defer cancel()
	status, body, err := callDevModelFixture(ctx, c)
	diagnostic := devModelFixtureDiagnostic(ctx, c, status, body, err)
	// The queue can retire a failed slot by the time status is read. The
	// call outcome and the worker's copy report survive that boundary.
	for _, want := range []string{"HTTP 503", "queue rejected the pending call: model load failed", "worker model server advertised=true", "preparation copy=paused", "model copy failed"} {
		if !strings.Contains(diagnostic, want) {
			t.Fatalf("model load diagnostic missing %q: %s", want, diagnostic)
		}
	}
	for _, private := range []string{dir, marker, c.Token} {
		if strings.Contains(diagnostic, private) {
			t.Fatal("model load diagnostic disclosed private fixture data")
		}
	}
}

func startDevModelFixture(t *testing.T, dir string, extra ...string) myce.Client {
	t.Helper()
	const token = "model-test-token"
	// Model loading and idle release still run for real; only check-ins are faster.
	args := []string{"dev", "--heartbeat", "50ms", "--environment-cache-bytes", "1073741824", "--listen", "127.0.0.1:0", "--db", filepath.Join(dir, "db"), "--checkpoints", filepath.Join(dir, "checkpoints"), "--workers", "1", "--model-idle", "1s"}
	cmd := exec.Command(devTestBinary(t), append(args, extra...)...)
	cmd.Env = append(os.Environ(), "MYCE_TOKEN="+token)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal("dev model startup pipe:", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal("dev model startup:", sanitizeSmokeEvidence(err.Error(), dir, token))
	}
	lines := make(chan string, 1)
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		scan := bufio.NewScanner(stdout)
		scan.Scan()
		lines <- scan.Text()
		_, _ = io.Copy(io.Discard, stdout)
	}()
	done := make(chan error, 1)
	go func() {
		<-drained
		done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("dev model process: %v", err)
			}
		case <-time.After(devTestTimeout):
			_ = cmd.Process.Kill()
			<-done
			t.Error("dev model shutdown timeout")
		}
		if t.Failed() {
			// Extract fixed event outcomes to keep paths, credentials, and
			// arbitrary upstream errors out of the failure log.
			for _, line := range strings.Split(stderr.String(), "\n") {
				if strings.Contains(line, "event=slow_launch_authorization path=/api/workers/launch ") {
					switch {
					case strings.HasSuffix(line, " ok=true"):
						t.Log("sampled worker launch authorization: accepted")
					case strings.HasSuffix(line, " ok=false"):
						t.Log("sampled worker launch authorization: refused")
					}
				}
				if strings.Contains(line, "worker model server: ") {
					t.Log("worker model server reported a startup or serving error")
				}
			}
		}
	})
	select {
	case line := <-lines:
		parts := strings.Fields(line)
		if len(parts) < 3 || !strings.HasPrefix(line, "Mycelium dev: http://127.0.0.1:") {
			t.Fatal("dev model startup: missing loopback queue announcement")
		}
		return myce.Client{URL: parts[2], Token: token, HTTP: &http.Client{Timeout: devTestTimeout}}
	case <-time.After(devTestTimeout):
		t.Fatal("dev model startup timeout")
	}
	return myce.Client{}
}

func callDevModelFixture(ctx context.Context, c myce.Client) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL+"/v1/chat/completions", strings.NewReader(`{"model":"dev-model","messages":[{"role":"user","content":"hello"}]}`))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("X-Myce-Project", "test")
	req.Header.Set("X-Myce-Priority", "production")
	res, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	return res.StatusCode, body, err
}

func devModelFixtureDiagnostic(ctx context.Context, c myce.Client, status int, body []byte, callErr error) string {
	var diagnostic strings.Builder
	var problem struct {
		Error struct{ Message string }
	}
	_ = json.Unmarshal(body, &problem)
	fmt.Fprintf(&diagnostic, "HTTP %d", status)
	switch {
	case callErr != nil:
		fmt.Fprintf(&diagnostic, " call transport/body error (%T)", callErr)
	case problem.Error.Message == "model load failed":
		diagnostic.WriteString(" queue rejected the pending call: model load failed")
	case problem.Error.Message == "model call failed", problem.Error.Message == "model call failed; retry unavailable or exhausted",
		problem.Error.Message == "upstream model request failed", problem.Error.Message == "maximum model wait exceeded":
		fmt.Fprintf(&diagnostic, " %s", problem.Error.Message)
	default:
		diagnostic.WriteString(" unexpected call response")
	}
	// A short, fresh context gives the status read time even after the call
	// times out and bounds the delay if the queue is unresponsive.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	var s myce.Snapshot
	if err := c.Call(ctx, "GET", "/api/status?detail=full&sections=machines", nil, &s); err != nil {
		fmt.Fprintf(&diagnostic, "; queue model status unavailable (%T)", err)
		return diagnostic.String()
	}
	if len(s.LoadedModels) == 0 {
		diagnostic.WriteString("; no queue model slot")
	}
	for _, model := range s.LoadedModels {
		if model.Model == "dev-model" {
			fmt.Fprintf(&diagnostic, "; queue slot=%s in_flight=%d runtime_failed=%t error=%q", model.State, model.InFlight, model.RuntimeFailed, model.Error)
		}
	}
	if len(s.Machines) == 0 {
		diagnostic.WriteString("; no worker check-in")
	}
	for _, worker := range s.Machines {
		fmt.Fprintf(&diagnostic, "; worker model server advertised=%t gone=%t", worker.ModelURL != "", worker.Gone)
		for _, report := range worker.CopyReports {
			if report.Model == "dev-model" {
				fmt.Fprintf(&diagnostic, "; preparation copy=%s bytes=%d/%d error=%q", report.State, report.Bytes, report.Total, report.Error)
			}
		}
	}
	return diagnostic.String()
}
