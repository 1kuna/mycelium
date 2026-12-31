//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/internal/testhost"
)

func TestUnreadableMemoryHealth(t *testing.T) {
	root := t.TempDir()
	hook := filepath.Join(root, "notify")
	script := "#!/bin/sh\n[ \"$1\" = --check ] && exit 0\nprintf '%s\\n' \"$(cat)\" >> \"$0.events\"\n"
	if err := os.WriteFile(hook, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	q, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue", "queue.db"), Clock: clock, API: api.Options{Token: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- api.Deliver(ctx, q.Queue, hook, nil, clock) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	status := func(want bool) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/api/status?sections=alerts", nil)
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		q.Handler.ServeHTTP(w, r)
		var out contract.CompactStatus
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK {
			t.Fatalf("status HTTP %d: %s (%v)", w.Code, w.Body, err)
		}
		if !want && len(out.Alerts) == 0 {
			return
		}
		if !want || len(out.Alerts) != 1 || out.Alerts[0].Code != "memory_unreadable" || out.Alerts[0].Machine != "linux" ||
			!strings.Contains(out.Detail, "/proc/meminfo") {
			t.Fatalf("expected memory alert %t, got %+v", want, out.Alerts)
		}
	}
	checkin := func(osName string, sample contract.Sample) {
		t.Helper()
		// These reports use only fields available before the health change.
		report := contract.Checkin{Machine: osName, Session: "test", Sample: sample,
			Inventory: &contract.Inventory{Kind: contract.MachineKind{OS: osName, Arch: "arm64", Platforms: []string{"cpu"}}}}
		body, err := report.CheckinWire()
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/api/workers/checkin", bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
		w := httptest.NewRecorder()
		q.Handler.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("check-in HTTP %d: %s", w.Code, w.Body)
		}
	}
	for _, osName := range []string{"darwin", "windows", "linux"} {
		checkin(osName, contract.Sample{At: clock.Now()})
	}
	first := clock.Now()
	status(false)
	clock.Advance(contract.MachineLossGrace - time.Second)
	checkin("linux", contract.Sample{At: clock.Now()})
	clock.Advance(time.Second)
	for _, osName := range []string{"darwin", "windows"} {
		checkin(osName, contract.Sample{At: clock.Now()})
	}
	checkin("linux", contract.Sample{At: first}) // the same bad reading replayed
	status(false)
	checkin("linux", contract.Sample{At: clock.Now(), MemoryStale: true})
	status(false)
	checkin("linux", contract.Sample{At: clock.Now()})
	status(true)

	type delivery struct {
		ID    string `json:"delivery_id"`
		State string `json:"state"`
		contract.Alert
	}
	deliveries := func(want int) []delivery {
		t.Helper()
		for last := testhost.LastCall(t); ; {
			data, _ := os.ReadFile(hook + ".events")
			lines := strings.Split(string(data), "\n")
			var out []delivery
			for _, line := range lines[:len(lines)-1] {
				var event delivery
				if err := json.Unmarshal([]byte(line), &event); err != nil {
					t.Fatal(err)
				}
				if event.Code == "memory_unreadable" {
					out = append(out, event)
				}
			}
			if len(out) >= want {
				return out
			}
			select {
			case <-last:
				t.Fatalf("want %d hook deliveries, got %s", want, data)
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	clock.Advance(time.Second)
	opened := deliveries(1)
	if len(opened) != 1 || opened[0].State != "open" || opened[0].Code != "memory_unreadable" || !opened[0].Since.Equal(first) {
		t.Fatalf("opening = %+v", opened)
	}
	clock.Advance(time.Second)
	checkin("linux", contract.Sample{At: clock.Now()})
	status(true)
	clock.Advance(time.Second)
	recovered := contract.Sample{At: clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30}}}
	stale := recovered
	stale.MemoryStale = true
	checkin("linux", stale)
	status(true)
	checkin("linux", recovered)
	status(false)
	clock.Advance(time.Second)
	closed := deliveries(2)
	if len(closed) != 2 || closed[1].State != "closed" || closed[1].ID != opened[0].ID+"/closed" {
		t.Fatalf("deliveries = %+v", closed)
	}
}

func TestInstalledHealthHookReachesTheQueue(t *testing.T) {
	t.Setenv(contract.EnvToken, "fleet-secret-token-abc")
	root := t.TempDir()
	home, _ := os.UserHomeDir()
	base := filepath.Join(root, home, ".local", "share", "mycelium", "queue")
	calls := filepath.Join(root, "calls")
	hook := filepath.Join(root, "notify")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"$@\" >> "+calls+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := install.Main([]string{"install", "queue", "--root", root, "--listen", "127.0.0.1:0", "--health-hook", hook}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(filepath.Join(base, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewQueue(QueueConfig{DB: cfg.DB, Clock: contract.SystemClock{}, Hook: cfg.HealthHook})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	for last := testhost.LastCall(t); ; {
		data, _ := os.ReadFile(calls)
		if strings.Contains(string(data), "--check") {
			break
		}
		select {
		case <-last:
			t.Fatalf("the queue never ran the carried hook %q", cfg.HealthHook)
		case <-time.After(20 * time.Millisecond):
		}
	}
	cancel()
	<-done
}

func TestQueueSurvivesUnavailableHealthHook(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "myce")
	(&releaseWorkers{t: t}).build(bin, "../cmd", oldTestRelease)
	for _, mode := range []string{"failing", "hanging", "missing"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			f := &releaseWorkers{t: t, root: t.TempDir()}
			hook := filepath.Join(f.root, "notify")
			script := `#!/bin/sh
if [ "$1" = --check ]; then
  touch "$0.check"
  if [ ! -f "$0.ready" ]; then
    if [ -f "$0.hang" ]; then exec sleep 90; fi
    exit 3
  fi
  exit 0
fi
[ -f "$0.ready" ] || exit 4
event=$(cat)
case "$event" in *device_fault*) echo "$event" >> "$0.events";; esac
exit 0
`
			if mode == "hanging" {
				f.check(os.WriteFile(hook+".hang", nil, 0600))
			}
			installHook := func() { f.check(os.WriteFile(hook, []byte(script), 0700)) }
			if mode != "missing" {
				installHook()
			}
			f.installQueue(ctx, bin, "--health-hook", hook)
			f.startQueue(ctx)
			c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
			f.check(err)
			retrying := func() bool {
				var h contract.HealthReport
				f.check(c.Call(ctx, http.MethodGet, "/api/health", nil, &h))
				return h.HookRetrying
			}
			if mode == "hanging" {
				f.eventually(ctx, "check started", func() bool { _, err := os.Stat(hook + ".check"); return err == nil })
			} else {
				f.eventually(ctx, "failed check visible", retrying)
			}
			report := contract.Checkin{Machine: "fixture", Session: "test", Inventory: &contract.Inventory{
				Kind:    contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cuda"}},
				Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", Fault: "offline"}}}}
			checkin := func() { report.Sample.At = time.Now(); _, err := c.Checkin(ctx, report); f.check(err) }
			checkin()
			f.eventually(ctx, "failed delivery logged", func() bool {
				log, _ := os.ReadFile(filepath.Join(f.root, "busy", "queue.log"))
				return bytes.Contains(log, []byte("health hook for health/device_fault/fixture/")) && retrying()
			})
			// Clear the fault before the receiver comes back.
			report.Inventory.Devices = nil
			checkin()
			f.check(os.WriteFile(hook+".ready", nil, 0600))
			if mode == "missing" {
				installHook()
			}
			events := func() string { b, _ := os.ReadFile(hook + ".events"); return string(b) }
			f.eventually(ctx, "alert delivered", func() bool { return strings.Contains(events(), `"state":"open"`) })
			f.eventually(ctx, "alert closed", func() bool { return strings.Contains(events(), `"state":"closed"`) })
			if got := events(); strings.Count(got, "\n") != 2 || strings.Index(got, `"state":"open"`) > strings.Index(got, `"state":"closed"`) {
				t.Fatalf("deliveries: %s", got)
			}
			f.eventually(ctx, "hook recovered", func() bool { return !retrying() })
		})
	}
}
