//go:build alertrehearsal && (darwin || linux)

package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Run explicitly with the real queue and worker processes. Only shorten the
// notification timers in this build, leaving worker liveness unchanged.
func TestMachineAlertProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &releaseWorkers{t: t, root: root, old: filepath.Join(root, "myce")}
	src, err := filepath.Abs("../api/healthnotify.go")
	f.check(err)
	raw, err := os.ReadFile(src)
	f.check(err)
	fast := filepath.Join(root, "fast.go")
	f.write(fast, []byte(strings.NewReplacer("5 * time.Minute", "30 * time.Second", "2 * time.Minute", "4 * time.Second", "5 * time.Second", "time.Second").Replace(string(raw))), 0600)
	overlay := filepath.Join(root, "overlay.json")
	f.jsonFile(overlay, map[string]any{"Replace": map[string]string{src: fast}})
	f.command(ctx, nil, "go", "build", "-overlay", overlay, "-ldflags", "-X main.version="+oldTestRelease, "-o", f.old, "../cmd")
	f.installQueue(ctx, f.old)
	queue := f.startQueue(ctx)
	var status atomic.Int32
	status.Store(204)
	type receipt struct {
		contract.HealthNotification
		code int
	}
	events := make(chan receipt, 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n contract.HealthNotification
		if err := json.NewDecoder(r.Body).Decode(&n); err != nil {
			t.Error(err)
		}
		code := int(status.Load())
		events <- receipt{n, code}
		w.WriteHeader(code)
	}))
	defer srv.Close()
	env := append(os.Environ(), "HOME="+filepath.Join(root, "busy"), "MYCE_TOKEN=test", "MYCE_QUEUE="+f.queue, "MYCE_JOIN=")
	set := func() {
		cmd := exec.CommandContext(ctx, f.old, "queue", "alerts", "set")
		cmd.Env = env
		cmd.Stdin = strings.NewReader(srv.URL)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("set: %v %s", err, out)
		}
	}
	next := func(kind string, count, code int) receipt {
		t.Helper()
		select {
		case e := <-events:
			t.Log(kind, e.Kind, e.Machines, e.code)
			if e.Kind != kind || len(e.Machines) != count || e.code != code {
				t.Fatalf("unexpected %+v", e)
			}
			return e
		case <-ctx.Done():
			f.explain()
			t.Fatal("waiting for " + kind)
			return receipt{}
		}
	}
	quiet := func(wait time.Duration) {
		t.Helper()
		select {
		case e := <-events:
			t.Fatalf("unexpected %+v", e)
		case <-time.After(wait):
		}
	}
	set()
	f.command(ctx, env, f.old, "queue", "alerts", "test")
	next("test", 1, 204)
	a, b := f.worker("first", true), f.worker("second", true)
	ready := func() {
		f.eventually(ctx, "fresh workers", func() bool { return f.machine(ctx, "first").Fresh && f.machine(ctx, "second").Fresh })
	}
	ready()
	signal := func(c *exec.Cmd, s syscall.Signal) { f.check(c.Process.Signal(s)) }
	signal(a, syscall.SIGSTOP)
	quiet(3 * time.Second)
	signal(a, syscall.SIGCONT)
	ready()
	f.command(ctx, env, f.old, "host", "off", "second", "--reason", "update")
	signal(b, syscall.SIGSTOP)
	status.Store(503)
	signal(a, syscall.SIGSTOP)
	failed := next("down", 1, 503)
	if failed.Machines[0].ID != "first" {
		t.Fatal(failed)
	}
	status.Store(204)
	down := next("down", 1, 204)
	if down.DeliveryID != failed.DeliveryID {
		t.Fatal("changed retry ID")
	}
	quiet(2 * time.Second)
	signal(queue, syscall.SIGINT)
	f.check(queue.Wait())
	f.startQueue(ctx)
	t.Cleanup(func() {
		for _, w := range []*exec.Cmd{a, b} {
			_ = w.Process.Signal(syscall.SIGCONT)
			_ = w.Process.Signal(os.Interrupt)
			_ = w.Wait()
		}
	})
	quiet(3 * time.Second)
	signal(a, syscall.SIGCONT)
	signal(b, syscall.SIGCONT)
	f.command(ctx, env, f.old, "host", "on", "second")
	ready()
	back := next("back", 1, 204)
	if back.OutageID != down.OutageID || back.DeliveryID == down.DeliveryID {
		t.Fatal(back)
	}
	status.Store(403)
	signal(a, syscall.SIGSTOP)
	signal(b, syscall.SIGSTOP)
	refused := next("down", 2, 403)
	quiet(7 * time.Second)
	health := f.command(ctx, env, f.old, "health")
	for _, want := range []string{"Paused", "receiver_http_403", "myce queue alerts test"} {
		if !bytes.Contains(health, []byte(want)) {
			t.Fatalf("missing %q in health report: %s", want, health)
		}
	}
	status.Store(204)
	f.command(ctx, env, f.old, "queue", "alerts", "test")
	next("test", 1, 204)
	if next("down", 2, 204).DeliveryID != refused.DeliveryID {
		t.Fatal("lost refusal")
	}
	signal(a, syscall.SIGCONT)
	signal(b, syscall.SIGCONT)
	next("back", 2, 204)
	quiet(3 * time.Second)
}
