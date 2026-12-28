package runtime

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestProductionBudget(t *testing.T) {
	group := func(initial string) *cgroupGroup {
		g := &cgroupGroup{path: t.TempDir()}
		if err := os.WriteFile(filepath.Join(g.path, "cpu.max"), []byte(initial), 0600); err != nil {
			t.Fatal(err)
		}
		return g
	}
	const full = "max 100000"
	want := func(g *cgroupGroup, v string) {
		t.Helper()
		got, err := os.ReadFile(filepath.Join(g.attemptPath(), "cpu.max"))
		if err != nil || string(got) != v {
			t.Fatalf("quota %q, want %q (%v)", got, v, err)
		}
	}
	h := linuxHost{cpu: &productionCPU{}}
	job := func(g *cgroupGroup, class string, ds ...contract.Device) *process {
		return &process{host: h, g: g, plan: &plan{Ref: contract.AttemptRef{Job: class, Attempt: 1}, Production: class == "production", Share: contract.Share(class, "normal"), Devices: ds}}
	}
	// A new runner inherits a stale limit if the last worker died during production.
	a, b, prod, interactive, gpu := group("1000 100000"), group(full), group(full), group(full), group(full)
	a.path = filepath.Join(a.path, limitLeaf)
	one := job(a, "test")
	defer one.productionStarted()()
	want(a, full)
	defer job(interactive, "interactive").productionStarted()()
	defer job(gpu, "experiment", contract.Device{Platform: "xpu"}).productionStarted()()
	first := job(prod, "production").productionStarted()
	budget := max(1, runtime.NumCPU()/4) * cpuPeriod
	limit := func(n int) string { return fmt.Sprintf("%d 100000", budget/n) }
	want(prod, full)
	want(interactive, full)
	want(gpu, full)
	want(a, limit(1))
	second := job(group(full), "production", contract.Device{Platform: "xpu"}).productionStarted()
	guest := job(b, "experiment", contract.Device{Guest: true}).productionStarted()
	want(b, limit(2))
	want(a, limit(2))
	one.countContainers(1)
	want(a, limit(4))
	first()
	want(b, limit(2))
	guest()
	want(a, limit(2))
	second()
	want(a, full)
}

// Exercise the actual HTTP client against an isolated engine socket, including
// a client changing the quota while production is running.
func TestEngineQuotaOwnership(t *testing.T) {
	id := strings.Repeat("b", 64)
	l, err := net.Listen("unix", filepath.Join(t.TempDir(), "engine"))
	if err != nil {
		t.Fatal(err)
	}
	var current atomic.Int64
	var updates atomic.Int32
	var nano atomic.Int64
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1.44/containers/" + id + "/json":
			fmt.Fprintf(w, `{"Id":%q,"HostConfig":{"CpuQuota":%d,"NanoCpus":%d}}`, id, current.Load(), nano.Load())
		case "POST /v1.44/containers/" + id + "/update":
			var body struct{ CPUQuota int64 }
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			current.Store(body.CPUQuota)
			updates.Add(1)
		default:
			t.Error("unexpected engine request", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	})}
	go srv.Serve(l)
	defer srv.Close()
	e := engineProxy{upstream: l.Addr().String()}
	apply := func(last, want, got int64) {
		t.Helper()
		if next, err := e.limitCPU(id, last, want); err != nil || next != got {
			t.Fatalf("quota %d -> %d: %d, %v", last, want, next, err)
		}
	}
	apply(0, 25000, 25000)
	apply(25000, 12500, 12500)
	apply(12500, 0, 0)
	if current.Load() != -1 {
		t.Fatal("did not release")
	}
	current.Store(10000)
	apply(0, 25000, 0)
	apply(12500, 0, 0)
	nano.Store(500000000)
	current.Store(0)
	apply(0, 25000, 0)
	if updates.Load() != 3 {
		t.Fatalf("changed an owner limit: %d updates", updates.Load())
	}
}

func TestProductionQuotaTime(t *testing.T) {
	p, now := &process{}, time.Now()
	p.wait(usage{containerWait: map[string]time.Duration{"a": time.Second, "b": time.Second}}, now)
	p.wait(usage{cpu: .2, runnable: .2, waited: 300 * time.Millisecond, pressed: 300 * time.Millisecond,
		containerWait: map[string]time.Duration{"a": 1800 * time.Millisecond, "b": 1700 * time.Millisecond}}, now.Add(time.Second))
	if p.waited != 800*time.Millisecond {
		t.Fatalf("overlapping waits %v", p.waited)
	}
	p.wait(usage{cpu: .3, runnable: .3, waited: 300 * time.Millisecond, pressed: 300 * time.Millisecond,
		containerWait: map[string]time.Duration{"b": 2 * time.Second}}, now.Add(2*time.Second))
	if p.waited != 1100*time.Millisecond {
		t.Fatalf("after exit %v", p.waited)
	}
}
