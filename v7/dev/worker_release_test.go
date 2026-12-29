//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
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
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/internal/testhost"
)

const oldTestRelease = "v7.1.0"
const pendingTestUnit = "pending: local unit differs from generated unit"

type releaseWorkers struct {
	t         *testing.T
	root      string
	old, next string
	queue     string // its URL
	proxy     atomic.Pointer[httputil.ReverseProxy]
	approval  install.Approval
	job       contract.Job // as last read before its command began
	busy      *exec.Cmd
	process   []byte // the job process's own random name; Linux jobs have private PIDs
}

// image is the inode of the executable a process is running.
func (f *releaseWorkers) image(ctx context.Context, pid int) uint64 {
	f.t.Helper()
	if runtime.GOOS == "linux" {
		info, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
		f.check(err)
		return info.Sys().(*syscall.Stat_t).Ino
	}
	out := f.command(ctx, nil, "/usr/sbin/lsof", "-a", "-p", fmt.Sprint(pid), "-d", "txt", "-Fi")
	for _, line := range strings.Split(string(out), "\n") { // the executable comes first
		if inode, ok := strings.CutPrefix(line, "i"); ok {
			n, err := strconv.ParseUint(inode, 10, 64)
			f.check(err)
			return n
		}
	}
	f.t.Fatalf("no executable for process %d:\n%s", pid, out)
	return 0
}

func buildReleaseWorkers(t *testing.T, version string) *releaseWorkers {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &releaseWorkers{t: t, root: root, old: filepath.Join(root, "old"), next: filepath.Join(root, "next")}
	f.build(f.old, "../cmd", oldTestRelease)
	f.build(f.next, "../cmd", version)
	return f
}

func (f *releaseWorkers) build(file, source, version string) {
	f.t.Helper()
	f.command(f.t.Context(), nil, "go", "build", "-ldflags", "-X main.version="+version, "-o", file, source)
	if runtime.GOOS == "darwin" {
		f.command(f.t.Context(), nil, "codesign", "--force", "--sign", "-", "--identifier", "myce-laptop-release-fixture", file)
	}
}

func (f *releaseWorkers) buildPrevious(file, version string) {
	f.t.Helper()
	if source := os.Getenv("MYCE_TEST_PREVIOUS_SOURCE"); source != "" {
		f.command(f.t.Context(), nil, "go", "-C", source, "build", "-ldflags", "-X main.version="+version, "-o", file, "./v7/cmd")
	} else {
		// The default fixture models the command surface before startup checks.
		src, err := filepath.Abs("../cmd/main.go")
		f.check(err)
		raw, err := os.ReadFile(src)
		f.check(err)
		const advertises, accepts = `cli.StartupCheck = "1"`, `args[0] == "__check-start"`
		if !bytes.Contains(raw, []byte(advertises)) || !bytes.Contains(raw, []byte(accepts)) {
			f.t.Fatal("could not build a fixture without the startup check")
		}
		legacy := strings.NewReplacer(advertises, "", accepts, `args[0] == "__unused-check"`).Replace(string(raw))
		replacement := filepath.Join(f.root, "legacy.go")
		f.write(replacement, []byte(legacy), 0600)
		overlay := filepath.Join(f.root, "legacy-overlay.json")
		f.jsonFile(overlay, map[string]any{"Replace": map[string]string{src: replacement}})
		f.command(f.t.Context(), nil, "go", "build", "-overlay", overlay, "-ldflags", "-X main.version="+version, "-o", file, "../cmd")
	}
	if runtime.GOOS == "darwin" {
		f.command(f.t.Context(), nil, "codesign", "--force", "--sign", "-", "--identifier", "myce-laptop-release-fixture", file)
	}
}

// installQueue installs bin as the queue on the busy worker's machine.
func (f *releaseWorkers) installQueue(ctx context.Context, bin string, options ...string) {
	f.t.Helper()
	home := filepath.Join(f.root, "busy")
	if f.queue == "" {
		// Workers keep this address across queue restarts. Each queue
		// process binds its own ephemeral port.
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxy := f.proxy.Load()
			if proxy == nil {
				http.Error(w, "fixture queue is starting", http.StatusServiceUnavailable)
				return
			}
			// The disposable job needs one idle core even on a busy test host.
			if r.Method+" "+r.URL.Path == contract.RouteCheckin {
				var report contract.Checkin
				if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				report.Sample.FreeCPUs = 1
				body, err := report.CheckinWire()
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				r.ContentLength = int64(len(body))
			}
			proxy.ServeHTTP(w, r)
		}))
		f.t.Cleanup(front.Close)
		f.queue = front.URL
		f.check(os.MkdirAll(home, 0700))
	}
	// A root override, even of /, writes the files and leaves the service manager alone.
	f.command(ctx, append(os.Environ(), "HOME="+home, "MYCE_TOKEN=test", "MYCE_QUEUE="), bin,
		append([]string{"install", "queue", "--root", "/", "--listen", "127.0.0.1:0", "--joining-listen", ""}, options...)...)
}

func (f *releaseWorkers) queueCmd(ctx context.Context) *exec.Cmd {
	l := install.Layout{Home: filepath.Join(f.root, "busy"), OS: runtime.GOOS, Role: "queue"}
	return exec.CommandContext(ctx, l.Binary(), "queue", "--config", l.Config())
}

func (f *releaseWorkers) startQueue(ctx context.Context, homeOverride ...string) *exec.Cmd {
	f.t.Helper()
	home := filepath.Join(f.root, "busy")
	if len(homeOverride) != 0 {
		home = homeOverride[0]
	}
	offset := f.queueLogOffset()
	f.proxy.Store(nil)
	cmd := f.role(f.queueCmd(f.t.Context()), home, "queue.log")
	f.followQueue(ctx, offset)
	return cmd
}

func (f *releaseWorkers) queueLogOffset() int {
	f.t.Helper()
	home := filepath.Join(f.root, "busy")
	log, err := os.ReadFile(filepath.Join(home, "queue.log"))
	if !os.IsNotExist(err) {
		f.check(err)
	}
	return len(log)
}

func (f *releaseWorkers) followQueue(ctx context.Context, offset int) {
	f.t.Helper()
	log := filepath.Join(f.root, "busy", "queue.log")
	f.eventually(ctx, "queue serves", func() bool {
		raw, err := os.ReadFile(log)
		f.check(err)
		// Only use a complete address announced by this invocation.
		added := string(raw[offset:])
		lines := added[:strings.LastIndexByte(added, '\n')+1]
		for line := range strings.SplitSeq(lines, "\n") {
			addr, ok := strings.CutPrefix(line, "myce queue: listening on ")
			if !ok {
				continue
			}
			f.proxy.Store(httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: addr}))
			return true
		}
		return false
	})
}

// serveRelease publishes file, signed, from an HTTPS directory.
func (f *releaseWorkers) serveRelease(file, version string) {
	f.t.Helper()
	artifact, err := os.ReadFile(file)
	f.check(err)
	publisher := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(artifact) }))
	f.t.Cleanup(publisher.Close)
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	f.check(err)
	manifest := install.Manifest{Version: version, WorkerProtocol: contract.WorkerProtocol}
	for _, target := range install.Targets {
		manifest.Artifacts = append(manifest.Artifacts, install.Artifact{OS: target.OS, Arch: target.Arch,
			File: "myce-" + target.OS + "-" + target.Arch, Size: int64(len(artifact)), SHA256: fmt.Sprintf("%x", sha256.Sum256(artifact))})
	}
	raw, err := json.Marshal(manifest)
	f.check(err)
	signed, err := json.Marshal(install.Signed{Manifest: raw, Signature: ed25519.Sign(signer, raw)})
	f.check(err)
	f.approval = install.Approval{Origin: publisher.URL, Key: pub, Signed: signed,
		CACert: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: publisher.Certificate().Raw}))}
}

func (f *releaseWorkers) check(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *releaseWorkers) command(ctx context.Context, env []string, bin string, args ...string) []byte {
	f.t.Helper()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		f.t.Fatalf("%s: %v\n%s", args, err, out)
	}
	return out
}

func (f *releaseWorkers) write(name string, data []byte, mode os.FileMode) {
	f.t.Helper()
	f.check(os.MkdirAll(filepath.Dir(name), 0700))
	f.check(os.WriteFile(name, data, mode))
}

func (f *releaseWorkers) jsonFile(name string, data any) {
	f.t.Helper()
	raw, err := json.Marshal(data)
	f.check(err)
	f.write(name, raw, 0600)
}

func (f *releaseWorkers) worker(name string, setup bool) *exec.Cmd {
	f.t.Helper()
	home := filepath.Join(f.root, name)
	l := install.Layout{Home: home, OS: runtime.GOOS, Role: "worker"}
	if setup {
		if _, err := os.Stat(l.Binary()); err != nil { // a queue installed here already placed it
			old, err := os.ReadFile(f.old)
			f.check(err)
			f.write(l.Binary(), old, 0700)
		}
		f.write(l.Credentials(), []byte("MYCE_TOKEN=test\n"), 0600)
		// A nested worker running as a macOS job account cannot own
		// a fleet cache that denies access to that very group. Use the
		// installed laptop's Seatbelt path in that environment.
		f.jsonFile(l.Config(), contract.NodeConfig{Host: name, Queue: f.queue, Credentials: l.Credentials(), Personal: os.Geteuid() >= 1<<30,
			StateRoot: l.State(), CacheRoot: filepath.Join(home, "cache"), Role: "node", StorageGB: 1})
		f.write(l.Unit(), []byte((install.Setup{Layout: l}).UnitText()+"<!-- local change -->\n"), 0600)
	}
	cmd := exec.CommandContext(f.t.Context(), l.Binary(), "join", "--config", l.Config())
	return f.role(cmd, home, "worker.log")
}

// role starts a process that runs until the test ends, not until its waits
// do: explain asks the queue why a wait failed.
func (f *releaseWorkers) role(cmd *exec.Cmd, home, logName string) *exec.Cmd {
	f.t.Helper()
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.Env = append(os.Environ(), "HOME="+home, "MYCE_JOIN=", "MYCE_TOKEN=", "MYCE_QUEUE=")
	log, err := os.OpenFile(filepath.Join(home, logName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	f.check(err)
	cmd.Stdout, cmd.Stderr = log, log
	f.check(cmd.Start())
	f.check(log.Close())
	f.t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Signal(os.Interrupt)
			_ = cmd.Process.Signal(syscall.SIGCONT) // a stopped process holds the interrupt
			_ = cmd.Wait()
		}
		if f.t.Failed() {
			data, _ := os.ReadFile(log.Name())
			f.t.Logf("%s:\n%s", log.Name(), data)
		}
	})
	return cmd
}

// explain logs why the queue holds the job and what the workers are doing.
func (f *releaseWorkers) explain() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if f.job.ID != "" {
		c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
		f.check(err)
		job, err := c.Job(ctx, f.job.ID, "")
		view, _ := json.Marshal(job)
		f.t.Logf("job: %s (%v)", view, err)
		var history contract.LedgerPage
		err = c.Call(ctx, http.MethodGet, client.JobPath(f.job.ID, "/ledger"), nil, &history)
		view, _ = json.Marshal(history.Entries)
		f.t.Logf("job history: %s (%v)", view, err)
	}
	processes, _ := exec.CommandContext(ctx, "ps", "-axo", "pid,ppid,stat,etime,time,command").Output()
	for line := range strings.Lines(string(processes)) {
		if strings.Contains(line, f.root) {
			f.t.Log(strings.TrimSpace(line))
		}
	}
}

func (f *releaseWorkers) eventually(ctx context.Context, reason string, done func() bool) {
	f.t.Helper()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for !done() {
		select {
		case <-ctx.Done():
			f.explain()
			f.t.Fatalf("%s: %v", reason, ctx.Err())
		case <-tick.C:
		}
	}
}

type releaseMachine struct {
	ID        string
	Fresh     bool
	Release   struct{ Version string }
	Sample    struct{ At time.Time }
	Inventory contract.Inventory
}

func (f *releaseWorkers) machine(ctx context.Context, name string) releaseMachine {
	f.t.Helper()
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	raw, err := c.Status(ctx, "sections=machines")
	f.check(err)
	var view struct{ Machines []releaseMachine }
	f.check(json.Unmarshal(raw, &view))
	for _, m := range view.Machines {
		if m.ID == name {
			return m
		}
	}
	return releaseMachine{}
}

func (f *releaseWorkers) workDir() string {
	l := install.Layout{Home: filepath.Join(f.root, "busy"), OS: runtime.GOOS, Role: "worker"}
	return filepath.Join(l.State(), "attempts", fmt.Sprintf("%s-%d", f.job.ID, f.job.Attempt), "work")
}

func (f *releaseWorkers) start(ctx context.Context) {
	f.t.Helper()
	away := f.worker("away", true)
	f.eventually(ctx, "away worker reports its unit", func() bool {
		m := f.machine(ctx, "away")
		return m.Fresh && m.Inventory.WorkerService == pendingTestUnit
	})
	f.check(away.Process.Signal(os.Interrupt))
	f.check(away.Wait())
	f.busy = f.worker("busy", true)
	f.eventually(ctx, "busy worker reports full inventory", func() bool {
		m := f.machine(ctx, "busy")
		return m.Fresh && m.Inventory.Kind.OS == runtime.GOOS
	})
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	f.job, err = c.Submit(ctx, contract.Spec{Name: "release handoff", Project: "fixture",
		AllowedMachines: []string{"busy"}, Isolation: "sandboxed",
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 0.125},
		Run: contract.RunSpec{Command: []string{"/bin/sh", "-ec", `
			name=$(od -An -N16 -tx1 /dev/urandom | tr -d ' ')
			echo "$name" > name.tmp
			mv name.tmp name
			while test ! -f finish; do sleep 0.1; done
			echo "$name" > result
		`}},
		Outputs: map[string]string{"result": "result"},
	}, "")
	f.check(err)
	f.t.Cleanup(func() {
		// Release the disposable payload even if the assertion fails after
		// the worker transferred custody to the replacement binary.
		_ = os.WriteFile(filepath.Join(f.workDir(), "finish"), nil, 0600)
	})
	// The queue takes back a grant whose core became busy before the worker
	// received it, so the command may begin in a later attempt than the first.
	f.eventually(ctx, "attempt starts", func() bool {
		f.job, err = c.Job(ctx, f.job.ID, "")
		f.check(err)
		f.process, err = os.ReadFile(filepath.Join(f.workDir(), "name"))
		return err == nil
	})
}

func (f *releaseWorkers) approvalCmd(ctx context.Context, origin, manifest string) *exec.Cmd {
	return exec.CommandContext(ctx, f.old, "release", "approve",
		"--queue", origin, "--token", "test", "--joining-file", "",
		"--release-manifest", filepath.Join(f.root, manifest), "--release-key", filepath.Join(f.root, "key.pem"),
		"--release-ca", filepath.Join(f.root, "ca.pem"), "--release-url", f.approval.Origin)
}

func (f *releaseWorkers) rejectBadSignature(ctx context.Context) {
	f.t.Helper()
	f.write(filepath.Join(f.root, "release.json"), f.approval.Signed, 0600)
	key, err := x509.MarshalPKIXPublicKey(ed25519.PublicKey(f.approval.Key))
	f.check(err)
	f.write(filepath.Join(f.root, "key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: key}), 0600)
	f.write(filepath.Join(f.root, "ca.pem"), []byte(f.approval.CACert), 0600)
	var signed install.Signed
	f.check(json.Unmarshal(f.approval.Signed, &signed))
	signed.Signature[0] ^= 1
	f.jsonFile(filepath.Join(f.root, "bad.json"), signed)
	if out, err := f.approvalCmd(ctx, f.queue, "bad.json").CombinedOutput(); err == nil || !strings.Contains(string(out), "signature refused") {
		f.t.Fatalf("bad signature: %v %s", err, out)
	}
}

func (f *releaseWorkers) approve(ctx context.Context) {
	f.t.Helper()
	if out, err := f.approvalCmd(ctx, f.queue, "release.json").CombinedOutput(); err != nil {
		f.t.Fatalf("approve: %v %s", err, out)
	}
}

func (f *releaseWorkers) finish(ctx context.Context, version, awayVersion string) {
	f.t.Helper()
	want, err := client.Identify(f.next)
	f.check(err)
	current := func(name string) bool {
		m := f.machine(ctx, name)
		return m.Fresh && m.Release.Version == version && m.Inventory.BinarySHA256 == want.SHA256 &&
			m.Inventory.WorkerService == pendingTestUnit
	}
	f.eventually(ctx, "busy binary converges with a pending service unit", func() bool { return current("busy") })
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	job, err := c.Job(ctx, f.job.ID, "")
	f.check(err)
	if job.State != contract.StateRunning || job.Attempt != f.job.Attempt || job.Starts != 1 {
		f.t.Fatalf("job custody changed: %s attempt=%d starts=%d", job.State, job.Attempt, job.Starts)
	}
	_, err = exec.CommandContext(ctx, "kill", "-0", fmt.Sprint(f.busy.Process.Pid)).Output()
	f.check(err)
	if m := f.machine(ctx, "away"); m.Release.Version != awayVersion ||
		m.Inventory.WorkerService != pendingTestUnit {
		f.t.Fatalf("offline worker lost its last observed state: %+v", m)
	}
	away := f.worker("away", false)
	f.eventually(ctx, "returning worker converges", func() bool { return current("away") })
	f.write(filepath.Join(f.workDir(), "finish"), nil, 0600)
	f.eventually(ctx, "attempt completes and releases", func() bool {
		job, err = c.Job(ctx, f.job.ID, "")
		f.check(err)
		return job.State.Terminal() && job.ReleaseConfirmed
	})
	if job.State != contract.StateSucceeded || job.Starts != 1 || job.Attempt != f.job.Attempt || len(job.OutputRefs) != 1 {
		f.t.Fatalf("completion was not accepted once: %s attempt=%d starts=%d outputs=%v", job.State, job.Attempt, job.Starts, job.OutputRefs)
	}
	result := filepath.Join(f.root, "result")
	f.check(c.Get(ctx, job.OutputRefs["result"], result))
	data, err := os.ReadFile(result)
	f.check(err)
	if string(data) != string(f.process) {
		f.t.Fatalf("result came from another process: before=%q result=%q", f.process, data)
	}
	f.t.Logf("busy worker PID %d, original job process %s, and one accepted attempt and result", f.busy.Process.Pid, strings.TrimSpace(string(f.process)))
	for _, worker := range []*exec.Cmd{away, f.busy} {
		f.check(worker.Process.Signal(os.Interrupt))
		f.check(worker.Wait())
	}
}

// A queue and a worker on one machine share one executable. Approving a
// release replaces it once under both. Kill both after that rename and before
// either re-executes: the service manager then starts the new release, and the
// running job finishes once. Then break the executable outright: installing a
// build that runs brings the queue back on its own database.
func TestSharedBinaryUpgradeSurvivesKill(t *testing.T) {
	const release = "v7.2.0"
	f := buildReleaseWorkers(t, release)
	ctx, cancel := testhost.Context(t)
	defer cancel()
	l := install.Layout{Home: filepath.Join(f.root, "busy"), OS: runtime.GOOS, Role: "queue"}
	f.installQueue(ctx, f.old)
	running := f.startQueue(ctx)
	f.start(ctx)
	f.serveRelease(f.next, release)
	f.rejectBadSignature(ctx)

	before, err := os.Stat(l.Binary())
	f.check(err)
	// A stopped worker cannot re-execute, so the file changes under its old
	// build. Linux hides which build it runs, to protect its credentials.
	f.check(f.busy.Process.Signal(syscall.SIGSTOP))
	approve := f.approvalCmd(ctx, f.queue, "release.json")
	f.check(approve.Start())
	for {
		now, err := os.Stat(l.Binary())
		f.check(err) // the path is never missing
		if !os.SameFile(before, now) {
			break
		}
		if ctx.Err() != nil {
			f.explain()
			t.Fatalf("the approved release never replaced the shared binary: %v", ctx.Err())
		}
	}
	// Stop the queue first, so what is checked is what is killed.
	f.check(running.Process.Signal(syscall.SIGSTOP))
	if f.image(ctx, running.Process.Pid) != before.Sys().(*syscall.Stat_t).Ino {
		t.Fatal("the queue re-executed before the kill")
	}
	for _, cmd := range []*exec.Cmd{running, f.busy} {
		f.check(cmd.Process.Kill())
		_ = cmd.Wait()
	}
	_ = approve.Wait() // its reply may have been lost with the queue

	running = f.startQueue(ctx)
	f.busy = f.worker("busy", false)
	f.approve(ctx)
	f.finish(ctx, release, oldTestRelease)
	f.check(running.Process.Signal(os.Interrupt))
	f.check(running.Wait())

	f.check(os.Remove(l.Binary()))
	f.write(l.Binary(), []byte("#!/bin/sh\nexit 1\n"), 0700)
	if err := f.queueCmd(ctx).Run(); err == nil {
		t.Fatal("the broken executable ran")
	}
	f.installQueue(ctx, f.next)
	running = f.startQueue(ctx)
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	if job, err := c.Job(ctx, f.job.ID, ""); err != nil || job.State != contract.StateSucceeded {
		t.Fatalf("recovered queue lost its job: %s %v", job.State, err)
	}
	f.check(running.Process.Signal(os.Interrupt))
	f.check(running.Wait())
}

// A signed release answers "version" but fails its startup check. The queue
// refuses it before publishing its binary or any worker targets. The shared
// worker keeps its job through the refusal and the next successful upgrade.
func TestReleaseItsQueueCannotRunReachesNoWorker(t *testing.T) {
	const broken, recovered = "v7.2.0", "v7.3.0"
	f := buildReleaseWorkers(t, recovered)
	ctx, cancel := testhost.Context(t)
	defer cancel()
	f.write(filepath.Join(f.root, "broken.go"), []byte(`package main

import (
	"fmt"
	"os"
)

var version string

func main() {
	if len(os.Args) != 2 || os.Args[1] != "version" {
		os.Exit(3)
	}
	fmt.Printf("{\"version\":%q,\"startup_check\":\"1\"}\n", version)
}
`), 0600)
	bad := filepath.Join(f.root, "broken")
	f.build(bad, filepath.Join(f.root, "broken.go"), broken)

	f.installQueue(ctx, f.old)
	linkedHome := filepath.Join(f.root, "linked-home")
	f.check(os.Symlink(filepath.Join(f.root, "busy"), linkedHome))
	running := f.startQueue(ctx, linkedHome)
	f.start(ctx)
	f.serveRelease(bad, broken)
	f.rejectBadSignature(ctx) // also writes the files approval reads
	l := install.Layout{Home: filepath.Join(f.root, "busy"), OS: runtime.GOOS, Role: "queue"}
	before, err := os.Stat(l.Binary())
	f.check(err)
	checkCtx, stopCheck := context.WithTimeout(ctx, 20*time.Second)
	out, err := f.approvalCmd(checkCtx, f.queue, "release.json").CombinedOutput()
	stopCheck()
	if err == nil ||
		!strings.Contains(string(out), "queue startup check: invalid installed configuration") {
		t.Fatalf("approval did not report the startup failure: %v %s", err, out)
	}
	after, err := os.Stat(l.Binary())
	f.check(err)
	if !os.SameFile(before, after) {
		t.Fatal("failed startup check replaced the installed binary")
	}
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	var held install.Release
	var apiErr *contract.APIError
	if err := c.Call(ctx, http.MethodGet, "/api/fleet/release", nil, &held); !errors.As(err, &apiErr) || apiErr.Code != contract.CodeArtifactUnknown {
		t.Fatalf("queue did not keep serving without the failed release: %v", err)
	}
	if m := f.machine(ctx, "busy"); !m.Fresh || m.Release.Version != oldTestRelease {
		t.Fatalf("worker changed after refused approval: %+v", m)
	}

	f.serveRelease(f.next, recovered)
	f.rejectBadSignature(ctx)
	l.Role = "worker"
	workerConfig, err := os.ReadFile(l.Config())
	f.check(err)
	f.write(l.Config(), []byte("{"), 0600)
	checkCtx, stopCheck = context.WithTimeout(ctx, 20*time.Second)
	out, err = f.approvalCmd(checkCtx, f.queue, "release.json").CombinedOutput()
	stopCheck()
	f.write(l.Config(), workerConfig, 0600)
	if err == nil || !strings.Contains(string(out), "join startup check") {
		t.Fatalf("approval accepted a broken config on the shared worker: %v %s", err, out)
	}
	offset := f.queueLogOffset()
	f.approve(ctx)
	f.followQueue(ctx, offset)
	f.finish(ctx, recovered, oldTestRelease)
	f.check(running.Process.Signal(os.Interrupt))
	f.check(running.Wait())
}

func TestStartupCheckCanBeStoppedDuringRead(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &releaseWorkers{t: t, root: root}
	bin := filepath.Join(root, "myce")
	f.build(bin, "../cmd", oldTestRelease)
	config, credentials := filepath.Join(root, "config.json"), filepath.Join(root, "credentials")
	f.write(credentials, []byte("MYCE_TOKEN=test\n"), 0600)
	f.jsonFile(config, contract.NodeConfig{Credentials: credentials, StateRoot: root, Queue: "http://localhost"})
	fifo := filepath.Join(root, "queue-cluster.json")
	f.check(unix.Mkfifo(fifo, 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "__check-start", "join", "--config", config)
	f.check(cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var fd int
	f.eventually(ctx, "the preflight opens the saved route", func() bool {
		fd, err = unix.Open(fifo, unix.O_WRONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		return err == nil
	})
	defer unix.Close(fd) // keep the child blocked reading the route
	f.check(cmd.Process.Signal(syscall.SIGTERM))
	var exit *exec.ExitError
	if err := <-done; !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
		t.Fatalf("preflight did not stop on SIGTERM while blocked in a read: %v", err)
	}
}

// An emergency release may republish the exact previous source under a fresh
// release label. Both the queue and a separate worker must accept it.
func TestReleaseCanReturnToPreviousSource(t *testing.T) {
	const current, back = "v7.2.0", "v7.3.0"
	f := buildReleaseWorkers(t, current)
	ctx, cancel := testhost.Context(t)
	defer cancel()
	f.buildPrevious(f.old, oldTestRelease)
	f.installQueue(ctx, f.old)
	running := f.startQueue(ctx)
	f.start(ctx)
	away := f.worker("away", false)
	approve := func(file, version string) {
		f.serveRelease(file, version)
		f.rejectBadSignature(ctx)
		offset := f.queueLogOffset()
		f.approve(ctx)
		f.followQueue(ctx, offset)
	}
	approve(f.next, current)
	f.eventually(ctx, "both workers run the new source", func() bool {
		busy, away := f.machine(ctx, "busy"), f.machine(ctx, "away")
		return busy.Fresh && away.Fresh && busy.Release.Version == current && away.Release.Version == current
	})
	f.check(away.Process.Signal(os.Interrupt))
	f.check(away.Wait())

	f.next = filepath.Join(f.root, "previous-source")
	f.buildPrevious(f.next, back)
	approve(f.next, back)
	f.finish(ctx, back, current)
	f.check(running.Process.Signal(os.Interrupt))
	f.check(running.Wait())
}

// A newer build is put on two machines in turn while the queue runs the older one. The
// machine without the queue takes it over. The queue's own machine waits for the
// queue to run it, tells status why, and takes it over once the queue does.
func TestNewerInstallThanItsQueue(t *testing.T) {
	const newer = "v7.2.0"
	f := buildReleaseWorkers(t, newer)
	ctx, cancel := testhost.Context(t)
	defer cancel()
	f.installQueue(ctx, f.old)
	running := f.startQueue(ctx)
	f.start(ctx)
	started := time.Now()
	away := f.worker("away", false)
	f.eventually(ctx, "away worker is back", func() bool { return f.machine(ctx, "away").Sample.At.After(started) })
	next, err := os.ReadFile(f.next)
	f.check(err)
	replace := func(name string) {
		l := install.Layout{Home: filepath.Join(f.root, name), OS: runtime.GOOS, Role: "worker"}
		f.write(l.Binary()+".new", next, 0700)
		f.check(os.Rename(l.Binary()+".new", l.Binary()))
	}
	replace("away")
	f.eventually(ctx, "the machine without the queue takes over the newer build", func() bool {
		m := f.machine(ctx, "away")
		return m.Fresh && m.Release.Version == newer
	})
	replace("busy")
	f.eventually(ctx, "status says why the queue's machine starts nothing", func() bool {
		m := f.machine(ctx, "busy")
		return m.Fresh && m.Release.Version == oldTestRelease &&
			strings.Contains(m.Inventory.WorkerService, "not starting jobs: the installed myce is "+newer+" and the queue runs "+oldTestRelease)
	})
	f.check(running.Process.Signal(os.Interrupt))
	f.check(running.Wait())
	running = f.startQueue(ctx)
	f.eventually(ctx, "the queue's machine follows its queue", func() bool {
		m := f.machine(ctx, "busy")
		return m.Fresh && m.Release.Version == newer && m.Inventory.WorkerService == pendingTestUnit
	})
	f.write(filepath.Join(f.workDir(), "finish"), nil, 0600)
	c, err := client.New(client.Config{Queue: f.queue, Token: "test"})
	f.check(err)
	f.eventually(ctx, "the job finishes once", func() bool {
		job, err := c.Job(ctx, f.job.ID, "")
		f.check(err)
		return job.State == contract.StateSucceeded && job.Starts == 1 && job.ReleaseConfirmed
	})
	for _, cmd := range []*exec.Cmd{away, f.busy, running} {
		f.check(cmd.Process.Signal(os.Interrupt))
		f.check(cmd.Wait())
	}
}
