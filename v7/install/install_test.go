package install

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

const fleetToken = "fleet-secret-token-abc"

// settings is a Queue fake holding only settings.
type settings struct {
	contract.Queue
	mu     sync.Mutex
	m      map[string][]byte
	writes int
}

func (s *settings) Setting(_ context.Context, k string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[k], nil
}

func (s *settings) SetSetting(_ context.Context, k string, v []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = v
	s.writes++
	return nil
}

func TestWorkerServiceReportsFailedLimitQuery(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("systemd only")
	}
	t.Setenv("HOME", t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	if err := os.WriteFile(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	n := contract.NodeConfig{}
	if err := writeFile(l.Unit(), []byte((Setup{Layout: l, Node: n}).UnitText()), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := WorkerService(n, l.Config(), l.Binary()); !strings.HasPrefix(got, "unknown:") {
		t.Fatalf("failed limits query reported %q", got)
	}
}

func noService(t *testing.T) {
	t.Helper()
	old := Service
	Service = func(context.Context, string, ...string) error {
		t.Fatal("a service manager was called under a root override")
		return nil
	}
	t.Cleanup(func() { Service = old })
}

func TestInstallWithoutLinuxUserManager(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("systemd only")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	old := Service
	t.Cleanup(func() { Service = old })
	var calls int
	Service = func(_ context.Context, name string, args ...string) error {
		calls++
		if name != "systemctl" || !slices.Equal(args, []string{"--user", "show-environment"}) {
			t.Fatalf("unexpected service manager call: %s %v", name, args)
		}
		return errors.New("no user bus")
	}
	for _, options := range [][]string{{"--dry-run"}, nil} {
		var stderr bytes.Buffer
		if code := Main(append([]string{"install", "queue"}, options...), io.Discard, &stderr); code != 1 ||
			!strings.Contains(stderr.String(), "myce install queue --foreground") {
			t.Fatalf("exit %d: %s", code, &stderr)
		}
		if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 {
			t.Fatalf("failed install changed the home directory: %v, %v", entries, err)
		}
	}
	var stdout, stderr bytes.Buffer
	for _, role := range []string{"queue", "worker"} {
		stdout.Reset()
		if code := Main([]string{"install", role, "--foreground"}, &stdout, &stderr); code != 0 {
			t.Fatalf("exit %d: %s", code, &stderr)
		}
		l, _ := localLayout("", role)
		if _, err := os.Stat(l.Unit()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("foreground %s created a service: %v", role, err)
		}
		cfg, err := client.ReadInstalled(l.Config())
		if err != nil || cfg.Slice != "" || !strings.Contains(stdout.String(), " --config "+shellQuote(l.Config())) {
			t.Fatalf("missing foreground settings or command for %s: %v", role, err)
		}
	}
	if calls != 2 {
		t.Fatalf("foreground install called the service manager")
	}
}

// A role that starts from an older install gives its service the restart rule
// that never gives up, once.
func TestRunningInstallGainsTheRestartRule(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("launchd never gives up on a job")
	}
	t.Setenv("HOME", t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	if err := os.WriteFile(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\nprintf 'no\\n'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	var calls []string
	old := Service
	Service = func(_ context.Context, name string, args ...string) error {
		calls = append(calls, name+" "+strings.Join(args, " "))
		return nil
	}
	t.Cleanup(func() { Service = old })
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := KeepRunning(t.Context(), "worker", l.Config(), l.Binary()); err != nil || len(calls) != 0 {
		t.Fatalf("changed a computer with no service: %v %v", calls, err)
	}
	if err := writeFile(l.Unit(), []byte("[Service]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := KeepRunning(t.Context(), "worker", "", l.Binary()); err != nil {
			t.Fatal(err)
		}
	}
	rule, err := os.ReadFile(l.keepRunningFile())
	if err != nil || !strings.Contains(string(rule), "StartLimitIntervalSec=0\n") || !slices.Equal(calls, []string{"systemctl --user daemon-reload"}) {
		t.Fatalf("rule %q, calls %v, %v", rule, calls, err)
	}
}

func TestRunningInstallRetriesFailedReload(t *testing.T) {
	if goruntime.GOOS != "linux" {
		t.Skip("systemd only")
	}
	t.Setenv("HOME", t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	if err := os.WriteFile(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\nprintf 'yes\\n'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	old := Service
	t.Cleanup(func() { Service = old })
	calls := 0
	Service = func(context.Context, string, ...string) error {
		calls++
		if calls == 1 {
			return errors.New("generated daemon-reload failure")
		}
		return nil
	}
	l, err := localLayout("", "worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFile(l.Unit(), []byte("[Service]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := KeepRunning(t.Context(), "worker", l.Config(), l.Binary()); err == nil {
		t.Fatal("first reload should fail")
	}
	if err := KeepRunning(t.Context(), "worker", l.Config(), l.Binary()); err != nil || calls != 2 {
		t.Fatalf("next startup did not retry the reload: %d calls, error %v", calls, err)
	}
}

// Install writes binary, 0600 credentials, config and unit under the root
// and touches nothing outside it.
func TestInstallIntoRoot(t *testing.T) {
	noService(t)
	root := t.TempDir()
	t.Setenv(contract.EnvToken, fleetToken)
	var out, errOut bytes.Buffer
	code := Main([]string{"install", "worker", "--root", root, "--queue", "http://queue.example:7331", "--personal", "--setup-permits", "1"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	l, _ := localLayout(root, "worker")
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.SetupPermits != 1 || cfg.Queue != "http://queue.example:7331" || !cfg.Personal || cfg.Credentials != l.Credentials() || cfg.StateRoot != l.State() {
		t.Fatalf("config %+v %v", cfg, err)
	}
	if st, err := os.Stat(l.Credentials()); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("credentials %v %v", st, err)
	}
	if token, _, err := client.Authority(cfg); err != nil || token != fleetToken {
		t.Fatalf("installed token unreadable: %v", err)
	}
	unit, err := os.ReadFile(l.Unit())
	if err != nil || !strings.Contains(string(unit), l.Binary()) || !strings.Contains(string(unit), "join") {
		t.Fatalf("unit %s %v", unit, err)
	}
	if _, err := os.Stat(l.Binary()); err != nil {
		t.Fatal(err)
	}
	// A worker restart (an upgrade) must not kill its attempts: systemd
	// stops only the worker, which lives in the unit's worker subgroup.
	linux := Setup{Layout: Layout{OS: "linux", Role: "worker"}}.UnitText()
	if !strings.Contains(linux, "KillMode=process\n") || !strings.Contains(linux, "DelegateSubgroup=worker\n") {
		t.Fatalf("linux worker unit %s", linux)
	}
	// On Dec 14 a worker write cap parked gigabytes in throttled writeback,
	// and every queue commit waited for it. The queue wins by weight instead.
	queue := Setup{Layout: Layout{OS: "linux", Role: "queue"}}.UnitText()
	if !strings.Contains(queue, "IOWeight=1000\n") || strings.Contains(linux, "IOWeight") {
		t.Fatalf("queue unit %s\nworker unit %s", queue, linux)
	}
	for _, unit := range []string{linux, queue} {
		if strings.Contains(unit, "BandwidthMax") {
			t.Fatalf("unit caps I/O bandwidth: %s", unit)
		}
	}
	if strings.Contains(out.String()+errOut.String(), fleetToken) {
		t.Fatal("install printed the token")
	}
	// A reinstall with a custody ledger keeps the machine ID.
	session := filepath.Join(l.State(), "session")
	if err := os.WriteFile(session, []byte("saved session"), 0o600); err != nil {
		t.Fatal(err)
	}
	if Main([]string{"install", "worker", "--root", root, "--queue", "http://q:1"}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	if next, err := client.ReadInstalled(l.Config()); err != nil || next.Host != cfg.Host {
		t.Fatal("a reinstall with custody changed the machine ID")
	} else if next.SetupPermits != 1 {
		t.Fatal("reinstall lost the measured setup limit")
	}
	if err := os.Remove(session); err != nil {
		t.Fatal(err)
	}
	if Main([]string{"install", "worker", "--root", root, "--queue", "http://q:1"}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	if next, err := client.ReadInstalled(l.Config()); err != nil || next.Host == "" || next.Host == cfg.Host {
		t.Fatal("a reinstall without custody reused the machine ID")
	}
}

func TestInstallDryRunLeavesStorageDiskUntouched(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, fleetToken)
	root, disk := t.TempDir(), t.TempDir()
	args := []string{"install", "worker", "--root", root, "--queue", "http://queue.example:7331", "--storage-disk", disk, "--storage-disk-gb", "1"}
	var stderr bytes.Buffer
	if code := Main(append(slices.Clone(args), "--dry-run"), io.Discard, &stderr); code != 0 {
		t.Fatalf("dry run exit %d: %s", code, &stderr)
	}
	if entries, err := os.ReadDir(disk); err != nil || len(entries) != 0 {
		t.Fatalf("dry run left %v in the storage disk: %v", entries, err)
	}
	if code := Main(args, io.Discard, &stderr); code != 0 {
		t.Fatalf("install exit %d: %s", code, &stderr)
	}
	if marker, err := os.ReadFile(filepath.Join(disk, ".myce-storage")); err != nil || len(bytes.TrimSpace(marker)) == 0 {
		t.Fatalf("install did not mark the storage disk: %v", err)
	}
}

func TestInstallStorageRoleKeepsAppWorkerOff(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	t.Setenv(contract.EnvQueue, "")
	root := t.TempDir()
	l, err := localLayout(root, "worker")
	if err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(t.TempDir(), "data")
	if l.OS == "darwin" {
		if err := linkPersonalData(l, data); err != nil {
			t.Fatal(err)
		}
	}
	app, err := Plan(l, contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Personal: true, PersonalApp: true})
	if err != nil {
		t.Fatal(err)
	}
	app.Authorize("http://queue.example:7331", fleetToken, "")
	if err := app.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(l.base(), "personal-enrolled"), []byte("joined\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if Main([]string{"install", "worker", "--root", root, "--storage-role", contract.NoRetainedData}, io.Discard, &stderr) != 0 {
		t.Fatal(stderr.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || !cfg.PersonalApp || !cfg.Personal || cfg.Host != app.Node.Host || cfg.StorageRole != contract.NoRetainedData {
		t.Fatalf("lost app enrollment or storage role: %+v %v", cfg, err)
	}
	if l.OS == "darwin" {
		if err := personalCmd(t.Context(), []string{"move", "--root", root, "--data", data}, nil, io.Discard, io.Discard); err != nil {
			t.Fatalf("app can no longer manage its data: %v", err)
		}
	}
	// Exercise activation without a root override against a fake launchd.
	mac := Setup{Layout: Layout{OS: "darwin", Role: "worker", Home: t.TempDir()}, Node: cfg}
	if unit := mac.UnitText(); strings.Contains(unit, "RunAtLoad") || strings.Contains(unit, "SuccessfulExit") {
		t.Fatalf("Off worker would start at load: %s", unit)
	}
	Service = func(_ context.Context, name string, args ...string) error {
		if name != "launchctl" || args[0] != "bootout" && args[0] != "bootstrap" {
			t.Fatalf("unexpected service activation: %s %v", name, args)
		}
		return nil
	}
	if err := mac.start(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func publisherKeys(t *testing.T) (ed25519.PublicKey, string) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	der, _ := x509.MarshalPKCS8PrivateKey(priv)
	path := filepath.Join(t.TempDir(), "signing.pem")
	os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600)
	return pub, path
}

func manifest(version string) Manifest {
	m := Manifest{Version: version, WorkerProtocol: contract.WorkerProtocol}
	for _, t := range Targets {
		m.Artifacts = append(m.Artifacts, Artifact{t.OS, t.Arch, "myce-" + t.OS + "-" + t.Arch, strings.Repeat("a", 64), 10})
	}
	return m
}

// Release verification refuses a bad signature, a foreign key without
// rotation, and a downgrade; it accepts a newer signed release.
func TestReleaseApproval(t *testing.T) {
	pub, keyFile := publisherKeys(t)
	other, _ := publisherKeys(t)
	signed, err := Sign(manifest("v7.0.0"), keyFile)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(signed, other); err == nil {
		t.Fatal("a signature from another key verified")
	}
	var tampered Signed
	json.Unmarshal(signed, &tampered)
	tampered.Manifest = []byte(strings.Replace(string(tampered.Manifest), "v7.0.0", "v7.9.9", 1))
	bad, _ := json.Marshal(tampered)
	if _, err := Verify(bad, pub); err == nil {
		t.Fatal("a tampered manifest verified")
	}
	first, err := Approve(Approval{Signed: signed, Key: pub, Origin: "https://releases.example/v7.0.0", Provision: true}, Release{}, false)
	if err != nil {
		t.Fatal(err)
	}
	newer, _ := Sign(manifest("v7.0.1"), keyFile)
	for name, a := range map[string]Approval{
		"foreign key": {Signed: newer, Key: other, Origin: "https://r.example/v7.0.1"},
		"downgrade":   {Signed: signed, Key: pub, Origin: "https://r.example/v7.0.0"},
		"http origin": {Signed: newer, Key: pub, Origin: "http://r.example/v7.0.1"},
	} {
		if _, err := Approve(a, first, true); err == nil {
			t.Errorf("%s approved", name)
		}
	}
	if r, err := Approve(Approval{Signed: newer, Key: pub, Origin: "https://r.example/v7.0.1/"}, first, true); err != nil || r.Manifest.Version != "v7.0.1" || r.Origin != "https://r.example/v7.0.1" {
		t.Fatalf("%+v %v", r, err)
	}
}

// A ticket redeems once, only over the pinned identity; the joined machine
// is installed with the pin and reaches the queue through it.
func TestJoinValidatesInviteBeforePreparingTheWorker(t *testing.T) {
	validPin := strings.Repeat("a", 64)
	for _, tc := range []struct{ queue, pin, failure string }{
		{"https://example.invalid", "", "--pin"},
		{"http://example.invalid", validPin, "HTTPS"},
		{"https://example.invalid", "bad", "fingerprint"},
	} {
		if _, err := planJoin([]string{"--queue", tc.queue, "--pin", tc.pin, "--ticket", "example"}, io.Discard); err == nil || !strings.Contains(err.Error(), tc.failure) {
			t.Fatalf("invalid invite failed without %q: %v", tc.failure, err)
		}
	}
}

type networkNotice struct{ shown atomic.Bool }

func (n *networkNotice) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("Local Network")) {
		n.shown.Store(true)
	}
	return len(p), nil
}

func TestJoinExplainsLocalNetworkBeforeRedeeming(t *testing.T) {
	var notice networkNotice
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !notice.shown.Load() {
			t.Error("contacted the queue before explaining Local Network access")
		}
		w.WriteHeader(http.StatusBadRequest)
		reply(w, contract.APIError{Code: "invite_invalid", Message: "expired invite"})
	}))
	defer srv.Close()
	j := workerJoin{
		setup: Setup{Layout: Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}, Node: contract.NodeConfig{Host: "new-worker"}},
		queue: srv.URL, pin: contract.Fingerprint(srv.Certificate().Raw), ticket: "example",
	}
	if err := j.run(t.Context(), io.Discard, &notice); err == nil || !strings.Contains(err.Error(), "expired invite") {
		t.Fatalf("join did not report the failed redemption: %v", err)
	}
}

func TestInviteRedeemJoin(t *testing.T) {
	noService(t)
	// Like the real browse, the stream ends only when its context does.
	discover = func(ctx context.Context) (<-chan string, error) {
		c := make(chan string)
		go func() { <-ctx.Done(); close(c) }()
		return c, nil
	}
	browseFor = 50 * time.Millisecond
	t.Cleanup(func() { discover, browseFor = Discover, 5*time.Second })
	q := &settings{m: map[string][]byte{}}
	cert, pin, err := testIdentity(IdentityPath(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	join, fleet := Handlers(q, pin, fleetToken, nil)
	root := t.TempDir()
	l, _ := localLayout(root, "worker")
	mux := http.NewServeMux()
	mux.Handle("/api/invites", join)
	mux.Handle("/api/invites/redeem", join)
	mux.Handle("/api/fleet/", fleet)
	mux.HandleFunc("GET /api/policy", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, contract.PolicyDocument{YAML: contract.DefaultPolicy})
	})
	mux.HandleFunc("POST /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fleetToken {
			w.WriteHeader(401)
			return
		}
		cfg, err := client.ReadInstalled(l.Config())
		if err != nil || cfg.Host == "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var spec contract.Spec
		if err := json.NewDecoder(r.Body).Decode(&spec); err != nil ||
			!slices.Equal(spec.AllowedMachines, []string{cfg.Host}) || !slices.Equal(spec.Run.Command, []string{"echo", "hello"}) {
			t.Errorf("join setup submitted the wrong job: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		reply(w, contract.Job{ID: "setup", State: contract.StateQueued})
	})
	mux.HandleFunc("GET /api/jobs/setup", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fleetToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		cfg, err := client.ReadInstalled(l.Config())
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		reply(w, contract.Job{ID: "setup", State: contract.StateSucceeded, Machine: cfg.Host})
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()

	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken, HTTP: &http.Client{Transport: contract.PinnedTransport(pin)}})
	var inv Invitation
	if err := c.Call(context.Background(), http.MethodPost, "/api/invites", map[string]int{"expires_seconds": 60}, &inv); err != nil || inv.Fingerprint != pin {
		t.Fatalf("%+v %v", inv, err)
	}
	if _, _, err := redeem(context.Background(), srv.URL, "wrong-pin", inv.Ticket, "machine"); err == nil {
		t.Fatal("redeemed against an unpinned identity")
	}
	var out, errOut bytes.Buffer
	if code := Main([]string{"join", "--queue", srv.URL, "--pin", pin, "--ticket", inv.Ticket, "--root", root, "--storage-gb", "500"}, &out, &errOut); code != 0 {
		t.Fatalf("join exit %d: %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "finished its setup job") || !strings.Contains(out.String(), "is in the fleet") || strings.Contains(out.String()+errOut.String(), fleetToken) {
		t.Fatalf("join output %q %q", out.String(), errOut.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if token, got, err := client.Authority(cfg); err != nil || got != pin || token != fleetToken || cfg.Queue != srv.URL || cfg.JoiningFile != l.JoiningFile() || cfg.StorageGB != 500 {
		t.Fatalf("%+v %v", cfg, err)
	}
	if _, _, err := redeem(context.Background(), srv.URL, pin, inv.Ticket, "machine"); err == nil {
		t.Fatal("a ticket redeemed twice")
	}

	// Reinvite the same dedicated worker after the owner disables retention.
	t.Setenv(contract.EnvQueue, "")
	t.Setenv(contract.EnvToken, "")
	if err := os.WriteFile(filepath.Join(l.State(), "session"), []byte("saved session"), 0o600); err != nil {
		t.Fatal(err)
	}
	setRole := func(role string) {
		t.Helper()
		if Main([]string{"install", "worker", "--root", root, "--storage-role=" + role}, &out, &errOut) != 0 {
			t.Fatal(errOut.String())
		}
	}
	setRole(contract.NoRetainedData)
	if err := c.Call(t.Context(), http.MethodPost, "/api/invites", map[string]int{"expires_seconds": 60}, &inv); err != nil {
		t.Fatal(err)
	}
	if Main([]string{"join", "--queue", srv.URL, "--pin", pin, "--ticket", inv.Ticket, "--root", root}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	again, err := client.ReadInstalled(l.Config())
	if err != nil || again.Host != cfg.Host || again.StorageRole != contract.NoRetainedData || again.StorageGB != 500 {
		t.Fatalf("reinvite kept identity=%t, storage role=%q, storage %g GB: %v", again.Host == cfg.Host, again.StorageRole, again.StorageGB, err)
	}
	setRole("")
	if cleared, err := client.ReadInstalled(l.Config()); err != nil || cleared.StorageRole != "" || cleared.StorageGB != 500 {
		t.Fatalf("explicit clear left storage role %q, storage %g GB: %v", cleared.StorageRole, cleared.StorageGB, err)
	}
	if Main([]string{"install", "worker", "--root", root, "--storage-gb", "200"}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	if changed, err := client.ReadInstalled(l.Config()); err != nil || changed.StorageGB != 200 {
		t.Fatalf("storage reservation not changed: %g GB: %v", changed.StorageGB, err)
	}
}

func signedReleaseFixture(t *testing.T) (Release, []byte) {
	t.Helper()
	pub, keyFile := publisherKeys(t)
	binary := fakeRelease("v7.1.0")
	m := manifest("v7.1.0")
	for i := range m.Artifacts {
		m.Artifacts[i].SHA256, m.Artifacts[i].Size = digest(binary), int64(len(binary))
	}
	signed, err := Sign(m, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return Release{Manifest: m, Signed: signed, Key: pub}, binary
}

// Upgrade verifies the artifact against the signed manifest before it
// replaces the binary at the same path.
func TestUpgradeReplacesVerifiedBinary(t *testing.T) {
	release, binary := signedReleaseFixture(t)
	release.Origin = "https://r.example/v7.1.0"
	serve := binary
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/fleet/release", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(release)
	})
	mux.HandleFunc("GET /api/fleet/artifact", func(w http.ResponseWriter, r *http.Request) { w.Write(serve) })
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken})
	exe := filepath.Join(t.TempDir(), "myce")
	os.WriteFile(exe, []byte("old"), 0o755)

	valid := release.Signed
	release.Signed = bytes.Replace(valid, []byte(release.Manifest.Version), []byte("v7.9.9"), 1)
	target := contract.ReleaseTarget{Version: release.Manifest.Version, SHA256: digest(binary)}
	if err := Upgrade(context.Background(), c, target, exe); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("tampered manifest: %v", err)
	}
	release.Signed = valid
	serve = []byte("#!/bin/sh\necho bad\n")
	if err := Upgrade(context.Background(), c, contract.ReleaseTarget{Version: release.Manifest.Version, SHA256: digest(binary)}, exe); err == nil {
		t.Fatal("an unverified artifact was installed")
	}
	if b, _ := os.ReadFile(exe); string(b) != "old" {
		t.Fatal("a failed upgrade touched the binary")
	}
	serve = binary
	if err := Upgrade(context.Background(), c, contract.ReleaseTarget{Version: release.Manifest.Version, SHA256: digest(binary)}, exe); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(exe); !bytes.Equal(b, binary) {
		t.Fatalf("binary %q", b)
	}

	// The CLI of a machine without a role upgrades itself, only once the queue
	// runs the release.
	cli := func() (int, string) {
		var out, errOut bytes.Buffer
		code := Main([]string{"upgrade", "--queue", srv.URL, "--token", fleetToken, "--joining-file", ""}, &out, &errOut)
		return code, errOut.String()
	}
	if code, msg := cli(); code == 0 || !strings.Contains(msg, "has not finished installing") {
		t.Fatalf("upgrade before the queue runs the release: %d %s", code, msg)
	}
}

func TestUpgradeResumesInterruptedArtifact(t *testing.T) {
	for _, mode := range []string{"publisher supports range", "publisher serves whole files"} {
		t.Run(mode, func(t *testing.T) {
			release, binary := signedReleaseFixture(t)
			var requests atomic.Int32
			publisher := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch requests.Add(1) {
				case 1:
					if r.Header.Get("Range") != "" {
						t.Error("initial request had a range")
					}
					// Close the response early with its original content length.
					w.Header().Set("Content-Length", strconv.Itoa(len(binary)))
					w.Write(binary[:7])
					return
				case 2:
					if got := r.Header.Get("Range"); got != "bytes=7-" {
						t.Errorf("publisher resume range = %q, want bytes=7-", got)
					}
				default:
					t.Error("unexpected additional download")
				}
				if mode == "publisher supports range" {
					http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(binary))
				} else {
					w.Write(binary)
				}
			}))
			defer publisher.Close()
			r, err := Approve(Approval{Signed: release.Signed, Key: release.Key, Origin: publisher.URL,
				CACert: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: publisher.Certificate().Raw}))}, Release{}, false)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			q := &settings{m: map[string][]byte{contract.SettingRelease: raw}}
			mux := http.NewServeMux()
			mux.Handle("/api/fleet/", fleetHandler(q, nil))
			mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "{}") })
			queue := httptest.NewServer(mux)
			defer queue.Close()
			c, err := client.New(client.Config{Queue: queue.URL, Token: fleetToken})
			if err != nil {
				t.Fatal(err)
			}
			exe := filepath.Join(t.TempDir(), "myce")
			if err := os.WriteFile(exe, []byte("old"), 0o755); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := Upgrade(ctx, c, *r.Target(goruntime.GOOS, goruntime.GOARCH), exe); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(exe); err != nil || !bytes.Equal(got, binary) {
				t.Fatalf("installed binary = %q, %v", got, err)
			}
			if got := requests.Load(); got != 2 {
				t.Fatalf("publisher requests = %d, want initial transfer and resume", got)
			}
		})
	}
}

func digest(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func TestInviteLineAndBuildTargets(t *testing.T) {
	line, err := inviteLine(Release{Manifest: manifest("v7.0.0"), Origin: "https://r.example/v7.0.0"}, "https://queue.example:7443", "PIN+/=", "TICKET")
	if err != nil || !strings.HasPrefix(line, "sh -c '") || !strings.Contains(line, "--pin") || !strings.Contains(line, "TICKET") || strings.Contains(line, "\n") {
		t.Fatalf("%q %v", line, err)
	}
	var out bytes.Buffer
	if Main([]string{"release", "build-targets"}, &out, &out) != 0 || out.String() != "linux amd64 0\nlinux arm64 0\ndarwin arm64 1\n" {
		t.Fatalf("%q", out.String())
	}
}

// Approval installs the release on the queue first: the queue fetches its
// own artifact from the publisher, refuses the approval when the bytes don't
// match the signed manifest, and otherwise replaces its binary and restarts.
// Workers are sent the release only once the queue runs it (Converge).
func TestApprovalUpgradesQueueFirst(t *testing.T) {
	release, binary := signedReleaseFixture(t)
	serve := []byte("#!/bin/sh\necho tampered\n")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(serve) }))
	defer srv.Close()
	ca := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}))

	exe := filepath.Join(t.TempDir(), "myce")
	os.WriteFile(exe, []byte("old"), 0o755)
	restarted := make(chan struct{}, 2)
	self := &Self{Running: "v7.0.0", Exe: exe}
	q := &settings{m: map[string][]byte{}}
	queue := httptest.NewServer(fleetHandler(q, self))
	defer queue.Close()
	// The restart closes every connection, the approval's included: its
	// reply must already be whole.
	self.Restart = func() { queue.CloseClientConnections(); restarted <- struct{}{} }
	type result struct {
		Code  int
		Body  string
		Close bool
	}
	post := func() result {
		body, _ := json.Marshal(Approval{Signed: release.Signed, Key: release.Key, Origin: srv.URL + "/v7.1.0", CACert: ca, Provision: true})
		resp, err := http.Post(queue.URL+"/api/fleet/release", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("approval reply cut short: %v", err)
		}
		return result{resp.StatusCode, string(b), resp.Close}
	}
	stored := func() []byte { b, _ := q.Setting(context.Background(), contract.SettingRelease); return b }
	targets := func() map[string]contract.ReleaseTarget {
		var f contract.FleetRelease
		json.Unmarshal(stored(), &f)
		return f.Targets
	}

	if rec := post(); rec.Code != 502 || stored() != nil || len(restarted) != 0 {
		t.Fatalf("tampered artifact: %d %s, restarted %d", rec.Code, rec.Body, len(restarted))
	}
	if b, _ := os.ReadFile(exe); string(b) != "old" {
		t.Fatal("a refused approval touched the queue binary")
	}
	serve = binary
	if rec := post(); rec.Code != 200 || !rec.Close || !strings.Contains(rec.Body, `"approved_version":"v7.1.0"`) {
		t.Fatalf("approval: %d %s", rec.Code, rec.Body)
	}
	<-restarted
	if b, _ := os.ReadFile(exe); !bytes.Equal(b, binary) {
		t.Fatalf("queue binary %q", b)
	}
	if rec := post(); rec.Code != 200 || len(restarted) != 0 {
		t.Fatalf("lost approval reply caused a second restart: %+v", rec)
	}
	if len(targets()) != 0 {
		t.Fatal("workers were sent the release before the queue ran it")
	}

	// The restarted queue runs v7.1.0: workers are sent it.
	self.Running = "v7.1.0"
	if restart, err := self.Converge(context.Background(), q); restart || err != nil {
		t.Fatalf("converge on the approved release: %v %v", restart, err)
	}
	if got := targets()[runtimeTarget()]; got.Version != "v7.1.0" || got.SHA256 != digest(binary) {
		t.Fatalf("targets %+v", targets())
	}
	if rec := post(); rec.Code != 200 || len(restarted) != 0 || len(targets()) == 0 {
		t.Fatalf("approval retry lost running targets: %+v", rec)
	}
	q.mu.Lock()
	writes := q.writes
	q.mu.Unlock()
	if writes != 2 {
		t.Fatalf("expected one approval and one activation, got %d writes", writes)
	}
	// An older queue binary put back by hand converges to the approval.
	self.Running = "v7.0.0"
	os.WriteFile(exe, []byte("old"), 0o755)
	if restart, err := self.Converge(context.Background(), q); !restart || err != nil {
		t.Fatalf("converge from an older binary: %v %v", restart, err)
	}
	if len(targets()) != 0 {
		t.Fatal("workers were left a release this queue does not run")
	}
	// A release can be named to workers and still fail to serve. A newer build
	// installed to recover the queue is neither replaced nor restarted, and no
	// machine is sent the older release, before or after another restart.
	self.Running = "v7.1.0"
	if restart, err := self.Converge(context.Background(), q); restart || err != nil || len(targets()) == 0 {
		t.Fatalf("workers not sent the running release: %v %v", restart, err)
	}
	recovered := fakeRelease("v7.2.0")
	os.WriteFile(exe, recovered, 0o755)
	self.Running = "v7.2.0"
	if restart, err := self.Converge(context.Background(), q); restart || err != nil {
		t.Fatalf("converge from a recovered queue: %v %v", restart, err)
	}
	if restart, err := self.Converge(context.Background(), q); restart || err != nil || len(targets()) != 0 {
		t.Fatalf("recovered queue sends the release it replaced: %v %v %+v", restart, err, targets())
	}
	resp, err := http.Get(queue.URL + "/api/fleet/artifact?os=" + goruntime.GOOS + "&arch=" + goruntime.GOARCH)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 404 {
		t.Fatalf("recovered queue serves the release it replaced: %d", resp.StatusCode)
	}
	join, _ := Handlers(q, "PIN", "", self)
	invite := httptest.NewRecorder()
	join.ServeHTTP(invite, httptest.NewRequest("POST", "/api/invites", strings.NewReader(`{"expires_seconds":60}`)))
	var inv Invitation
	if err := json.Unmarshal(invite.Body.Bytes(), &inv); err != nil || invite.Code != 200 || inv.Release != nil {
		t.Fatalf("invited machines get the release it replaced: %d %s", invite.Code, invite.Body)
	}
	self.Running = "v7.0.0"
	if restart, err := self.Converge(context.Background(), q); restart || !errors.Is(err, errNewerInstalled) {
		t.Fatalf("an older release replaced a newer one: %v %v", restart, err)
	}
	if b, _ := os.ReadFile(exe); !bytes.Equal(b, recovered) {
		t.Fatalf("recovered binary became %q", b)
	}
}

// Versions order by date, so approving one from a clock that ran ahead would
// refuse every release after it.
func TestApprovalRefusesFutureVersion(t *testing.T) {
	pub, keyFile := publisherKeys(t)
	for _, c := range []struct {
		at   time.Time
		code int
	}{{time.Now().Add(-time.Minute), 200}, {time.Now().Add(time.Hour), 409}} {
		signed, err := Sign(manifest("v7.0."+c.at.UTC().Format("20060102150405")+"-g0123456"), keyFile)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := json.Marshal(Approval{Signed: signed, Key: pub, Origin: "https://r.example", Provision: true})
		q := &settings{m: map[string][]byte{}}
		rec := httptest.NewRecorder()
		fleetHandler(q, nil).ServeHTTP(rec, httptest.NewRequest("POST", "/api/fleet/release", bytes.NewReader(body)))
		if rec.Code != c.code || (len(q.m) == 1) != (c.code == 200) {
			t.Errorf("dated %v: %d %s", c.at, rec.Code, rec.Body)
		}
	}
}

// A release that reports another version would be restarted into forever, so
// it is refused before the approval is stored.
func TestEnsureRefusesMisreportedRelease(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "myce")
	os.WriteFile(exe, []byte("old"), 0o755)
	wrong := fakeRelease("v7.0.9")
	b := Build{Version: "v7.1.0", SHA256: digest(wrong), Fetch: func(_ context.Context, path string) error { return os.WriteFile(path, wrong, 0o755) }}
	committed := func() error { t.Error("committed a misreported release"); return nil }
	if err := Ensure(t.Context(), exe, b, committed); err == nil {
		t.Fatal("installed a misreported release")
	}
	if got, _ := os.ReadFile(exe); string(got) != "old" {
		t.Fatalf("refused release replaced the binary: %q", got)
	}
	// The same file already installed is no safer to restart into.
	os.WriteFile(exe, wrong, 0o755)
	if err := Ensure(t.Context(), exe, b, committed); err == nil {
		t.Fatal("accepted an installed misreported release")
	}
}

func fakeRelease(version string) []byte {
	return []byte("#!/bin/sh\necho '{\"version\":\"" + version + "\"}'\n")
}

func runtimeTarget() string { return goruntime.GOOS + "/" + goruntime.GOARCH }

func TestDarwinUnitCreatesPrivateServiceLog(t *testing.T) {
	s := Setup{Layout: Layout{Root: t.TempDir(), Home: "home", OS: "darwin", Role: "worker"}}
	if err := os.MkdirAll(s.State(), 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.applyUnit(t.Context()); err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(s.base(), "service.log")
	if st, err := os.Stat(log); err != nil || st.Mode().Perm() != 0600 {
		t.Fatalf("service log: %v %v", st, err)
	}
	if err := os.WriteFile(log, []byte("previous run"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.applyUnit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if contents, err := os.ReadFile(log); err != nil || string(contents) != "previous run" {
		t.Fatalf("reinstall changed the log: %q, %v", contents, err)
	}
}
