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
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestDeviceMemorySystemWorkerReinstall(t *testing.T) {
	layout := Layout{Root: t.TempDir(), Home: "/home/worker", OS: "linux", Role: "worker"}
	setup := Plan(layout, contract.NodeConfig{UnitEnv: "/home/worker/gpu.env"})
	setup.SystemDmem = true
	if err := setup.startDmem(t.Context()); err != nil {
		t.Fatal(err)
	}
	reinstall := Plan(layout, setup.Node)
	if !reinstall.SystemDmem || reinstall.Node.Slice != "myce-worker.service" {
		t.Fatalf("reinstall dropped device-memory service setup")
	}
	helper, err := os.ReadFile(layout.systemUnit(dmemHelper))
	if err != nil {
		t.Fatal(err)
	}
	worker := setup.dmemUnits(1000)["myce-worker.service"]
	for _, setting := range []string{"User=1000", "Wants=" + dmemHelper, "After=" + dmemHelper, "Slice=" + dmemSlice, "DelegateSubgroup=worker", "KillMode=process", "EnvironmentFile=/home/worker/gpu.env"} {
		if !strings.Contains(worker, setting+"\n") {
			t.Errorf("system worker is missing %s", setting)
		}
	}
	if strings.Contains(string(helper), "EnvironmentFile") || !strings.Contains(string(helper), "sh /sys/fs/cgroup /sys/fs/cgroup/"+dmemSlice) {
		t.Fatalf("privileged helper is outside the Mycelium slice or loads the worker environment")
	}
	if err := layout.stopDmem(t.Context()); err != nil || layout.dmemInstalled() {
		t.Fatalf("remove system units: %v", err)
	}
}

func TestDmemBootHelperEnablesParentBeforeSlice(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("systemd requires a Unix shell")
	}
	root := t.TempDir()
	slice := filepath.Join(root, dmemSlice)
	if err := os.Mkdir(slice, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(dir, file, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, file), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(root, "cgroup.controllers", "cpu memory dmem")
	write(slice, "cgroup.controllers", "cpu memory") // child has no controller on a clean boot
	run := func() ([]byte, error) {
		return exec.CommandContext(t.Context(), "/bin/sh", "-ec", dmemEnableScript, "sh", root, slice).CombinedOutput()
	}
	if out, err := run(); err == nil || !bytes.Contains(out, []byte("dmem unavailable")) {
		t.Fatalf("unavailable controller was silent: %v %s", err, out)
	}
	check := func(dir string) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, "cgroup.subtree_control"))
		if err != nil || string(data) != "+dmem" {
			t.Fatalf("missing controller write: %q %v", data, err)
		}
	}
	check(root)
	write(slice, "cgroup.controllers", "cpu memory dmem")
	if out, err := run(); err != nil {
		t.Fatalf("delegation chain failed: %v %s", err, out)
	}
	check(slice)
}

const fleetToken = "fleet-secret-token-abc"

// settings is a Queue fake holding only settings.
type settings struct {
	contract.Queue
	mu sync.Mutex
	m  map[string][]byte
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
	return nil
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

// Install writes binary, 0600 credentials, config and unit under the root
// and touches nothing outside it.
func TestInstallIntoRoot(t *testing.T) {
	noService(t)
	root := t.TempDir()
	t.Setenv(contract.EnvToken, fleetToken)
	var out, errOut bytes.Buffer
	code := Main([]string{"install", "worker", "--root", root, "--queue", "http://queue.example:7331", "--personal"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	l, _ := localLayout(root, "worker")
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.Queue != "http://queue.example:7331" || !cfg.Personal || cfg.Credentials != l.Credentials() || cfg.StateRoot != l.State() {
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
	if strings.Contains(out.String()+errOut.String(), fleetToken) {
		t.Fatal("install printed the token")
	}
	// A reinstall keeps the host ID it already had.
	os.WriteFile(l.Config(), []byte(`{"host":"kept-id","credentials":"`+l.Credentials()+`"}`), 0o600)
	if Main([]string{"install", "worker", "--root", root, "--queue", "http://q:1"}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	if cfg, _ := client.ReadInstalled(l.Config()); cfg.Host != "kept-id" {
		t.Fatalf("host %q", cfg.Host)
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
	first, err := approve(Approval{Signed: signed, Key: pub, Origin: "https://releases.example/v7.0.0", Provision: true}, Release{}, false)
	if err != nil {
		t.Fatal(err)
	}
	newer, _ := Sign(manifest("v7.0.1"), keyFile)
	for name, a := range map[string]Approval{
		"foreign key": {Signed: newer, Key: other, Origin: "https://r.example/v7.0.1"},
		"downgrade":   {Signed: signed, Key: pub, Origin: "https://r.example/v7.0.0"},
		"http origin": {Signed: newer, Key: pub, Origin: "http://r.example/v7.0.1"},
	} {
		if _, err := approve(a, first, true); err == nil {
			t.Errorf("%s approved", name)
		}
	}
	if r, err := approve(Approval{Signed: newer, Key: pub, Origin: "https://r.example/v7.0.1/"}, first, true); err != nil || r.Manifest.Version != "v7.0.1" || r.Origin != "https://r.example/v7.0.1" {
		t.Fatalf("%+v %v", r, err)
	}
}

// A ticket redeems once, only over the pinned identity; the joined machine
// is installed with the pin and reaches the queue through it.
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
	host, _ := os.Hostname()
	mux := http.NewServeMux()
	mux.Handle("/api/invites", join)
	mux.Handle("/api/invites/redeem", join)
	mux.Handle("/api/fleet/", fleet)
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fleetToken {
			w.WriteHeader(401)
			return
		}
		json.NewEncoder(w).Encode(contract.CompactStatus{Machines: []contract.CompactMachine{{ID: host}}})
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()

	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken, HTTP: &http.Client{Transport: client.PinnedTransport(pin)}})
	var inv Invitation
	if err := c.Call(context.Background(), http.MethodPost, "/api/invites", map[string]int{"expires_seconds": 60}, &inv); err != nil || inv.Fingerprint != pin {
		t.Fatalf("%+v %v", inv, err)
	}
	if _, _, err := redeem(context.Background(), srv.URL, "wrong-pin", inv.Ticket, host); err == nil {
		t.Fatal("redeemed against an unpinned identity")
	}
	root := t.TempDir()
	var out, errOut bytes.Buffer
	if code := Main([]string{"join", "--queue", srv.URL, "--pin", pin, "--ticket", inv.Ticket, "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("join exit %d: %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "is in the fleet") || strings.Contains(out.String()+errOut.String(), fleetToken) {
		t.Fatalf("join output %q %q", out.String(), errOut.String())
	}
	l, _ := localLayout(root, "worker")
	cfg, err := client.ReadInstalled(l.Config())
	if token, got, err := client.Authority(cfg); err != nil || got != pin || token != fleetToken || cfg.Queue != srv.URL || cfg.JoiningFile != l.JoiningFile() {
		t.Fatalf("%+v %v", cfg, err)
	}
	if _, _, err := redeem(context.Background(), srv.URL, pin, inv.Ticket, host); err == nil {
		t.Fatal("a ticket redeemed twice")
	}
}

// Upgrade verifies the artifact against the signed manifest before it
// replaces the binary at the same path.
func TestUpgradeReplacesVerifiedBinary(t *testing.T) {
	pub, keyFile := publisherKeys(t)
	binary := []byte("#!/bin/sh\necho new\n")
	m := manifest("v7.1.0")
	for i := range m.Artifacts {
		m.Artifacts[i].SHA256, m.Artifacts[i].Size = digest(binary), int64(len(binary))
	}
	signed, _ := Sign(m, keyFile)
	serve := binary
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/fleet/release", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(Release{Signed: signed, Key: pub, Manifest: m, Origin: "https://r.example/v7.1.0"})
	})
	mux.HandleFunc("GET /api/fleet/artifact", func(w http.ResponseWriter, r *http.Request) { w.Write(serve) })
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken})
	exe := filepath.Join(t.TempDir(), "myce")
	os.WriteFile(exe, []byte("old"), 0o755)

	serve = []byte("#!/bin/sh\necho bad\n")
	if _, err := Upgrade(context.Background(), c, "v7.0.0", exe); err == nil {
		t.Fatal("an unverified artifact was installed")
	}
	if b, _ := os.ReadFile(exe); string(b) != "old" {
		t.Fatal("a failed upgrade touched the binary")
	}
	serve = binary
	if v, err := Upgrade(context.Background(), c, "v7.0.0", exe); err != nil || v != "v7.1.0" {
		t.Fatalf("%s %v", v, err)
	}
	if b, _ := os.ReadFile(exe); !bytes.Equal(b, binary) {
		t.Fatalf("binary %q", b)
	}
}

func digest(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

func TestInviteLineAndBuildTargets(t *testing.T) {
	line, err := inviteLine(Release{Manifest: manifest("v7.0.0"), Origin: "https://r.example/v7.0.0"}, "https://queue.example:7443", "PIN+/=", "TICKET")
	if err != nil || !strings.HasPrefix(line, "sh -c '") || !strings.Contains(line, "--pin") || !strings.Contains(line, "TICKET") || strings.Contains(line, "\n") {
		t.Fatalf("%q %v", line, err)
	}
	origin, pin, ticket := "https://queue.example:7443", strings.Repeat("ab", 32), "one-use+ticket"
	address, digest, code, err := parseAppInvite(strings.NewReader(appInvite(origin, pin, ticket) + "\n"))
	if err != nil || address != origin || digest != pin || code != ticket {
		t.Fatal("app code did not round-trip")
	}
	if _, _, _, err := parseAppInvite(strings.NewReader(appInvite("http://queue.example", pin, ticket))); !errors.Is(err, invalidAppInvite) {
		t.Fatal("app code accepted an unencrypted endpoint")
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
	pub, keyFile := publisherKeys(t)
	binary := []byte("#!/bin/sh\necho v7.1.0\n")
	m := manifest("v7.1.0")
	for i := range m.Artifacts {
		m.Artifacts[i].SHA256, m.Artifacts[i].Size = digest(binary), int64(len(binary))
	}
	signed, _ := Sign(m, keyFile)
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
		Code int
		Body string
	}
	post := func() result {
		body, _ := json.Marshal(Approval{Signed: signed, Key: pub, Origin: srv.URL + "/v7.1.0", CACert: ca, Provision: true})
		resp, err := http.Post(queue.URL+"/api/fleet/release", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("approval reply cut short: %v", err)
		}
		return result{resp.StatusCode, string(b)}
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
	if rec := post(); rec.Code != 200 || !strings.Contains(rec.Body, `"approved_version":"v7.1.0"`) {
		t.Fatalf("approval: %d %s", rec.Code, rec.Body)
	}
	<-restarted
	if b, _ := os.ReadFile(exe); !bytes.Equal(b, binary) {
		t.Fatalf("queue binary %q", b)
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
	// An older queue binary put back by hand converges to the approval.
	self.Running = "v7.0.0"
	os.WriteFile(exe, []byte("old"), 0o755)
	if restart, err := self.Converge(context.Background(), q); !restart || err != nil {
		t.Fatalf("converge from an older binary: %v %v", restart, err)
	}
	// A binary that is the artifact but reports another version would only
	// restart into itself again.
	if restart, err := self.Converge(context.Background(), q); restart || err == nil {
		t.Fatalf("converge into a misreported binary: %v %v", restart, err)
	}
}

func runtimeTarget() string { return goruntime.GOOS + "/" + goruntime.GOARCH }
