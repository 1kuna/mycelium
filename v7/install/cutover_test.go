package install

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/cutover"
)

// r677 writes an r6.77 install of role at the layout: its config (r6.77's
// keys), its state folder with its database, and its credential.
func r677(t *testing.T, l Layout, extra map[string]any) {
	t.Helper()
	base := filepath.Dir(l.Config())
	cfg := map[string]any{"role": l.Role, "host_id": "custom-id", "name": "custom-id", "state_dir": filepath.Join(base, "state"),
		"db": filepath.Join(base, "state", "myce.db"), "credentials": filepath.Join(base, "credentials.json"), "slice": "myce.slice"}
	for k, v := range extra {
		cfg[k] = v
	}
	data, _ := json.Marshal(cfg)
	os.MkdirAll(filepath.Join(base, "state"), 0o700)
	os.WriteFile(l.Config(), data, 0o600)
	os.WriteFile(filepath.Join(base, "state", "myce.db"), []byte("r6.77 database"), 0o600)
}

// pinnedQueue serves the queue's host maintenance read over a pinned TLS
// identity, answering with role for every machine it knows (known).
func pinnedQueue(t *testing.T, role string, known ...string) (address, pin string) {
	t.Helper()
	cert, pin, err := testIdentity(filepath.Join(t.TempDir(), "identity.json"))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/hosts/{id}/maintenance", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fleetToken || !slices.Contains(known, r.PathValue("id")) {
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(contract.APIError{Code: "machine_unknown"})
			return
		}
		st := contract.HostState{Machine: r.PathValue("id"), Role: role}
		if role == "interactive" {
			st.SliceGB, st.SliceCores = 6, 3
		}
		json.NewEncoder(w).Encode(st)
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.URL, pin
}

// An r6.77 worker that joined through the pinned endpoint swaps in place
// with no flags and no MYCE_TOKEN: it keeps its host ID, its queue address
// and its joining file byte for byte, and v7's state never lands in r6.77's.
// It keeps the settings its carried jobs and placement depend on: the NAS
// root, the owner's reserve, native roots, and the role and shared-host
// allowances r6.77's queue held.
func TestInPlaceSwapOfPinnedWorker(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	l, _ := localLayout(root, "worker")
	address, pin := pinnedQueue(t, "interactive", "custom-id")
	joining := []byte(`{"nas_identity":{"x":1},"version":1,"fingerprint":"` + pin + `","token":"` + fleetToken + `","address":"` + address + `"}`)
	os.MkdirAll(filepath.Dir(l.Config()), 0o700)
	os.WriteFile(l.JoiningFile(), joining, 0o600)
	r677(t, l, map[string]any{"queue": address, "joining_file": l.JoiningFile(), "path": "/opt/tools/bin:/usr/bin:/bin", "nas": "/mnt/fleet",
		"reserve_host_memory_gb": 4, "native_read_roots": []string{"/data"}, "native_execute_roots": []string{"/opt/tools"}})

	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "worker", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.Host != "custom-id" || cfg.Queue != address || cfg.JoiningFile != l.JoiningFile() || cfg.Credentials != "" || cfg.Path != "/opt/tools/bin:/usr/bin:/bin" {
		t.Fatalf("config %+v %v", cfg, err)
	}
	if cfg.NASRoot != "/mnt/fleet" || cfg.ReserveGB != 4 || cfg.Role != "interactive" || !slices.Equal(cfg.ReadRoots, []string{"/data"}) || !slices.Equal(cfg.ExecRoots, []string{"/opt/tools"}) {
		t.Fatalf("settings not carried: nas %q reserve %v role %q read %v exec %v", cfg.NASRoot, cfg.ReserveGB, cfg.Role, cfg.ReadRoots, cfg.ExecRoots)
	}
	if cfg.SliceGB != 6 || cfg.SliceCores != 3 {
		t.Fatalf("shared host allowances not carried: %v GB, %v cores", cfg.SliceGB, cfg.SliceCores)
	}
	// A reinstall keeps what the first install wrote; flags still win.
	if code := Main([]string{"install", "worker", "--root", root, "--reserve-host-memory-gb", "6", "--storage-role", contract.NoRetainedData}, &out, &errOut); code != 0 {
		t.Fatalf("reinstall exit %d: %s", code, errOut.String())
	}
	if code := Main([]string{"install", "worker", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("carry storage role: %s", errOut.String())
	}
	if again, err := client.ReadInstalled(l.Config()); err != nil || again.StorageRole != contract.NoRetainedData {
		t.Fatalf("storage role lost across reinstall: %q %v", again.StorageRole, err)
	}
	if again, _ := client.ReadInstalled(l.Config()); again.NASRoot != "/mnt/fleet" || again.Role != "interactive" || again.ReserveGB != 6 || again.Slice != cfg.Slice || again.SliceGB != 6 || again.SliceCores != 3 {
		t.Fatalf("reinstall: nas %q role %q reserve %v slice %q", again.NASRoot, again.Role, again.ReserveGB, again.Slice)
	}
	if token, got, err := client.Authority(cfg); err != nil || token != fleetToken || got != pin {
		t.Fatalf("authority: pin %q %v", got, err)
	}
	if got, _ := os.ReadFile(l.JoiningFile()); !bytes.Equal(got, joining) {
		t.Fatalf("joining file rewritten: %s", got)
	}
	if cfg.StateRoot == filepath.Join(filepath.Dir(l.Config()), "state") {
		t.Fatal("v7 state shares r6.77's state folder")
	}
	if strings.Contains(out.String()+errOut.String(), fleetToken) {
		t.Fatal("install printed the token")
	}
}

// An r6.77 queue swaps only onto the staged import of its state, under the
// configured database name, and keeps its joining identity so existing pins
// still match, and the health hook and completion receiver allow-list its
// unit's drop-ins named.
func TestInPlaceQueueStartsFromTheStagedImport(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	l, _ := localLayout(root, "queue")
	base := filepath.Dir(l.Config())
	r677(t, l, map[string]any{"queue": "http://127.0.0.1:7331", "listen": "127.0.0.1:7341", "discovery_listen": "0.0.0.0:47213"})
	os.WriteFile(filepath.Join(base, "credentials.json"), client.CredentialsText(fleetToken, "http://127.0.0.1:7331"), 0o600)
	legacyIdentity := filepath.Join(base, "state", "myce.db.joining", "identity.json")
	os.MkdirAll(filepath.Dir(legacyIdentity), 0o700)
	_, legacyPin, err := testIdentity(legacyIdentity) // r6.77's format
	if err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(l.DropIns(), 0o700)
	os.WriteFile(filepath.Join(l.DropIns(), "10-old.conf"), []byte("[Service]\nEnvironment=MYCE_HEALTH_NOTIFY=/opt/old-hook\n"), 0o600)
	os.WriteFile(filepath.Join(l.DropIns(), "20-env.conf"), []byte("[Service]\nEnvironment=\"MYCE_TOKEN=drop-in-secret\" 'MYCE_HEALTH_NOTIFY=/opt/fleet hooks/notify' OTHER=x\nEnvironment=MYCE_NOTIFY_ALLOW=10.0.0.0/8,receiver.lan\n"), 0o600)

	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "queue", "--root", root}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "import") {
		t.Fatalf("installed over an r6.77 queue with nothing imported: exit %d %s", code, errOut.String())
	}
	// A database file alone is no import: an empty or half-finished one,
	// or one changed after the import sealed it, is refused.
	staged := filepath.Join(root, "staged", "imported.db")
	os.MkdirAll(filepath.Dir(staged), 0o700)
	os.WriteFile(staged, nil, 0o600)
	errOut.Reset()
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "sealed import") {
		t.Fatalf("installed onto a zero-byte database: exit %d %s", code, errOut.String())
	}
	os.Remove(staged)
	rep, err := cutover.Import("../cutover/testdata/r677.jsonl", staged, contract.NewFakeClock(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	if err := cutover.Seal(rep, staged); err == nil {
		t.Fatal("sealed an import whose files were never copied")
	}
	// One file the import holds is in r6.77's store; the seal names it. So
	// is the paused production job's checkpoint, which the seal requires.
	from := t.TempDir()
	os.MkdirAll(filepath.Join(from, "blobs"), 0o700)
	blobSum := sha256.Sum256([]byte("blob"))
	blob := contract.FileRef{SHA256: hex.EncodeToString(blobSum[:]), SizeBytes: 4}
	for _, data := range []string{"blob", "ckpt!", "gen"} {
		s := sha256.Sum256([]byte(data))
		os.WriteFile(filepath.Join(from, "blobs", hex.EncodeToString(s[:])), []byte(data), 0o600)
	}
	rep.Files = append(rep.Files, blob)
	if err := cutover.CopyBlobs(&rep, from, filepath.Dir(staged)); err != nil {
		t.Fatal(err)
	}
	if err := cutover.Seal(rep, staged); err != nil {
		t.Fatal(err)
	}
	// A copied file removed after sealing invalidates the seal.
	copied := filepath.Join(filepath.Dir(staged), "blobs", blob.SHA256[:2], blob.SHA256)
	os.Rename(copied, copied+".gone")
	errOut.Reset()
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), blob.SHA256) {
		t.Fatalf("installed onto an import missing a sealed file: exit %d %s", code, errOut.String())
	}
	os.Rename(copied+".gone", copied)
	// So does a copied file damaged in place at the same size. The copy is a
	// hard link to r6.77's store, so the damage is written to a fresh inode.
	os.Remove(copied)
	os.WriteFile(copied, []byte("blub"), 0o600)
	errOut.Reset()
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), blob.SHA256) {
		t.Fatalf("installed onto an import whose sealed file changed at the same size: exit %d %s", code, errOut.String())
	}
	os.Remove(copied)
	os.WriteFile(copied, []byte("blob"), 0o600)
	sealed, _ := os.ReadFile(staged)
	os.WriteFile(staged, append(append([]byte{}, sealed...), 0), 0o600)
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code == 0 {
		t.Fatal("installed onto a database changed after its import was sealed")
	}
	os.WriteFile(staged, sealed, 0o600)
	// An install that fails carrying the identity leaves the role r6.77's,
	// so the rerun the runbook prescribes carries it again; the pin holds.
	joining := filepath.Dir(IdentityPath(filepath.Dir(staged)))
	os.MkdirAll(joining, 0o500)
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code == 0 && os.Geteuid() != 0 {
		t.Fatal("installed with the identity copy failing")
	}
	if !readPrevious(l.Config()).legacy {
		t.Fatal("a failed identity carry left a v7 config behind")
	}
	os.Chmod(joining, 0o700)
	errOut.Reset()
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.DB != staged || cfg.Host != "custom-id" {
		t.Fatalf("config %+v %v", cfg, err)
	}
	// Pinned clients keep reaching the binds r6.77 saved, its automatic
	// joining port included.
	if cfg.Listen != "127.0.0.1:7341" || cfg.JoiningListen != "0.0.0.0:47213" || cfg.Queue != "http://127.0.0.1:7341" {
		t.Fatalf("binds not carried: listen %q joining %q queue %q", cfg.Listen, cfg.JoiningListen, cfg.Queue)
	}
	if raw, _ := os.ReadFile(l.Config()); cfg.HealthHook != "/opt/fleet hooks/notify" || strings.Contains(string(raw), "drop-in-secret") {
		t.Fatalf("health hook not carried from the drop-ins (or more than its path was): %q %s", cfg.HealthHook, raw)
	}
	if !slices.Equal(cfg.NotifyAllow, []string{"10.0.0.0/8", "receiver.lan"}) {
		t.Fatalf("receiver allow-list not carried from the drop-ins: %q", cfg.NotifyAllow)
	}
	if _, pin, err := LoadIdentity(IdentityPath(filepath.Dir(staged))); err != nil || pin != legacyPin {
		t.Fatalf("identity not carried over: %v", err)
	}
	// The queue never makes an identity of its own.
	if _, _, err := LoadIdentity(IdentityPath(t.TempDir())); err == nil {
		t.Fatal("the queue made a joining identity of its own")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(staged), ".myce-format")); err == nil {
		t.Fatal("the installer claimed the queue's state root; the queue's own guard must")
	}
	os.RemoveAll(l.DropIns()) // a v7 reinstall keeps its own config's hook
	if code := Main([]string{"install", "queue", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("reinstall exit %d: %s", code, errOut.String())
	}
	if cfg, _ := client.ReadInstalled(l.Config()); cfg.DB != staged || cfg.HealthHook != "/opt/fleet hooks/notify" || len(cfg.NotifyAllow) != 2 {
		t.Fatalf("a reinstall moved the queue to %s or dropped its hook %q or allow-list %q", cfg.DB, cfg.HealthHook, cfg.NotifyAllow)
	}
}

// Uninstall waits until the queue holds nothing from this machine before it
// stops the worker and removes its state, and never removes r6.77's state.
func TestUninstallDrainsBeforeRemoving(t *testing.T) {
	noService(t)
	var reads atomic.Int32
	var left atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/workers/{id}/leave", func(w http.ResponseWriter, r *http.Request) {
		left.Store(true)
		json.NewEncoder(w).Encode(map[string]bool{"waiting_for_non_resumable": true})
	})
	root := t.TempDir()
	l, _ := localLayout(root, "worker")
	mux.HandleFunc("GET /api/hosts/{id}/maintenance", func(w http.ResponseWriter, r *http.Request) {
		st := contract.HostState{Machine: r.PathValue("id")}
		if reads.Add(1) < 3 {
			st.Running = []contract.AttemptRef{{Job: "j", Attempt: 1}}
			if _, err := os.Stat(l.State()); err != nil {
				t.Error("state removed while the queue still held an attempt")
			}
		}
		json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) })
	srv := httptest.NewServer(mux)
	defer srv.Close()

	r677(t, l, map[string]any{"queue": srv.URL})
	t.Setenv(contract.EnvToken, fleetToken)
	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "worker", "--root", root, "--queue", srv.URL, "--role", "node"}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	if code := Main([]string{"uninstall", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("uninstall exit %d: %s", code, errOut.String())
	}
	if !left.Load() || reads.Load() < 3 {
		t.Fatalf("left %v, %d status reads", left.Load(), reads.Load())
	}
	for _, gone := range []string{l.State(), l.Config(), l.Credentials(), l.Binary(), l.Unit()} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Errorf("%s left behind", gone)
		}
	}
	if b, err := os.ReadFile(filepath.Join(filepath.Dir(l.Config()), "state", "myce.db")); err != nil || string(b) != "r6.77 database" {
		t.Fatalf("r6.77 state removed: %v", err)
	}
}

// Redeem hands out the fleet token, so it never answers over plaintext from
// another machine; this machine's loopback and the pinned TLS endpoint may.
func TestRedeemRefusesPlaintextFromTheNetwork(t *testing.T) {
	join, _ := Handlers(&settings{m: map[string][]byte{}}, "pin", fleetToken, nil)
	for _, c := range []struct {
		remote string
		tls    bool
		code   int
	}{{"192.0.2.7:4000", false, 403}, {"127.0.0.1:4000", false, 403}, {"192.0.2.7:4000", true, 403}} {
		req := httptest.NewRequest(http.MethodPost, "/api/invites/redeem", strings.NewReader(`{"ticket":"unknown","host":"h"}`))
		req.RemoteAddr = c.remote
		req.TLS = nil
		if c.tls {
			req.TLS = &tls.ConnectionState{}
		}
		rec := httptest.NewRecorder()
		join.ServeHTTP(rec, req)
		var e contract.APIError
		json.Unmarshal(rec.Body.Bytes(), &e)
		plaintext := !c.tls && !strings.HasPrefix(c.remote, "127.")
		if rec.Code != c.code || (e.Code == "invite_needs_tls") != plaintext || strings.Contains(rec.Body.String(), fleetToken) {
			t.Errorf("%s tls=%v: %d %s", c.remote, c.tls, rec.Code, rec.Body.String())
		}
	}
}

// A worker restart keeps its attempts on Linux, and a clean exit (after
// leave) keeps the service down until it is started again.
func TestUnitsKeepAttemptsAndHonourLeave(t *testing.T) {
	// The service runs with the PATH it was installed with (uv lives there)
	// and r6.77's GPU library environment.
	linux := Setup{Layout: Layout{Home: "/home/u", OS: "linux", Role: "worker"},
		Node: contract.NodeConfig{Path: "/home/u/.local/bin:/usr/bin", UnitEnv: "/home/u/gpu.env"}}
	unit := linux.UnitText()
	for _, want := range []string{"KillMode=process", "DelegateSubgroup=worker", "Delegate=memory cpu io", "Restart=on-failure",
		`Environment="PATH=/home/u/.local/bin:/usr/bin"`, "EnvironmentFile=/home/u/gpu.env"} {
		if !strings.Contains(unit, want) {
			t.Errorf("linux unit lacks %s:\n%s", want, unit)
		}
	}
	if s, err := Plan(linux.Layout, contract.NodeConfig{}); err != nil || s.Node.Slice != "myce-worker.service" {
		t.Errorf("slice %q: %v", s.Node.Slice, err)
	}
	mac := Setup{Layout: Layout{Home: "/Users/u", OS: "darwin", Role: "worker"}, Node: contract.NodeConfig{Path: "/opt/homebrew/bin:/usr/bin"}}
	if p := mac.UnitText(); !strings.Contains(p, "<key>SuccessfulExit</key><false/>") || !strings.Contains(p, "RunAtLoad") ||
		!strings.Contains(p, "<key>PATH</key><string>/opt/homebrew/bin:/usr/bin</string>") {
		t.Errorf("dedicated plist:\n%s", p)
	}
	mac.Node.Personal = true
	if p := mac.UnitText(); strings.Contains(p, "RunAtLoad") || !strings.Contains(p, "<key>Crashed</key><true/>") {
		t.Errorf("personal plist:\n%s", p)
	}
}

// testIdentity writes a new joining identity at path and loads it.
func testIdentity(path string) (tls.Certificate, string, error) {
	if _, err := newIdentity(path); err != nil {
		return tls.Certificate{}, "", err
	}
	return LoadIdentity(path)
}
