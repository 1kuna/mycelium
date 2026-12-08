package install

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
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

// An r6.77 worker that joined through the pinned endpoint swaps in place
// with no flags and no MYCE_TOKEN: it keeps its host ID, its queue address
// and its joining file byte for byte, and v7's state never lands in r6.77's.
func TestInPlaceSwapOfPinnedWorker(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	l, _ := localLayout(root, "worker")
	pin := strings.Repeat("0f", 32)
	joining := []byte(`{"nas_identity":{"x":1},"version":1,"fingerprint":"` + pin + `","token":"` + fleetToken + `","address":"https://queue.example:7332"}`)
	os.MkdirAll(filepath.Dir(l.Config()), 0o700)
	os.WriteFile(l.JoiningFile(), joining, 0o600)
	r677(t, l, map[string]any{"queue": "https://queue.example:7332", "joining_file": l.JoiningFile(), "path": "/opt/tools/bin:/usr/bin:/bin"})

	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "worker", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.Host != "custom-id" || cfg.Queue != "https://queue.example:7332" || cfg.JoiningFile != l.JoiningFile() || cfg.Credentials != "" || cfg.Path != "/opt/tools/bin:/usr/bin:/bin" {
		t.Fatalf("config %+v %v", cfg, err)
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
// still match.
func TestInPlaceQueueStartsFromTheStagedImport(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	l, _ := localLayout(root, "queue")
	base := filepath.Dir(l.Config())
	r677(t, l, map[string]any{"queue": "http://127.0.0.1:7331"})
	os.WriteFile(filepath.Join(base, "credentials.json"), client.CredentialsText(fleetToken, "http://127.0.0.1:7331"), 0o600)
	legacyIdentity := filepath.Join(base, "state", "myce.db.joining", "identity.json")
	os.MkdirAll(filepath.Dir(legacyIdentity), 0o700)
	_, legacyPin, err := LoadIdentity(legacyIdentity) // writes r6.77's format
	if err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "queue", "--root", root}, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "import") {
		t.Fatalf("installed over an r6.77 queue with nothing imported: exit %d %s", code, errOut.String())
	}
	staged := filepath.Join(root, "staged", "imported.db")
	os.MkdirAll(filepath.Dir(staged), 0o700)
	os.WriteFile(staged, nil, 0o600)
	errOut.Reset()
	if code := Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code != 0 {
		t.Fatalf("exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.DB != staged || cfg.Host != "custom-id" {
		t.Fatalf("config %+v %v", cfg, err)
	}
	if _, pin, err := LoadIdentity(IdentityPath(filepath.Dir(staged))); err != nil || pin != legacyPin {
		t.Fatalf("identity not carried over: %v", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(staged), ".myce-format")); err == nil {
		t.Fatal("the installer claimed the queue's state root; the queue's own guard must")
	}
	if code := Main([]string{"install", "queue", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("reinstall exit %d: %s", code, errOut.String())
	}
	if cfg, _ := client.ReadInstalled(l.Config()); cfg.DB != staged {
		t.Fatalf("a reinstall moved the queue to %s", cfg.DB)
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
	if code := Main([]string{"install", "worker", "--root", root, "--queue", srv.URL}, &out, &errOut); code != 0 {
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
	join, _ := Handlers(&settings{m: map[string][]byte{}}, "pin", fleetToken)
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
	for _, want := range []string{"KillMode=process", "DelegateSubgroup=worker", "Delegate=memory cpu", "Restart=on-failure",
		`Environment="PATH=/home/u/.local/bin:/usr/bin"`, "EnvironmentFile=/home/u/gpu.env"} {
		if !strings.Contains(unit, want) {
			t.Errorf("linux unit lacks %s:\n%s", want, unit)
		}
	}
	if s := Plan(linux.Layout, contract.NodeConfig{}); s.Node.Slice != "myce-worker.service" {
		t.Errorf("slice %q", s.Node.Slice)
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
