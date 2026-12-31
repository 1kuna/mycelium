package install

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestUninstallKeepsRunningQueueWithoutService(t *testing.T) {
	noService(t)
	root := t.TempDir()
	l, _ := localLayout(root, "queue")
	var out, stderr bytes.Buffer
	if code := Main([]string{"install", "queue", "--root", root}, &out, &stderr); code != 0 {
		t.Fatalf("install exit %d: %s", code, stderr.String())
	}
	if err := os.Remove(l.Unit()); err != nil {
		t.Fatal(err)
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(cfg.StateRoot, "keep")
	if err := os.WriteFile(state, []byte("live"), 0o600); err != nil {
		t.Fatal(err)
	}
	claim, err := store.Take(cfg.DB)
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"uninstall", "--root", root, "--role", "queue"}
	code := Main(args, &out, &stderr)
	if err := claim.Close(); err != nil {
		t.Fatal(err)
	}
	if code == 0 || !strings.Contains(stderr.String(), "stop the queue") {
		t.Fatalf("uninstall with live queue exited %d: %s", code, stderr.String())
	}
	for _, path := range []string{state, l.Config(), l.Credentials(), l.Binary()} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	if code := Main(args, &out, &stderr); code != 0 {
		t.Fatalf("uninstall after stop exited %d: %s", code, stderr.String())
	}
	if _, err := os.Stat(cfg.StateRoot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state after uninstall: %v", err)
	}
}

func TestInstallRefusesLegacyStateWithoutWrites(t *testing.T) {
	for _, role := range []string{"queue", "worker"} {
		t.Run(role, func(t *testing.T) {
			root := t.TempDir()
			l, _ := localLayout(root, role)
			old := filepath.Join(filepath.Dir(l.Config()), "state", "myce.db")
			cfg, err := json.Marshal(map[string]string{"state_dir": filepath.Dir(old), "db": old})
			if err != nil {
				t.Fatal(err)
			}
			for path, data := range map[string][]byte{l.Config(): cfg, old: []byte("retired database")} {
				if err := writeFile(path, data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"install", role, "--root", root}
			if role == "queue" {
				args = append(args, "--db", filepath.Join(root, "staged", "queue.db"))
			}
			var out, stderr bytes.Buffer
			if Main(args, &out, &stderr) == 0 || !strings.Contains(stderr.String(), "legacy_state_present") {
				t.Fatalf("legacy install: %s%s", &out, &stderr)
			}
			for path, want := range map[string][]byte{l.Config(): cfg, old: []byte("retired database")} {
				if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
					t.Errorf("existing file changed: %s: %v", path, err)
				}
			}
			for _, path := range []string{l.State(), l.Unit(), l.Binary(), l.Credentials(), filepath.Join(root, "staged")} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("unexpected file at %s: %v", path, err)
				}
			}
		})
	}
}

func TestReinstallKeepsPinnedWorkerSettings(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvQueue, "")
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	l, _ := localLayout(root, "worker")
	queue, pin := "https://queue.example", strings.Repeat("ab", 32)
	cfg := contract.NodeConfig{
		Host: "saved-worker", JoiningFile: l.JoiningFile(), Queue: queue, PersonalApp: true,
		Path: "/tools/bin", NASRoot: "/shared", ReserveGB: 4, Role: "interactive",
		ReadRoots: []string{"/data"}, ExecRoots: []string{"/tools"}, SliceGB: 6,
		SliceCores: 3, Hidden: []string{"/credentials/old"}, Slice: "saved.slice", SetupPermits: 2,
		StorageRole: "storage", StorageGB: 90, StorageDisk: root, StorageDiskGB: 40,
	}
	if err := writeJSON(l.Config(), cfg); err != nil {
		t.Fatal(err)
	}
	joining := []byte(`{"version":1,"fingerprint":"` + pin + `","token":"` + fleetToken + `","address":"` + queue + `"}`)
	if err := writeFile(l.JoiningFile(), joining, 0o600); err != nil {
		t.Fatal(err)
	}
	var out, stderr bytes.Buffer
	if Main([]string{"install", "worker", "--root", root, "--reserve-host-memory-gb", "6"}, &out, &stderr) != 0 {
		t.Fatal(stderr.String())
	}
	got, err := client.ReadInstalled(l.Config())
	if err != nil {
		t.Fatal(err)
	}
	if got.Host != cfg.Host || got.Queue != queue || !got.PersonalApp || got.Path != cfg.Path ||
		got.NASRoot != cfg.NASRoot || got.ReserveGB != 6 || got.Role != cfg.Role ||
		got.SliceGB != cfg.SliceGB || got.SliceCores != cfg.SliceCores ||
		!slices.Equal(got.ReadRoots, cfg.ReadRoots) || !slices.Equal(got.ExecRoots, cfg.ExecRoots) ||
		!slices.Contains(got.Hidden, cfg.Hidden[0]) || got.Slice != cfg.Slice || got.SetupPermits != 2 ||
		got.StorageRole != "storage" || got.StorageGB != 90 || got.StorageDisk != root || got.StorageDiskGB != 40 {
		t.Fatalf("reinstalled worker settings: %+v", got)
	}
	if token, gotPin, err := client.Authority(got); err != nil || token != fleetToken || gotPin != pin {
		t.Fatalf("reinstalled worker authority: pin %q, error %v", gotPin, err)
	}
	if raw, err := os.ReadFile(l.JoiningFile()); err != nil || !bytes.Equal(raw, joining) {
		t.Fatalf("joining file changed: %v", err)
	}
}

func TestReinstallKeepsQueueDatabaseAndIdentity(t *testing.T) {
	noService(t)
	root := t.TempDir()
	t.Setenv(contract.EnvToken, fleetToken)
	l, _ := localLayout(root, "queue")
	db := filepath.Join(root, "custom", "queue.db")
	var out, stderr bytes.Buffer
	if Main([]string{"install", "queue", "--root", root, "--db", db, "--listen", "127.0.0.1:0",
		"--joining-listen", ":0", "--health-hook", "/tools/notify", "--notify-allow", "receiver.example"}, &out, &stderr) != 0 {
		t.Fatal(stderr.String())
	}
	_, pin, err := LoadIdentity(IdentityPath(filepath.Dir(db)))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(contract.EnvToken, "")
	if Main([]string{"install", "queue", "--root", root}, &out, &stderr) != 0 {
		t.Fatal(stderr.String())
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil || cfg.DB != db || cfg.Listen != "127.0.0.1:0" || cfg.JoiningListen != ":0" ||
		cfg.HealthHook != "/tools/notify" || !slices.Equal(cfg.NotifyAllow, []string{"receiver.example"}) {
		t.Fatalf("reinstalled queue settings: %+v, %v", cfg, err)
	}
	if _, got, err := LoadIdentity(IdentityPath(filepath.Dir(db))); err != nil || got != pin {
		t.Fatalf("joining identity changed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(db), ".myce-format")); !os.IsNotExist(err) {
		t.Fatalf("installer claimed queue state: %v", err)
	}
}

// A new hub and its own worker install with nothing but the binary, and a
// repeated hub install keeps the token its workers already hold.
func TestFirstInstallNeedsNoToken(t *testing.T) {
	root := t.TempDir()
	t.Setenv(contract.EnvToken, "")
	t.Setenv(contract.EnvQueue, "")
	run := func(args ...string) error {
		var out, stderr bytes.Buffer
		if Main(append([]string{"install"}, args...), &out, &stderr) != 0 {
			return errors.New(stderr.String())
		}
		return nil
	}
	installed := func(role string) (token, queue string) {
		l, _ := localLayout(root, role)
		cfg, err := client.ReadInstalled(l.Config())
		if err == nil {
			token, _, err = client.Authority(cfg)
		}
		if err != nil {
			t.Fatal(err)
		}
		return token, cfg.Queue
	}
	if err := run("worker", "--root", root, "--queue", "http://hub.example:7331"); err == nil {
		t.Fatal("a worker with no hub and no token installed")
	}
	if err := run("queue", "--root", root, "--listen", "127.0.0.1:0", "--joining-listen", ":0"); err != nil {
		t.Fatal(err)
	}
	token, queue := installed("queue")
	if len(token) < 26 {
		t.Fatal("the new hub has no strong token")
	}
	if err := run("worker", "--root", root); err != nil {
		t.Fatal(err)
	}
	if gotToken, gotQueue := installed("worker"); gotToken != token || gotQueue != queue {
		t.Fatalf("the hub's worker reaches %s with a matching token: %v", gotQueue, gotToken == token)
	}
	if err := run("queue", "--root", root); err != nil {
		t.Fatal(err)
	}
	if again, _ := installed("queue"); again != token {
		t.Fatal("a repeated install replaced the hub's token")
	}
	l, _ := localLayout(root, "queue")
	if err := os.Remove(l.Credentials()); err != nil {
		t.Fatal(err)
	}
	if err := run("queue", "--root", root); err == nil {
		t.Fatal("an installed hub with a missing token got a new one")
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

	old := filepath.Join(filepath.Dir(l.Config()), "state", "myce.db")
	if err := writeFile(old, []byte("r6.77 database"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(contract.EnvToken, fleetToken)
	var out, errOut bytes.Buffer
	if code := Main([]string{"install", "worker", "--root", root, "--queue", srv.URL, "--role", "node"}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	if dest, err := os.Readlink(l.Command()); err != nil || dest != l.Binary() {
		t.Fatalf("PATH link: %q %v", dest, err)
	}
	// A queue on the same machine keeps running the shared file.
	queue, _ := localLayout(root, "queue")
	if code := Main([]string{"install", "queue", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("install queue exit %d: %s", code, errOut.String())
	}
	if code := Main([]string{"uninstall", "--root", root, "--role", "queue"}, &out, &errOut); code != 0 {
		t.Fatalf("uninstall queue exit %d: %s", code, errOut.String())
	}
	if _, err := os.Stat(l.Binary()); err != nil || queue.Binary() != l.Binary() {
		t.Fatalf("removing the queue took the worker's executable: %v", err)
	}
	if code := Main([]string{"uninstall", "--root", root}, &out, &errOut); code != 0 {
		t.Fatalf("uninstall exit %d: %s", code, errOut.String())
	}
	if !left.Load() || reads.Load() < 3 {
		t.Fatalf("left %v, %d status reads", left.Load(), reads.Load())
	}
	for _, gone := range []string{l.State(), l.Config(), l.Credentials(), l.Binary(), l.Command(), l.Unit()} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Errorf("%s left behind", gone)
		}
	}
	if b, err := os.ReadFile(old); err != nil || string(b) != "r6.77 database" {
		t.Fatalf("r6.77 state removed: %v", err)
	}
}

// An attached computer leaves as any worker does, once its work has ended and
// no file is left that only it keeps, and gives up its own key last. One whose
// access is already gone, or whom the queue has forgotten, can clean up
// once it has no retained files.
func TestUninstallAttached(t *testing.T) {
	noService(t)
	for _, how := range []string{"", "detached", "forgotten", "now"} {
		t.Run(how, func(t *testing.T) {
			detached, forgotten, now := how == "detached", how == "forgotten", how == "now"
			root := t.TempDir()
			l, _ := localLayout(root, "worker")
			var mu sync.Mutex
			var asked []string
			left, only, kept := false, 0, filepath.Join(l.State(), "cache", "inputs", "kept", "x")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/ping" {
					w.Write([]byte("{}"))
					return
				}
				mu.Lock()
				defer mu.Unlock()
				asked = append(asked, r.Method+" "+r.URL.Path)
				switch call := asked[len(asked)-1]; {
				case detached:
					apiError(w, 401, contract.CodeMachineRemoved, "removed")
				case forgotten && (strings.Contains(call, "/m-1/") || call == "POST /api/files/leaving"):
					apiError(w, 404, contract.CodeMachineUnknown, "machine is unknown")
				case call == "POST /api/workers/m-1/leave":
					if only < 3 && !now {
						t.Error("left while it still had the only copy: a worker that has left stops")
					}
					left = true
					w.Write([]byte(`{"waiting_for_non_resumable":false}`))
				case call == "GET /api/hosts/m-1/maintenance":
					var st contract.HostState
					if left { // still running, until it is asked again
						st.Running = []contract.AttemptRef{{Job: "j", Attempt: 1}}
					}
					json.NewEncoder(w).Encode(st)
				case call == "POST /api/files/leaving":
					if _, err := os.Stat(kept); err != nil {
						t.Error("the only copy was removed")
					}
					if now && !left {
						t.Error("waited for its last copies")
					}
					left = false
					only++
					json.NewEncoder(w).Encode(contract.LeavingReply{Known: only > 1, Present: true, Only: max(0, 3-only)})
				case call == "DELETE /api/attach/self":
					w.Write([]byte("{}"))
				default:
					apiError(w, 401, contract.CodeAuthRequired, call)
				}
			}))
			defer srv.Close()
			s := Setup{Layout: l, Node: contract.NodeConfig{Host: "m-1", Attached: true, StateRoot: l.State(), CacheRoot: filepath.Join(l.State(), "cache")}}
			s.Authorize(srv.URL, "own", "")
			if err := s.Apply(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := writeFile(filepath.Join(s.Node.CacheRoot, "inputs", "x"), []byte("a job's file"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := writeFile(kept, []byte("a kept file"), 0o600); err != nil {
				t.Fatal(err)
			}
			args := []string{"uninstall", "--root", root}
			if now {
				args = append(args, "--now")
			}
			var out, errOut bytes.Buffer
			if detached || forgotten {
				if code := Main(args, &out, &errOut); code == 0 || !strings.Contains(errOut.String(), "only copy") {
					t.Fatalf("uninstall did not refuse unverified retained files: %s", errOut.String())
				}
				if got, err := os.ReadFile(kept); err != nil || string(got) != "a kept file" {
					t.Fatalf("uninstall changed the retained file: %q, %v", got, err)
				}
				if err := os.Remove(kept); err != nil {
					t.Fatal(err)
				}
				errOut.Reset()
			}
			if code := Main(args, &out, &errOut); code != 0 {
				t.Fatalf("uninstall exit %d: %s", code, errOut.String())
			}
			if last := asked[len(asked)-1]; !detached && last != "DELETE /api/attach/self" {
				t.Errorf("kept its access at the queue: %v", asked)
			}
			if how == "" && only != 4 {
				t.Errorf("left after asking %d times, before its last file was copied", only)
			}
			filepath.WalkDir(root, func(path string, d os.DirEntry, _ error) error {
				if !d.IsDir() {
					t.Errorf("%s left behind", path)
				}
				return nil
			})
			if prev, err := readPrevious(l.Config()); err != nil || prev.Queue != "" {
				t.Errorf("it can't attach again: %v %v", prev.Queue, err)
			}
		})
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
		!strings.Contains(p, "<key>PATH</key><string>/opt/homebrew/bin:/usr/bin</string>") ||
		!strings.Contains(p, "<key>ProcessType</key><string>Interactive</string>") {
		t.Errorf("dedicated plist:\n%s", p)
	}
	mac.Node.Personal = true
	if p := mac.UnitText(); strings.Contains(p, "RunAtLoad") || !strings.Contains(p, "<key>Crashed</key><true/>") ||
		!strings.Contains(p, "<key>ProcessType</key><string>Interactive</string>") {
		t.Errorf("personal plist:\n%s", p)
	}
	mac.Role = "queue"
	if p := mac.UnitText(); strings.Contains(p, "<key>ProcessType</key>") {
		t.Errorf("queue plist:\n%s", p)
	}
}

// testIdentity writes a new joining identity at path and loads it.
func testIdentity(path string) (tls.Certificate, string, error) {
	if _, err := newIdentity(path); err != nil {
		return tls.Certificate{}, "", err
	}
	return LoadIdentity(path)
}
