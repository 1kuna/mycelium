package install

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// A joined computer joins once: repeating it changes nothing. After an
// uninstall it joins again with a new code, whatever marker was left.
func TestPersonalJoinAgain(t *testing.T) {
	noService(t)
	t.Setenv(contract.EnvToken, "")
	t.Setenv(contract.EnvQueue, "")
	cert, pin, err := testIdentity(IdentityPath(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	join, _ := Handlers(&settings{m: map[string][]byte{}}, pin, fleetToken, nil)
	var registered []string
	mux := http.NewServeMux()
	mux.Handle("/api/invites", join)
	mux.Handle("/api/invites/claim", join)
	mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, r *http.Request) {
		var in struct{ Machine string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
		}
		registered = append(registered, in.Machine)
		w.Write([]byte(`{}`))
	})
	mux.HandleFunc(contract.RouteLeave, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"ok":true}`)) })
	mux.HandleFunc("GET /api/hosts/{id}/maintenance", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(contract.HostState{Machine: r.PathValue("id")})
	})
	srv := httptest.NewUnstartedServer(mux)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	srv.StartTLS()
	defer srv.Close()
	c, _ := client.New(client.Config{Queue: srv.URL, Token: fleetToken, HTTP: &http.Client{Transport: contract.PinnedTransport(pin)}})
	code := func() string {
		t.Helper()
		var inv Invitation
		if err := c.Call(t.Context(), http.MethodPost, "/api/invites", map[string]any{"expires_seconds": 60, "code": true}, &inv); err != nil {
			t.Fatal(err)
		}
		return codeTag(inv.Code, srv.URL) + "\n"
	}

	root := t.TempDir()
	l, err := localLayout(root, "worker")
	if err != nil {
		t.Fatal(err)
	}
	marker, disks := filepath.Join(l.base(), enrolledMarker), t.TempDir()
	args := func(disk string) []string {
		a := []string{"join", "--root", root}
		if l.OS == "darwin" {
			a = append(a, "--data", filepath.Join(disks, disk))
		}
		return a
	}
	enroll := func(disk, stdin string) error {
		return personalCmd(t.Context(), args(disk), strings.NewReader(stdin), io.Discard, io.Discard)
	}
	inFleet := func(when string, joins int) contract.NodeConfig {
		t.Helper()
		n, err := client.ReadInstalled(l.Config())
		if err != nil || n.Queue != srv.URL || !joined(marker, n) || len(registered) != joins || registered[joins-1] != n.Host {
			t.Fatalf("%s: settings %+v (%v), registered %v", when, n, err, registered)
		}
		return n
	}

	if err := enroll("a", code()); err != nil {
		t.Fatal(err)
	}
	first := inFleet("first join", 1)
	if err := enroll("a", ""); err != nil {
		t.Fatalf("repeating a finished join: %v", err)
	}
	if again := inFleet("repeated join", 1); again.Host != first.Host {
		t.Fatalf("repeating a join changed the computer's name from %s to %s", first.Host, again.Host)
	}
	if l.OS == "darwin" {
		if err := os.WriteFile(ending(l.Config()), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := enroll("a", ""); err == nil || !strings.Contains(err.Error(), "unfinished uninstall") {
			t.Fatalf("joined with the uninstall marker still present: %v", err)
		}
		Started(l.Config())
		// The service file goes before worker data. Simulate interruption
		// at that point, with settings and the joined marker still present.
		if err := os.Remove(l.Unit()); err != nil {
			t.Fatal(err)
		}
		if err := enroll("a", ""); err == nil || !strings.Contains(err.Error(), "unfinished uninstall") {
			t.Fatalf("joined during an unfinished uninstall: %v", err)
		}
	}

	chosen := filepath.Join(disks, "a")
	ownerFile, outsideFile := filepath.Join(chosen, "owner.txt"), filepath.Join(disks, "outside.txt")
	var private string
	if l.OS == "darwin" {
		private, err = os.Readlink(l.State())
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range []string{ownerFile, outsideFile, filepath.Join(private, "cache")} {
			if err := os.WriteFile(file, []byte("fixture"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Symlink(disks, filepath.Join(private, "outside")); err != nil {
			t.Fatal(err)
		}
	}

	var out, errOut bytes.Buffer
	if Main([]string{"uninstall", "--root", root}, &out, &errOut) != 0 {
		t.Fatal(errOut.String())
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("uninstall left the joined marker: %v", err)
	}
	if l.OS == "darwin" {
		if _, err := os.Lstat(private); !os.IsNotExist(err) {
			t.Fatalf("private data remains after uninstall: %v", err)
		}
		for _, file := range []string{ownerFile, outsideFile} {
			if got, err := os.ReadFile(file); err != nil || string(got) != "fixture" {
				t.Fatalf("owner's file changed: %s, %v", file, err)
			}
		}
		if !strings.Contains(errOut.String(), "Other files") {
			t.Fatalf("uninstall did not describe what stayed: %s", &errOut)
		}
	}
	if err := enroll("a", code()); err != nil {
		t.Fatalf("joining again in the same folder: %v", err)
	}
	inFleet("join after uninstall", 2)

	// Settings lost any other way leave the worker's records, which may hold
	// unfinished work, so joining stops instead of saying it worked.
	if err := os.Remove(l.Config()); err != nil {
		t.Fatal(err)
	}
	if err := enroll("a", code()); err == nil || !strings.Contains(err.Error(), "restore the installed worker configuration") {
		t.Fatalf("joining over a worker's records without its settings: %v", err)
	}

	// What an earlier release's uninstall left: a marker and nothing else.
	if err := os.RemoveAll(l.State()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
	if err := enroll("c", ""); err == nil {
		t.Fatal("a join without settings or a code said it worked")
	}
	if err := personalCmd(t.Context(), append([]string{"move"}, args("c")[1:]...), nil, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "join the fleet first") {
		t.Fatalf("moving data without settings: %v", err)
	}
	if err := enroll("c", code()); err != nil {
		t.Fatalf("joining with a marker left over: %v", err)
	}
	inFleet("join with a marker left over", 3)
}
