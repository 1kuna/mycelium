package install

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

var printedLine = regexp.MustCompile(`curl .* \| sh -s ([0-9]{8})`)

type unreadableRelease struct{ contract.Queue }

func (unreadableRelease) Setting(context.Context, string) ([]byte, error) {
	return nil, errors.New("generated settings read error")
}

func TestAttachLineReportsUnreadableRelease(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "myce")
	if err := os.WriteFile(exe, []byte("generated program"), 0o700); err != nil {
		t.Fatal(err)
	}
	h := LineHandler(unreadableRelease{}, Door{}, exe, "", "")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://queue.example"+RouteLine, nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "could not read its release") ||
		strings.Contains(w.Body.String(), "generated settings read error") {
		t.Fatalf("attach script returned %d: %s", w.Code, w.Body.String())
	}

	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "https://queue.example"+RouteProgram+"?os=example&arch=example", nil))
	if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "generated settings read error") {
		t.Fatalf("foreign program returned %d: %s", w.Code, w.Body.String())
	}
}

// lineServer is a queue whose program is a script that says how it was run.
func lineServer(t *testing.T) (*attachQueue, *httptest.Server, *client.Client, string) {
	q, srv, c, pin, _ := hubServer(t, "")
	return q, srv, c, pin
}

// hubServer serves the identity file named, or a new hub's.
func hubServer(t *testing.T, identity string) (*attachQueue, *httptest.Server, *client.Client, string, string) {
	if identity == "" {
		s := Setup{}
		s.Role, s.Node.DB = "queue", filepath.Join(diskDir(t), "queue.db")
		identity = IdentityPath(filepath.Dir(s.Node.DB))
		if err := s.placeIdentity(); err != nil {
			t.Fatal(err)
		}
	}
	id, pin, err := LoadIdentity(identity)
	if err != nil {
		t.Fatal(err)
	}
	served, key, err := ServeIdentity(id)
	if err != nil {
		t.Fatal(err)
	}
	q := &attachQueue{kv: map[string][]byte{}}
	exe := hubProgram(identity)
	if err := os.WriteFile(exe, []byte("#!/bin/sh\n[ \"$1\" = version ] && exit ${BROKEN:-0}\necho \"ran: $*\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	srv := httptest.NewUnstartedServer(mux)
	mux.Handle("/", AttachHandler(q, pin, nil, nil))
	line := LineHandler(q, Door{Host: "192.0.2.8", Port: srv.Listener.Addr().(*net.TCPAddr).Port, Key: key}, exe, identity, filepath.Dir(filepath.Dir(identity)))
	for _, route := range []string{RouteLine, RouteProgram, RouteDoor} {
		mux.Handle(route, line)
	}
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("{}")) })
	srv.TLS = served
	srv.StartTLS()
	t.Cleanup(srv.Close)
	c, err := client.New(client.Config{Queue: srv.URL, Token: "t", HTTP: &http.Client{Transport: contract.PinnedTransport(pin)}})
	if err != nil {
		t.Fatal(err)
	}
	return q, srv, c, pin, identity
}

func hubProgram(identity string) string {
	return filepath.Join(filepath.Dir(filepath.Dir(identity)), "myce")
}

// The owner runs one command, the new computer one line, and the owner says
// yes once, having seen which computer it is. A no reaches the new computer.
func TestAttachFromOneLine(t *testing.T) {
	for _, c := range []struct {
		answer, owner, newcomer string
	}{
		{"\n", "", ""},
		{"y\n", "", ""},
		{"n\n", "not attached", "was no"},
	} {
		t.Run(strings.TrimSpace(c.answer), func(t *testing.T) {
			q, srv, client, _ := lineServer(t)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var owner, shown screen
			answer, press := io.Pipe()
			done, joined := make(chan error, 1), make(chan error, 1)
			go func() { done <- attachAnother(ctx, client, "", false, answer, &owner) }()
			code := printedLine.FindStringSubmatch(owner.wait(t, "| sh -s "))[1]
			go func() {
				_, _, err := pairAnywhere(ctx, srv.URL, code, testKnock, &shown, &shown)
				joined <- err
			}()
			owner.wait(t, "m2 (linux/arm64, 4 CPUs, 8 GB)\nAttach it?")
			if q.stored() != 0 {
				t.Fatal("attached before the owner answered")
			}
			io.WriteString(press, c.answer)
			for _, side := range []struct {
				err  error
				want string
			}{{<-done, c.owner}, {<-joined, c.newcomer}} {
				if (side.err == nil) != (side.want == "") || side.err != nil && !strings.Contains(side.err.Error(), side.want) {
					t.Fatalf("got %v, want %q", side.err, side.want)
				}
			}
			if want := map[bool]int{true: 1}[c.owner == ""]; q.stored() != want {
				t.Fatalf("%d credentials stored, want %d", q.stored(), want)
			}
		})
	}
}

// The line itself, run by a real shell and curl.
func TestLineRunsMyceFromTheQueue(t *testing.T) {
	_, srv, c, _, identity := hubServer(t, "")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var owner screen
	go attachAnother(ctx, c, "", false, strings.NewReader(""), &owner)
	found := printedLine.FindStringSubmatch(owner.wait(t, "| sh -s "))
	line, code := found[0], found[1]
	host := regexp.MustCompile(`https://[^/]+`).FindString(line)
	line = strings.Replace(line, host, srv.URL, 1) // the test server listens only here
	run := func(line string) (string, error) {
		cmd := exec.Command("sh", "-c", line)
		cmd.Env = append(os.Environ(), "HOME="+t.TempDir())
		out, err := cmd.CombinedOutput()
		left, _ := filepath.Glob(filepath.Join(strings.TrimPrefix(cmd.Env[len(cmd.Env)-1], "HOME="), ".myce*"))
		if len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
		return string(out), err
	}
	if out, err := run(line); err != nil || !strings.Contains(out, "ran: attach --queue "+srv.URL+" --code "+code) {
		t.Fatalf("%v\n%s", err, out)
	}
	// A download that differs from the authenticated script's checksum cannot run.
	kind := runtime.GOOS + "/" + runtime.GOARCH
	stale := attachScript(srv.URL, map[string]string{kind: strings.Repeat("0", 64)}, "", false)
	if out, err := run(stale); err == nil || strings.Contains(out, "ran:") || !strings.Contains(out, "didn't arrive whole") {
		t.Fatalf("mismatched program checksum: %v\n%s", err, out)
	}
	// The hub installs a new build of itself, or restarts: the same line works.
	if err := os.WriteFile(hubProgram(identity), []byte("#!/bin/sh\necho \"ran: new $*\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if out, err := run(line); err != nil || !strings.Contains(out, "ran: new attach") {
		t.Fatalf("after its program was replaced: %v\n%s", err, out)
	}
	_, again, _, _, _ := hubServer(t, identity)
	if out, err := run(strings.Replace(line, srv.URL, again.URL, 1)); err != nil || !strings.Contains(out, "ran: attach") {
		t.Fatalf("after a restart: %v\n%s", err, out)
	}
	t.Setenv("BROKEN", "1")
	if out, err := run(line); err == nil || strings.Contains(out, "ran:") || !strings.Contains(out, "couldn't run") {
		t.Fatalf("a program that can't run here: %v\n%s", err, out)
	}
	t.Setenv("BROKEN", "0")
	// Another queue at that address, which can't have the key, runs nothing.
	key := regexp.MustCompile(`sha256//[^']+`).FindString(line)
	if out, _ := run(strings.Replace(line, key, "sha256//"+strings.Repeat("A", 43)+"=", 1)); strings.Contains(out, "ran:") {
		t.Fatalf("ran a program from a queue with another key:\n%s", out)
	}
}

// A computer the queue has no program for is told what to do.
func TestLineForAnotherKindOfComputer(t *testing.T) {
	for kind, want := range map[string]string{
		"Linux aarch64": "Your hub needs", "Linux x86_64": "Your hub needs", "Darwin arm64": "Your hub needs",
		"Darwin x86_64": "Intel Macs can't attach", "FreeBSD amd64": "needs Linux or a Mac",
	} {
		system, machine, _ := strings.Cut(kind, " ")
		script := "uname() { case $1 in -s) echo " + system + " ;; *) echo " + machine + " ;; esac; }\n" + attachScript("https://192.0.2.1:7332", nil, "", false)
		cmd := exec.Command("sh", "-s", "12345678")
		home := t.TempDir()
		cmd.Env = append(os.Environ(), "HOME="+home)
		cmd.Stdin = strings.NewReader(script)
		if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), want) ||
			strings.Count(string(out), "\n") != 1 {
			t.Errorf("%s: %v\n%s", kind, err, out)
		}
		if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 {
			t.Errorf("%s: left files in the newcomer's home: %v, %v", kind, entries, err)
		}
	}
}

func TestAttachSourceProgramsFollowHubBuild(t *testing.T) {
	_, srv, _, pin, identity := hubServer(t, "")
	exe := hubProgram(identity)
	native, _, err := fileSum(exe)
	if err != nil {
		t.Fatal(err)
	}
	other := "linux/arm64"
	if runtime.GOOS+"/"+runtime.GOARCH == other {
		other = "linux/amd64"
	}
	dir := attachProgramsDir(filepath.Dir(exe))
	program := []byte("the program for the other kind")
	otherSum := digest(program)
	manifest := native + " " + programName(runtime.GOOS+"/"+runtime.GOARCH) + "\n" +
		otherSum + " " + programName(other) + "\n"
	publish := func(manifest string, program []byte) string {
		t.Helper()
		id := attachGeneration([]byte(manifest))
		for path, data := range map[string][]byte{
			filepath.Join(dir, id, programName(other)): program,
			filepath.Join(dir, id, attachChecksums):    []byte(manifest),
		} {
			if err := writeFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeFile(filepath.Join(dir, attachChecksums), []byte(manifest), 0o600); err != nil {
			t.Fatal(err)
		}
		return id
	}
	id := publish(manifest, program)
	hc := &http.Client{Transport: contract.PinnedTransport(pin)}
	get := func(path string) (int, string) {
		t.Helper()
		resp, err := hc.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(b)
	}
	goos, arch, _ := strings.Cut(other, "/")
	path := RouteProgram + "?os=" + goos + "&arch=" + arch
	if _, script := get(RouteLine); !strings.Contains(script, other+") sum="+otherSum) ||
		!strings.Contains(script, "bundle="+id) {
		t.Fatal("the source program was missing from the attach script")
	}
	if code, got := get(path); code != http.StatusOK || got != string(program) {
		t.Fatalf("source program: HTTP %d, %q", code, got)
	}
	replacement := []byte("new program for the other kind")
	publish(strings.Replace(manifest, otherSum, digest(replacement), 1), replacement)
	pinned := path + "&sum=" + otherSum + "&bundle=" + id
	if code, got := get(pinned); code != http.StatusOK || got != string(program) {
		t.Fatalf("previous script's download after publication: HTTP %d, %q", code, got)
	}
	if code, got := get(path); code != http.StatusOK || got != string(replacement) {
		t.Fatalf("current source program after publication: HTTP %d, %q", code, got)
	}
	if err := writeFile(exe, []byte("the replacement hub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, script := get(RouteLine); strings.Contains(script, other+") sum=") {
		t.Fatal("the new hub advertised an old source program")
	}
	if code, _ := get(pinned); code != http.StatusNotFound {
		t.Fatalf("old program served: HTTP %d", code)
	}
}

func TestRejectedSourceBundleLeavesPublishedPrograms(t *testing.T) {
	l, err := localLayout(t.TempDir(), "queue")
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	native, _, err := fileSum(exe)
	if err != nil {
		t.Fatal(err)
	}
	here := runtime.GOOS + "/" + runtime.GOARCH
	manifest := native + " " + programName(here) + "\n"
	var other []string
	src := t.TempDir()
	for _, target := range Targets {
		kind := target.OS + "/" + target.Arch
		if kind != here && kind != "windows/amd64" {
			other = append(other, kind)
			manifest += digest([]byte("old")) + " " + programName(kind) + "\n"
			if err := writeFile(filepath.Join(src, programName(kind)), []byte("old"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	manifestPath := filepath.Join(src, attachChecksums)
	if err := writeFile(manifestPath, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	s := Setup{Layout: l}
	if err := s.installAttachPrograms(src, false); err != nil {
		t.Fatal(err)
	}
	newManifest := strings.ReplaceAll(manifest, digest([]byte("old")), digest([]byte("new")))
	if err := writeFile(manifestPath, []byte(newManifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(src, programName(other[0])), []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.installAttachPrograms(src, false); err == nil {
		t.Fatal("the changed bundle with a bad checksum was accepted")
	}
	dir := attachProgramsDir(l.State())
	if got, err := os.ReadFile(filepath.Join(dir, attachChecksums)); err != nil || string(got) != manifest {
		t.Fatalf("the rejected install changed the active manifest: %q, %v", got, err)
	}
	for _, kind := range other {
		path := filepath.Join(dir, attachGeneration([]byte(manifest)), programName(kind))
		if got, err := os.ReadFile(path); err != nil || string(got) != "old" {
			t.Fatalf("the rejected install changed %s: %q, %v", kind, got, err)
		}
	}
}

// A hub that runs a signed release also hands out the kinds it isn't itself.
func TestLineServesEveryKindInTheRelease(t *testing.T) {
	q, srv, _, pin := lineServer(t)
	program := []byte("the program for the other kind")
	publisher := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write(program) }))
	t.Cleanup(publisher.Close)
	other := map[bool]string{true: "arm64", false: "amd64"}[runtime.GOARCH == "amd64"]
	sum := sha256.Sum256(program)
	r := Release{Origin: publisher.URL,
		CACert:   string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: publisher.Certificate().Raw})),
		Manifest: Manifest{Artifacts: []Artifact{{OS: "linux", Arch: other, File: "f", SHA256: hex.EncodeToString(sum[:]), Size: int64(len(program))}}}}
	r.EnableTargets()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	q.SetSetting(t.Context(), contract.SettingRelease, raw)
	hc := &http.Client{Transport: contract.PinnedTransport(pin)}
	get := func(path string) string {
		resp, err := hc.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if script := get(RouteLine); !strings.Contains(script, "linux/"+other+") sum="+hex.EncodeToString(sum[:])) {
		t.Fatalf("the script doesn't offer it:\n%s", script)
	}
	if got := get(RouteProgram + "?os=linux&arch=" + other); got != string(program) {
		t.Fatalf("got %q", got)
	}
}

// An older hub has no line to give, and says what to do about it.
func TestAttachOnAnOlderHub(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(srv.Close)
	c, err := client.New(client.Config{Queue: srv.URL, Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachAnother(t.Context(), c, "", false, strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "Update the hub") {
		t.Fatalf("got %v", err)
	}
}

// Another computer is sent where this one reaches the hub, or on the hub
// itself, to its joining port.
func TestLineNamesAnAddressThatWorks(t *testing.T) {
	for queue, want := range map[string]string{
		"https://192.0.2.7:36547": "192.0.2.7:36547", "http://192.0.2.7:7331": "192.0.2.7:7332",
	} {
		if got, err := hubAddress(queue, Door{Port: 7332}, ""); err != nil || got != want {
			t.Errorf("%s: %q, %v, want %q", queue, got, err, want)
		}
	}
	const local = "http://127.0.0.1:7331"
	if got, err := hubAddress(local, Door{Port: 7332, Host: "192.0.2.8"}, ""); err != nil || got != "192.0.2.8:7332" {
		t.Errorf("bound interface: %q, %v", got, err)
	}
	door := Door{Port: 7332, Host: "192.0.2.8"}
	for queue, want := range map[string]string{
		"http://192.0.2.7:7331":  "192.0.2.8:7332",
		"https://192.0.2.7:8443": "192.0.2.7:8443",
	} {
		if got, err := hubAddress(queue, door, ""); err != nil || got != want {
			t.Errorf("split listener with %s: %q, %v, want %q", queue, got, err, want)
		}
	}
	if got, err := hubAddress(local, Door{Port: 7332}, "2001:db8::1"); err != nil || got != "[2001:db8::1]:7332" {
		t.Errorf("explicit IPv6 address: %q, %v", got, err)
	}
	if _, err := hubAddress(local, Door{Port: 7332, Host: "::1"}, ""); err == nil || !strings.Contains(err.Error(), "only listens on this computer") {
		t.Errorf("loopback listener: %v", err)
	}
}

func TestJoiningInterfacePrefersIPv4AndFallsBackToIPv6(t *testing.T) {
	var addrs []net.Addr
	for _, cidr := range []string{"2001:db8::1/64", "192.0.2.8/24", "2001:db8::2/64"} {
		ip, prefix, err := net.ParseCIDR(cidr)
		if err != nil {
			t.Fatal(err)
		}
		prefix.IP = ip
		addrs = append(addrs, prefix)
	}
	if got := interfaceAddresses(addrs, false); !slices.Equal(got, []string{"192.0.2.8"}) {
		t.Errorf("dual stack: %v", got)
	}
	if got := interfaceAddresses(addrs[:1], false); !slices.Equal(got, []string{"2001:db8::1"}) {
		t.Errorf("IPv6 fallback: %v", got)
	}
	if got := interfaceAddresses(addrs[:1], true); len(got) != 0 {
		t.Errorf("IPv4-only listener advertised IPv6: %v", got)
	}
}

func TestSameKindAttachSurvivesUnreadableRelease(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "myce")
	if err := os.WriteFile(exe, []byte("#!/bin/sh\n[ \"$1\" = version ] && exit 0\necho attached\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(LineHandler(unreadableRelease{}, Door{}, exe, "", ""))
	defer srv.Close()
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `curl -fsSk "$1" | sh -s 12345678`, "attach", srv.URL+RouteLine)
	cmd.Env = append(os.Environ(), "HOME="+t.TempDir())
	if out, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(out), "attached") {
		t.Fatalf("same-kind attach: %v\n%s", err, out)
	}
}
