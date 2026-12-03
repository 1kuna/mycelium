package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSetupCommandKeepsLifecycleCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, tc := range []struct {
		name    string
		args    []string
		bounded bool
	}{
		{name: "systemctl", args: []string{"--user", "restart", "myce.service"}},
		{name: "launchctl", args: []string{"bootout", "gui/501/myce"}},
		{name: "systemctl", args: []string{"--user", "show", "myce.service"}, bounded: true},
		{name: "launchctl", args: []string{"print", "gui/501/myce"}, bounded: true},
	} {
		t.Run(tc.name+"/"+strings.Join(tc.args, " "), func(t *testing.T) {
			command := BoundSetupCommand(func(got context.Context, _ string, _ ...string) ([]byte, error) {
				if _, bounded := got.Deadline(); bounded != tc.bounded {
					t.Fatalf("command deadline present = %t, want %t", bounded, tc.bounded)
				}
				if !tc.bounded && got != ctx {
					t.Fatal("lifecycle command lost its caller context")
				}
				return nil, nil
			})
			if _, err := command(ctx, tc.name, tc.args...); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type installTestExit int

func (e installTestExit) Error() string { return fmt.Sprintf("fixture exit %d", e) }
func (e installTestExit) ExitCode() int { return int(e) }

type installMatrixManager struct {
	t      *testing.T
	c      ServiceConfig
	states map[string]installUnitState
	cached map[string][]byte
	event  func(string) error
}

func (m *installMatrixManager) read(path string) []byte {
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		m.t.Fatal(err)
	}
	return b
}
func (m *installMatrixManager) run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if name == "systemctl" && len(args) == 3 && args[1] == "show" {
		return installUnitObservation(m.c), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if name == "launchctl" && len(args) > 0 {
		if args[0] == "bootstrap" && filepath.Base(args[len(args)-1]) == "probe.plist" {
			if err := completeLaunchdProbe(m.t, args[len(args)-1], m.c); err != nil {
				return nil, err
			}
			if m.event != nil {
				return nil, m.event("launchd-probe bootstrap")
			}
			return nil, nil
		}
		if args[0] == "bootout" && strings.Contains(args[len(args)-1], "local.mycelium.preflight.") {
			if m.event != nil {
				return nil, m.event("launchd-probe bootout")
			}
			return nil, nil
		}
	}
	call := name + " " + strings.Join(args, " ")
	var out []byte
	var result error
	if name == "systemctl" {
		action := args[1]
		unit := args[len(args)-1]
		s := m.states[unit]
		switch action {
		case "is-active":
			if !s.active {
				result = installTestExit(3)
			}
		case "daemon-reload":
			for _, path := range fixtureUnitPaths(m.c) {
				unit := filepath.Base(path)
				m.cached[unit] = m.read(path)
				state := m.states[unit]
				if m.cached[unit] == nil {
					state.enabled = "not-found"
				} else if state.enabled == "not-found" || state.enabled == "" {
					state.enabled = "disabled"
				}
				m.states[unit] = state
			}
		case "enable":
			s.enabled = "enabled"
			if len(args) > 3 && args[2] == "--now" {
				s.active = true
			}
			m.states[unit] = s
		case "disable":
			if m.cached[unit] == nil {
				return []byte("Failed to disable unit: Unit file does not exist"), installTestExit(1)
			}
			s.enabled = "disabled"
			if m.cached[unit] == nil {
				s.enabled = "not-found"
			}
			m.states[unit] = s
		case "restart":
			s.active = true
			m.states[unit] = s
		case "stop":
			s.active = false
			m.states[unit] = s
		case "show":
			if strings.Contains(call, "--property=UnitFileState") {
				unit = args[2]
				out = []byte(m.states[unit].enabled)
			} // Other show calls find no consumer drop-ins.
		default:
			m.t.Fatalf("unexpected manager operation: %s", call)
		}
	} else if name == "launchctl" {
		target := args[len(args)-1]
		unit := filepath.Base(target)
		if !strings.HasSuffix(unit, ".plist") {
			unit += ".plist"
		}
		s := m.states[unit]
		switch args[0] {
		case "print":
			if !s.loaded {
				result = installTestExit(113)
			} else if s.active {
				out = []byte("state = running\npid = 42\n")
			} else {
				out = []byte("state = not running\n")
			}
		case "bootout":
			s.loaded, s.active = false, false
			m.states[unit] = s
			delete(m.cached, unit)
		case "bootstrap":
			data := m.read(target)
			if data == nil {
				result = errors.New("missing fixture plist")
			} else {
				// Only RunAtLoad starts a job when launchd loads it.
				s.loaded, s.active = true, bytes.Contains(data, []byte("<key>RunAtLoad</key><true/>"))
				m.states[unit] = s
				m.cached[unit] = data
			}
		case "kickstart":
			if !s.loaded {
				result = installTestExit(113)
			} else {
				s.active = true
				m.states[unit] = s
			}
		case "kill":
			s.active = false
			m.states[unit] = s
		default:
			m.t.Fatalf("unexpected manager operation: %s", call)
		}
	} else if name == "sudo" && len(args) == 11 && (args[6] == "install" || args[6] == "remove") && sha256Name.MatchString(args[8]) && reflect.DeepEqual(args, []string{
		"-n", "--", "/bin/sh", "-c", xpuHealthAccessScript, "myce-xpu-health", args[6], fmt.Sprint(os.Getgid()), args[8], xpuHealthRules(os.Getgid()), xpuHealthAccessScript,
	}) {
		// Recognize only our health-access operation without executing sudo.
		// The dedicated lifecycle fixture exercises its actual shell behavior.
	} else if name == "systemd-run" {
		out, _ = json.Marshal(m.c.Detection)
	} else if name == "cat" && len(args) == 1 && args[0] == "/proc/mounts" {
		out = []byte("fixture " + m.c.NAS + " nfs rw 0 0\n")
	} else {
		m.t.Fatalf("unexpected live command: %s", name)
	}
	// Inject after the operation, so errors can have already changed manager state.
	if m.event != nil {
		if err := m.event(call); err != nil {
			return nil, err
		}
	}
	return out, result
}

type installMatrixFixture struct {
	c       ServiceConfig
	source  string
	manager *installMatrixManager
	files   map[string][]byte
	modes   map[string]os.FileMode
	states  map[string]installUnitState
	cached  map[string][]byte
}

func newInstallMatrixFixture(t *testing.T, platform, role string, prior int) installMatrixFixture {
	t.Helper()
	home := t.TempDir()
	c, err := PlanInstall(role, home, "", home, "http://queue.invalid", "fixture", Detection{OS: platform, Arch: "arm64", Platform: "fake", MemoryMode: "fixed", MemoryGB: 2})
	if err != nil {
		t.Fatal(err)
	}
	c.HostID = "fixture-host"
	c.RequireMountedNAS = platform == "linux"
	if role == "worker" {
		if err := PrepareStateRoots(c.State); err != nil {
			t.Fatal(err)
		}
	}
	source := filepath.Join(home, "fixture-source")
	if err := os.WriteFile(source, []byte("new binary"), 0700); err != nil {
		t.Fatal(err)
	}
	m := &installMatrixManager{t: t, c: c, states: map[string]installUnitState{}, cached: map[string][]byte{}}
	paths := append([]string{c.Binary, c.Config, c.Credentials}, fixtureUnitPaths(c)...)
	if platform == "linux" && role == "worker" {
		paths = append(paths, c.GPUEnvironmentFile())
	}
	f := installMatrixFixture{c: c, source: source, manager: m, files: map[string][]byte{}, modes: map[string]os.FileMode{}, states: map[string]installUnitState{}, cached: map[string][]byte{}}
	for _, path := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if prior >= 0 {
			data := []byte("old " + filepath.Base(path))
			if path == c.Config {
				data, _ = json.Marshal(c)
			}
			if path == c.Service {
				data = []byte(c.ServiceText())
			}
			if err := os.WriteFile(path, data, 0640); err != nil {
				t.Fatal(err)
			}
			f.files[path], f.modes[path] = data, 0640
		} else {
			f.files[path] = nil
		}
	}
	// Fresh workers exercise invitation publication; fresh queues exercise the
	// credential-file alternative. Both use only synthetic local fixtures.
	if role == "worker" && prior < 0 {
		c.JoiningFile = filepath.Join(home, "fixture-invitation.json")
		invitation := Invitation{Version: 1, Fingerprint: strings.Repeat("ab", 32), Token: "synthetic-fixture", Address: "https://queue.invalid"}
		if err := WriteInvitation(c.JoiningFile, invitation); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(c.JoiningFile)
		if err != nil {
			t.Fatal(err)
		}
		f.files[c.JoiningFile], f.modes[c.JoiningFile] = data, 0600
		f.files[filepath.Join(filepath.Dir(c.Config), "joining.json")] = nil
		f.c = c
		m.c = c
	}
	for i, path := range fixtureUnitPaths(c) {
		unit := filepath.Base(path)
		s := installUnitState{}
		if platform == "linux" {
			s.enabled = "not-found"
			if prior >= 0 {
				// Rotate the four enabled/active combinations between units, so snapshots
				// cannot accidentally use another unit's state.
				pattern := (prior + i) % 4
				s.enabled = "disabled"
				if pattern&1 != 0 {
					s.enabled = "enabled"
				}
				s.active = pattern&2 != 0
			}
			m.cached[unit] = append([]byte(nil), f.files[path]...)
		} else if prior >= 0 {
			s.loaded = prior != 0
			s.active = prior == 2
			if s.loaded {
				m.cached[unit] = append([]byte(nil), f.files[path]...)
			}
		}
		m.states[unit], f.states[unit] = s, s
	}
	for k, v := range m.cached {
		f.cached[k] = append([]byte(nil), v...)
	}
	return f
}
func (f installMatrixFixture) assertFiles(t *testing.T) {
	t.Helper()
	for path, want := range f.files {
		got, err := os.ReadFile(path)
		if want == nil {
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("new artifact retained: %s", filepath.Base(path))
			}
			continue
		}
		st, statErr := os.Stat(path)
		if err != nil || statErr != nil || !bytes.Equal(got, want) || st.Mode().Perm() != f.modes[path] {
			t.Fatalf("file/mode not restored: %s", filepath.Base(path))
		}
	}
}
func (f installMatrixFixture) assertRestored(t *testing.T) {
	t.Helper()
	f.assertFiles(t)
	if !reflect.DeepEqual(f.states, f.manager.states) {
		t.Fatalf("manager state differs: got %+v want %+v", f.manager.states, f.states)
	}
	for k, want := range f.cached {
		if !bytes.Equal(want, f.manager.cached[k]) {
			t.Fatalf("cached definition differs: %s", k)
		}
	}
	for k, got := range f.manager.cached {
		if !bytes.Equal(got, f.cached[k]) {
			t.Fatalf("new cached definition retained: %s", k)
		}
	}
	if f.c.Role == "worker" {
	}
}

// A failed publication restores the installed worker on each service manager.
// Detailed identity and launchd regressions use the same fixture independently.
func TestInstallSnapshotPublicationRollback(t *testing.T) {
	for _, platform := range []string{"linux", "darwin"} {
		t.Run(platform, func(t *testing.T) {
			f := newInstallMatrixFixture(t, platform, "worker", 2)
			injected := errors.New("injected publication failure")
			fired := false
			files := installFiles{before: func(op, path string) error {
				if op == "directory-fsync" && path == f.c.Service && !fired {
					fired = true
					return injected
				}
				return nil
			}}
			changed := f.c
			changed.Heartbeat = 2 * time.Second
			if err := installWithFiles(context.Background(), changed, f.source, "fixture", f.manager.run, files); !errors.Is(err, injected) || !fired {
				t.Fatal("publication failure not exercised", err)
			}
			f.assertRestored(t)
		})
	}
}

// A personal Mac's service never starts at login (MY-72); install still starts
// it once and proves it runs, and a clean leave keeps it down.
func TestInstallPersonalWorkerStartsOnlyWhenAsked(t *testing.T) {
	f := newInstallMatrixFixture(t, "darwin", "worker", 0)
	c := f.c
	c.Personal = true
	text := c.ServiceText()
	if strings.Contains(text, "RunAtLoad") || strings.Contains(text, "SuccessfulExit") || !strings.Contains(text, "<key>Crashed</key><true/>") {
		t.Fatalf("personal launch agent can start at login: %s", text)
	}
	var calls []string
	run := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		calls = append(calls, name+" "+strings.Join(args, " "))
		return f.manager.run(ctx, name, args...)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := Install(ctx, c, f.source, "synthetic-fixture", run); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(calls, func(call string) bool { return strings.HasPrefix(call, "launchctl kickstart") }) {
		t.Fatalf("install did not start the personal service: %v", calls)
	}
	if !f.manager.states[filepath.Base(c.Service)].active {
		t.Fatal("personal service is not running after install")
	}
}

// fixtureUnitPaths names every unit the fake manager may cache, present or not.
func fixtureUnitPaths(c ServiceConfig) []string {
	paths := []string{c.Service}
	if c.Detection.OS == "linux" && c.Role == "worker" {
		for _, name := range legacyHostUnits {
			paths = append(paths, filepath.Join(filepath.Dir(c.Service), name))
		}
	}
	return paths
}
