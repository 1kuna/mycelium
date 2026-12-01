package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"

	"strings"
	"syscall"
	"testing"
	"time"
)

func preserveWorkerFixture(t *testing.T) (ServiceConfig, string) {
	t.Helper()
	home := t.TempDir()
	c, err := PlanInstall("worker", home, "", home, "http://queue.invalid", "fixture", Detection{OS: "linux", Arch: "amd64", Platform: "fake", MemoryMode: "fixed", MemoryGB: 2})
	if err != nil {
		t.Fatal(err)
	}
	c.HostID = "fixture-host"
	c.AllowDeviceless = true
	source := filepath.Join(home, "source")
	if err = os.WriteFile(source, []byte("first binary"), 0700); err != nil {
		t.Fatal(err)
	}
	return c, source
}
func fakeInstallManager(c ServiceConfig) func(context.Context, string, ...string) ([]byte, error) {
	return func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && len(args) == 3 && args[1] == "show" {
			return installUnitObservation(c), nil
		}
		return nil, nil
	}
}

func installUnitObservation(c ServiceConfig) []byte {
	return []byte("FragmentPath=" + c.Service + "\nDropInPaths=\nActiveState=active\nSlice=" + c.workerSlice() + "\nOOMScoreAdjust=0\nControlGroup=/user.slice/" + c.workerSlice() + "/" + filepath.Base(c.Service) + "\n")
}

func TestInstallRepairsJoiningAddressWithSavedPin(t *testing.T) {
	for _, tc := range []string{"new address", "config already updated", "wrong pin"} {
		t.Run(tc, func(t *testing.T) {
			c, source := preserveWorkerFixture(t)
			server, authority := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/ping" || r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
					w.WriteHeader(http.StatusUnauthorized)
				}
			}))
			address := server.URL
			c.Queue = "https://old-queue.invalid:7443"
			c.JoiningFile = filepath.Join(c.NAS, "invitation.json")
			authority.Address = c.Queue
			if err := WriteInvitation(c.JoiningFile, authority); err != nil {
				t.Fatal(err)
			}
			if err := Install(t.Context(), c, source, "", fakeInstallManager(c)); err != nil {
				t.Fatal(err)
			}
			c, err := ReadServiceConfig(c.Config)
			if err != nil {
				t.Fatal(err)
			}
			if tc == "config already updated" {
				c.Queue = address
				data, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(c.Config, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			before := map[string][]byte{}
			for _, path := range []string{c.Config, c.JoiningFile, c.Binary, c.Service} {
				before[path], err = os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc == "wrong pin" {
				untrusted, _ := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					t.Error("sent an authenticated request to an untrusted queue")
				}))
				address = untrusted.URL
			}
			c.Queue = address
			err = Install(t.Context(), c, source, "", fakeInstallManager(c))
			if tc == "wrong pin" {
				if !errors.Is(err, errJoiningIdentity) || !strings.Contains(err.Error(), "saved certificate pin") {
					t.Fatalf("expected a pinned identity refusal: %v", err)
				}
				for path, want := range before {
					if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
						t.Fatal("refused repair changed installed files", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			saved, err := ReadServiceConfig(c.Config)
			if err != nil || saved.Queue != address {
				t.Fatal("repaired worker config did not save the address", err)
			}
			got, err := ReadInvitation(c.JoiningFile)
			authority.Address = address
			if err != nil || got != authority {
				t.Fatal("repaired joining file lost the address or changed the authority", err)
			}
		})
	}
}

func TestInstallJoiningAddressRepairSurvivesInterruption(t *testing.T) {
	// Use the same saved-config/--queue overlay for the interrupted attempt and
	// the retry, as the install worker command does.
	repair := func(path, address, source string, files installFiles) error {
		c, err := ReadServiceConfig(path)
		if err != nil {
			return err
		}
		var values ServiceConfig
		flags := flag.NewFlagSet("install worker", flag.ContinueOnError)
		RegisterInstallFlags(flags, &values)
		if err := flags.Parse([]string{"--queue", address}); err != nil {
			return err
		}
		c, err = OverlayInstallFlags(flags, c, values)
		if err != nil {
			return err
		}
		return installWithFiles(context.Background(), c, source, "", fakeInstallManager(c), files)
	}
	if path := os.Getenv("MYCE_TEST_REPAIR_CONFIG"); path != "" {
		c, err := ReadServiceConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		publications := 0
		err = repair(path, os.Getenv("MYCE_TEST_REPAIR_ADDRESS"), os.Getenv("MYCE_TEST_REPAIR_SOURCE"), installFiles{publication: func(path string, _ []byte, _ os.FileMode, _ bool) error {
			if path == c.Config || path == c.JoiningFile {
				publications++
				if publications == 2 {
					// The first address file is fully synced. Die before publishing
					// the second, bypassing the installer's deferred rollback.
					if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
						return err
					}
					select {}
				}
			}
			return nil
		}})
		t.Fatal("interruption seam was not reached", err)
	}
	c, source := preserveWorkerFixture(t)
	server, authority := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer throwaway-test-only" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	address := server.URL
	authority.Address = "https://old-queue.invalid:7443"
	c.Queue = authority.Address
	c.JoiningFile = filepath.Join(c.NAS, "invitation.json")
	if err := WriteInvitation(c.JoiningFile, authority); err != nil {
		t.Fatal(err)
	}
	if err := Install(context.Background(), c, source, "", fakeInstallManager(c)); err != nil {
		t.Fatal(err)
	}
	c, err := ReadServiceConfig(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestInstallJoiningAddressRepairSurvivesInterruption$")
	child.Env = append(os.Environ(), "MYCE_TEST_REPAIR_CONFIG="+c.Config, "MYCE_TEST_REPAIR_ADDRESS="+address, "MYCE_TEST_REPAIR_SOURCE="+source)
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("installer did not die at the publication seam: %v\n%s", err, output)
	}
	interrupted, err := ReadServiceConfig(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadInvitation(interrupted.JoiningFile)
	if err != nil {
		t.Fatal(err)
	}
	if got.Fingerprint != authority.Fingerprint {
		t.Fatal("interruption changed the installed pin")
	}
	if got.Address != address {
		t.Fatal("interrupted repair left the service using the old queue address")
	}
	if interrupted.Queue != c.Queue {
		t.Fatal("test did not interrupt between the two address publications")
	}
	// The service's --joining-file reconnect path uses this authority even while
	// the config still has the old address; no discovery is available here.
	client, err := ResolveJoining(context.Background(), got, "", &fakeDiscovery{})
	if err != nil {
		t.Fatal("worker cannot reconnect after interruption", err)
	}
	client.HTTP.CloseIdleConnections()
	if err := repair(c.Config, address, source, installFiles{}); err != nil {
		t.Fatal("repeating the repair failed", err)
	}
	saved, err := ReadServiceConfig(c.Config)
	if err != nil || saved.Queue != address {
		t.Fatal("repeated repair did not reconcile the config address", err)
	}
	got, err = ReadInvitation(saved.JoiningFile)
	authority.Address = address
	if err != nil || got != authority {
		t.Fatal("repeated repair lost the address or changed the installed authority", err)
	}
}

type inactiveInstallUnit struct{}

func (inactiveInstallUnit) Error() string { return "inactive fixture unit" }
func (inactiveInstallUnit) ExitCode() int { return 3 }

func TestInstallManagerRollbackRecoveryFailure(t *testing.T) {
	for _, failure := range []string{"reload", "restart", "canceled"} {
		t.Run(failure, func(t *testing.T) {
			c, source := preserveWorkerFixture(t)
			if err := Install(context.Background(), c, source, "fixture", fakeInstallManager(c)); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			injected, recoveryFailure := errors.New("registration failed"), errors.New("recovery failed")
			failed, stopped, recovered := false, false, false
			manager := func(ctx context.Context, name string, args ...string) ([]byte, error) {
				if name == "systemctl" && len(args) == 3 && args[1] == "show" {
					return installUnitObservation(c), nil
				}
				call := strings.Join(args, " ")
				if call == "--user enable --now myce-worker.service" {
					failed = true
					cancel()
					return nil, injected
				}
				if failed {
					if ctx.Err() != nil {
						t.Fatal("rollback reused canceled install context")
					}
					if failure == "reload" && call == "--user daemon-reload" || failure == "restart" && call == "--user restart myce-worker.service" {
						return nil, recoveryFailure
					}
					stopped = stopped || call == "--user stop myce-worker.service"
					recovered = recovered || call == "--user restart myce-worker.service"
				}
				return fakeInstallManager(c)(ctx, name, args...)
			}
			c.Heartbeat = 2 * time.Second
			err := Install(ctx, c, source, "", manager)
			if !errors.Is(err, injected) {
				t.Fatal("lost original failure", err)
			}
			if failure == "canceled" {
				if !recovered || stopped {
					t.Fatal("canceled install did not recover prior active worker")
				}
			} else if !errors.Is(err, recoveryFailure) || !stopped || !strings.Contains(err.Error(), "rollback incomplete") {
				t.Fatal("failed rollback did not stop worker and report recovery failure", err)
			}
		})
	}
}

func TestInstallFailureRecoveryAndFilesystems(t *testing.T) {
	for _, failure := range []string{"write", "rename", "fsync", "directory-fsync", "EXDEV", "reload", "preactivation", "enable"} {
		t.Run(failure, func(t *testing.T) {
			c, source := preserveWorkerFixture(t)
			// Deliberately separate runtime artifacts, durable config/state and units.
			c.Binary = filepath.Join(t.TempDir(), "runtime-myce")
			c.Service = filepath.Join(t.TempDir(), "myce-worker.service")
			if err := Install(context.Background(), c, source, "synthetic-fixture", fakeInstallManager(c)); err != nil {
				t.Fatal(err)
			}
			paths := []string{c.Binary, c.Config, c.Service, c.GPUEnvironmentFile()}
			before := map[string][]byte{}
			for _, path := range paths {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				before[path] = data
			}
			custody := filepath.Join(c.State, "custody-fixture")
			os.WriteFile(custody, []byte("unique custody"), 0600)
			os.WriteFile(c.DB, []byte("queue fixture bytes"), 0600)
			os.WriteFile(source, []byte("replacement binary"), 0700)
			fired := false
			injected := errors.New("injected install failure")
			files := installFiles{before: func(op, path string) error {
				if path == c.Config && op == failure {
					fired = true
					return injected
				}
				return nil
			}, rename: func(source, destination string) error {
				if filepath.Dir(source) != filepath.Dir(destination) {
					return syscall.EXDEV
				}
				if failure == "EXDEV" && destination == c.Config {
					fired = true
					return syscall.EXDEV
				}
				return os.Rename(source, destination)
			}}
			reloaded := false
			manager := func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name == "systemctl" && len(args) == 3 && args[1] == "show" {
					return installUnitObservation(c), nil
				}
				call := strings.Join(args, " ")
				if call == "--user daemon-reload" {
					reloaded = true
				}
				if call == "--user is-active --quiet myce-worker.service" {
					return nil, inactiveInstallUnit{}
				}

				if failure == "reload" && call == "--user daemon-reload" || failure == "preactivation" && reloaded && strings.Contains(call, "--property=DropInPaths") || failure == "enable" && call == "--user enable --now myce-worker.service" {
					fired = true
					return nil, injected
				}

				return nil, nil
			}
			changed := c
			changed.Nice = 0
			if err := installWithFiles(context.Background(), changed, source, "", manager, files); err == nil || !fired {
				t.Fatal("fault was not exercised", err)
			}
			for path, want := range before {
				got, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("original artifact not restored: %s", filepath.Base(path))
				}
			}
			if got, _ := os.ReadFile(custody); string(got) != "unique custody" {
				t.Fatal("custody changed")
			}
			if got, _ := os.ReadFile(c.DB); string(got) != "queue fixture bytes" {
				t.Fatal("queue bytes changed")
			}
			for _, path := range []string{c.Binary, c.Config} {
				backups, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".Trash", "*-"+filepath.Base(path)))
				found := false
				for _, backup := range backups {
					data, _ := os.ReadFile(backup)
					found = found || bytes.Equal(data, before[path])
				}
				if !found {
					t.Fatal("missing recoverable original", filepath.Base(path))
				}
			}
		})
	}
	t.Run("same-directory-renames", func(t *testing.T) {
		c, source := preserveWorkerFixture(t)
		c.Binary = filepath.Join(t.TempDir(), "runtime-myce")
		c.Service = filepath.Join(t.TempDir(), "myce-worker.service")
		renames := map[string]bool{}
		files := installFiles{rename: func(source, destination string) error {
			renames[destination] = true
			if filepath.Dir(source) != filepath.Dir(destination) {
				return syscall.EXDEV
			}
			return os.Rename(source, destination)
		}}
		if err := installWithFiles(context.Background(), c, source, "synthetic-fixture", fakeInstallManager(c), files); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{c.Binary, c.Config, c.Credentials, c.GPUEnvironmentFile(), c.Service} {
			if !renames[path] {
				t.Fatal("artifact publication was not exercised", filepath.Base(path))
			}
		}
	})
}

func TestInstallDropInsPreservedAndConflictsBlock(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		safe       bool
	}{
		{"resource policy", "[Service]\nCPUQuota=45%\n", true},
		{"notifier", "[Service]\nEnvironment=MYCE_HEALTH_NOTIFY=/fixture/notify\nEnvironment=MYCE_HEALTH_NOTIFY_OWNER=fixture\n", true},
		{"quoted notifier", "[Service]\nEnvironment=\"MYCE_HEALTH_NOTIFY=/fixture/notify --mode health\" 'EXTRA=a \"quote\"'\n", true},
		{"continued notifier", "[Service]\nEnvironment=EXTRA=one \\\n OTHER=two\n", true},
		{"exec", "[Service]\nExecStart=\nExecStart=/usr/bin/true\n", false},
		{"user", "[Service]\nUser=other\n", false},
		{"activation type", "[Service]\nType=simple\n", false},
		{"notification owner", "[Service]\nNotifyAccess=none\n", false},
		{"kill mode", "[Service]\nKillMode=process\n", false},
		{"token", "[Service]\nEnvironment=MYCE_TOKEN=other\n", false},
		{"quoted token", "[Service]\nEnvironment=EXTRA=one \"MYCE_TOKEN=other\"\n", false},
		{"escaped token", "[Service]\nEnvironment=\\x4dYCE_TOKEN=other\n", false},
		{"continued token", "[Service]\nEnvironment=EXTRA=one \\\n MYCE_TOKEN=other\n", false},
		{"path", "[Service]\nEnvironment=PATH=/other\n", false},
		{"GPU runtime", "[Service]\nEnvironment=CUDA_VISIBLE_DEVICES=other\n", false},
		{"new GPU runtime", "[Service]\nEnvironment=CUDA_VISIBLE_DEVICES=other\n", true},
		{"queue authority", "[Service]\nEnvironment=MYCE_QUEUE=http://other.invalid\n", false},
		{"joining authority", "[Service]\nEnvironment=MYCE_JOINING_FILE=/other\n", false},
		{"credential path", "[Service]\nEnvironmentFile=/other\n", false},
		{"reset credential path", "[Service]\nEnvironmentFile=\n", false},
		{"unset token", "[Service]\nUnsetEnvironment=MYCE_TOKEN\n", false},
		{"pass token", "[Service]\nPassEnvironment=MYCE_TOKEN\n", false},
		{"unset unrelated", "[Service]\nUnsetEnvironment=EXTRA\n", true},
		{"unterminated quote", "[Service]\nEnvironment=\"EXTRA=one\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, source := preserveWorkerFixture(t)
			if err := os.MkdirAll(filepath.Dir(c.GPUEnvironmentFile()), 0700); err != nil {
				t.Fatal(err)
			}
			runtime := "PATH=/fixture/bin\n"
			if tc.name == "GPU runtime" {
				runtime += "CUDA_VISIBLE_DEVICES=0\n"
			}
			if err := os.WriteFile(c.GPUEnvironmentFile(), []byte(runtime), 0600); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "override.conf")
			os.WriteFile(path, []byte(tc.body), 0600)
			enabled := false
			manager := func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if strings.Contains(strings.Join(args, " "), "--property=DropInPaths") {
					return []byte(path), nil
				}
				if strings.Contains(strings.Join(args, " "), " enable ") {
					enabled = true
				}
				return nil, nil
			}
			err := Install(context.Background(), c, source, "synthetic-fixture", manager)
			safe := tc.safe
			if (err == nil) != safe || enabled != safe {
				t.Fatal("wrong service-contract decision", err)
			}
			if data, _ := os.ReadFile(path); !bytes.Equal(data, []byte(tc.body)) {
				t.Fatal("consumer drop-in changed")
			}
		})
	}
}

func TestServiceConfigVersionAndSanitizedDiff(t *testing.T) {
	c, _ := preserveWorkerFixture(t)
	changed := c
	changed.EnvironmentFile = "/fixture/secret-reference"
	changed.Path = "/fixture/private-command-path"
	changed.Nice = 0
	diff := InstallConfigDiff(c, changed)
	for _, key := range []string{"environment_file: changed", "path: changed", "nice: changed"} {
		if !strings.Contains(diff, key) {
			t.Fatal("missing changed field")
		}
	}
	if strings.Contains(diff, "secret-reference") || strings.Contains(diff, "private-command-path") || strings.Contains(diff, "/fixture/") {
		t.Fatal("diff exposed a value")
	}
	os.MkdirAll(filepath.Dir(c.Config), 0700)
	for _, data := range []string{`{"version":2}`, `{"version":-1}`, `{"version":1,"unrecognized_setting":true}`} {
		if err := os.WriteFile(c.Config, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadServiceConfig(c.Config); err == nil {
			t.Fatal("unsupported config was accepted")
		}
	}
}

// #216: repeated successful upgrades must not accumulate binary copies.
func TestInstallBackupsRetainOnlyPreviousInstall(t *testing.T) {
	c, source := preserveWorkerFixture(t)
	for version := 0; version < 8; version++ {
		if err := os.WriteFile(source, []byte(fmt.Sprintf("binary-%d", version)), 0700); err != nil {
			t.Fatal(err)
		}
		if err := Install(context.Background(), c, source, "fixture", fakeInstallManager(c)); err != nil {
			t.Fatal(err)
		}
		current, err := os.ReadFile(c.Binary)
		if err != nil || string(current) != fmt.Sprintf("binary-%d", version) {
			t.Fatalf("current install changed: %s %v", current, err)
		}
		for _, path := range []string{c.Binary, c.Config, c.Service} {
			backups, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".Trash", "*-"+filepath.Base(path)))
			if err != nil {
				t.Fatal(err)
			}
			expected := 0
			if version > 0 {
				expected = 1
			}
			if len(backups) != expected {
				t.Fatalf("version %d artifact %s backups = %v", version, filepath.Base(path), backups)
			}
			if path == c.Binary && version > 0 {
				previous, err := os.ReadFile(backups[0])
				if err != nil || string(previous) != fmt.Sprintf("binary-%d", version-1) {
					t.Fatalf("previous install lost: %s %v", previous, err)
				}
			}
		}
	}
}
