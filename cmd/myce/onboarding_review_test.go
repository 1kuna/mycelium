package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"mycelium/internal/myce"
)

type offlineOnboardingTransport struct{ calls *int }

func (r offlineOnboardingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	*r.calls++
	return nil, errors.New("offline fixture")
}

func TestReviewOfflineInstallDoesNotDownloadTools(t *testing.T) {
	home := t.TempDir()
	credentials := filepath.Join(home, "synthetic-credentials.env")
	if err := os.WriteFile(credentials, []byte("MYCE_TOKEN=synthetic-test-secret\nMYCE_QUEUE=http://queue.invalid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", filepath.Join(home, "empty-path"))
	downloads := 0
	old := http.DefaultTransport
	http.DefaultTransport = offlineOnboardingTransport{&downloads}
	defer func() { http.DefaultTransport = old }()
	p := myce.MachineProbe{OS: "linux", Arch: "arm64", Glob: func(string) ([]string, error) { return nil, nil }, ReadFile: func(string) ([]byte, error) { return nil, os.ErrNotExist }}
	p.Command = func(ctx context.Context, n string, args ...string) ([]byte, error) {
		switch n {
		case "cat":
			return []byte("fixture " + home + " nfs rw 0 0\n"), nil
		case "loginctl":
			return []byte("yes"), nil
		case "systemctl":
			if len(args) > 1 && args[1] == "is-active" {
				return nil, installFixtureExit(3)
			}
			return fakeSetupManager(ctx, n, args...)
		case "systemd-run":
			return json.Marshal(myce.HardwarePreflight{Detection: myce.Detection{OS: "linux", Arch: "arm64", Platform: "cpu", MemoryMode: "fixed"}})
		case "uv", "pixi":
			t.Error("install eagerly invoked backend")
		}
		return nil, exec.ErrNotFound
	}
	err := setupCommandWithAccountLookup([]string{"install", "worker", "--nas", home, "--gpu", "cpu", "--environment-file", credentials, "--environment-cache-bytes", "1048576"}, p, home, func(string) (myce.WorkerAccount, error) { return myce.WorkerAccount{}, myce.ErrHostIdentity })
	if err != nil || downloads != 0 {
		t.Fatalf("offline/no-recipe onboarding: downloads=%d err=%v", downloads, err)
	}
	c, err := myce.ReadServiceConfig(filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json"))
	if err != nil || c.Path != os.Getenv("PATH") {
		t.Fatal("service PATH changed", err)
	}
}

func TestInstallDetectsPersonalMachineWithoutNAS(t *testing.T) {
	for _, tc := range []struct {
		name, battery, chassis string
		personal               bool
	}{
		{name: "battery", battery: "Battery", personal: true},
		{name: "laptop chassis", chassis: "10", personal: true},
		{name: "desktop", chassis: "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			probe := myce.MachineProbe{
				OS: "linux", Arch: "arm64",
				Files: fstest.MapFS{
					"sys/class/dmi/id/chassis_type":    {Data: []byte(tc.chassis)},
					"sys/class/power_supply/BAT0/type": {Data: []byte(tc.battery)},
				},
				Command: func(ctx context.Context, name string, args ...string) ([]byte, error) {
					switch name {
					case "cat":
						// An unrelated share must never be selected or written.
						return []byte("fixture " + filepath.Join(home, "unrelated") + " nfs rw 0 0\n"), nil
					case "nvidia-smi", "sycl-ls":
						return nil, exec.ErrNotFound
					case "loginctl":
						return []byte("yes"), nil
					case "systemctl":
						return fakeSetupManager(ctx, name, args...)
					}
					t.Fatalf("unexpected probe %s %v", name, args)
					return nil, nil
				},
			}
			var plan myce.ServiceConfig
			install := func(_ context.Context, c myce.ServiceConfig, _, _ string, _ func(context.Context, string, ...string) ([]byte, error)) error {
				plan = c
				return nil
			}
			lookup := func(string) (myce.WorkerAccount, error) { return myce.WorkerAccount{}, myce.ErrHostIdentity }
			err := setupCommandWithInstallerTimeout([]string{"install", "worker"}, probe, home, lookup, install, myce.SetupTimeout)
			if err != nil {
				t.Fatal(err)
			}
			if plan.DailyUse != tc.personal || plan.Laptop != tc.personal || plan.Desktop == tc.personal {
				t.Fatalf("profile: daily=%v laptop=%v desktop=%v", plan.DailyUse, plan.Laptop, plan.Desktop)
			}
			if plan.NAS != "" || plan.Checkpoints != "" || plan.ModelRoot != "" || plan.EnvironmentRoot != "" || plan.RequireMountedNAS {
				t.Fatal("install selected storage without a matching mount")
			}
			if _, err := os.Stat(filepath.Join(home, "unrelated")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("installer touched an unrelated mount", err)
			}
		})
	}
}

func TestReviewDesktopTrueSurvivesInstallRerun(t *testing.T) {
	c, p := savedInstallFixture(t, "worker")
	c.DailyUse, c.Desktop, c.Laptop = true, true, false
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(c.Config, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err = setupCommandWithProbe([]string{"install", "worker", "--config", c.Config}, p, c.WorkerHome); err != nil {
		t.Fatal(err)
	}
	got, err := myce.ReadServiceConfig(c.Config)
	if err != nil || !got.Desktop || !got.DailyUse || got.Laptop {
		t.Fatal("desktop policy lost", err)
	}
	if !strings.Contains(strings.Join(got.Args(), " "), "--desktop=true") {
		t.Fatal("desktop lost from service command")
	}
}
