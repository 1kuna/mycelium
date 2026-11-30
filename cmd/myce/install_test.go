package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/myce"
)

// The fake manager exposes the same effective lifecycle properties as systemd.
func fakeSetupManager(_ context.Context, name string, args ...string) ([]byte, error) {
	if name == "systemctl" && strings.Contains(strings.Join(args, " "), "--property=TimeoutStopUSec") {
		return []byte("TimeoutStopUSec=45s\nTimeoutStartUSec=1min 30s\n"), nil
	}
	return nil, nil
}

// Preview fixtures provide read-only manager and mount observations and reject
// any attempt to provision, publish or change the service.
func dryInstallProbe(t *testing.T, home string, probe myce.MachineProbe) myce.MachineProbe {
	t.Helper()
	run := probe.Command
	probe.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		switch name {
		case "systemctl":
			if len(args) < 2 || args[0] != "--user" || args[1] != "show" && args[1] != "show-environment" && args[1] != "is-active" {
				t.Fatalf("dry run changed systemd state: %v", args)
			}
			return nil, nil
		case "launchctl":
			if len(args) != 2 || args[0] != "print" {
				t.Fatalf("dry run changed launchd state: %v", args)
			}
			return nil, nil
		case "loginctl":
			if len(args) == 0 || args[0] != "show-user" {
				t.Fatalf("dry run changed lingering: %v", args)
			}
			return []byte("yes"), nil
		case "cat":
			if len(args) == 1 && args[0] == "/proc/mounts" {
				return []byte("fixture " + home + " nfs rw 0 0\n"), nil
			}
		case "myce:mounts-nowait":
			return []byte("fixture:/nas on " + home + " (nfs)\n"), nil
		case "sudo", "systemd-run":
			t.Fatalf("dry run ran an activation command: %s %v", name, args)
		}
		if run != nil {
			return run(ctx, name, args...)
		}
		return nil, exec.ErrNotFound
	}
	return probe
}

func TestInstallCLIDryRunFakeDetection(t *testing.T) {
	for _, platform := range []string{"cuda", "xpu", "metal"} {
		t.Run(platform, func(t *testing.T) {
			home := t.TempDir()
			p := myce.MachineProbe{OS: "linux", Arch: "amd64", Command: func(ctx context.Context, n string, args ...string) ([]byte, error) {
				switch n {
				case "nvidia-smi":
					if platform == "cuda" {
						if strings.Contains(strings.Join(args, " "), "uuid,driver_version") {
							return []byte("GPU-test, driver"), nil
						}
						return []byte("RTX 4090, 24576"), nil
					}
				case "sycl-ls":
					if platform == "xpu" {
						return []byte("[level_zero:gpu] Intel UHD Integrated GPU"), nil
					}
				case "/usr/sbin/system_profiler":
					if platform == "metal" {
						return []byte("Metal Support: Metal 3"), nil
					}
				}
				return nil, exec.ErrNotFound
			}}
			p.Glob = func(pattern string) ([]string, error) {
				if platform == "xpu" && strings.Contains(pattern, "renderD") {
					return []string{"/dev/dri/renderD128"}, nil
				}
				return nil, nil
			}
			p.CommandEnv = func(ctx context.Context, _ map[string]string, n string, args ...string) ([]byte, error) {
				if n == "python3" {
					return []byte(`[{"identity":"uuid-test","fingerprint":"driver"}]`), nil
				}
				return p.Command(ctx, n, args...)
			}
			if platform == "cuda" {
				p = cudaPCIFixture(p, false)
			}
			if platform == "xpu" {
				p = integratedPCIFixture(p)
			}
			if platform == "metal" {
				p.OS = "darwin"
				p.Arch = "arm64"
			}
			if e := setupCommandWithProbe([]string{"install", "worker", "--nas", home, "--dry-run", "--environment-cache-bytes", "1048576", "--secret-root", filepath.Join(home, "named secrets")}, dryInstallProbe(t, home, p), home); e != nil {
				t.Fatal(e)
			}
			entries, _ := os.ReadDir(home)
			if len(entries) != 0 {
				t.Fatal("dry run wrote files")
			}
		})
	}
	home := t.TempDir()
	if e := setupCommandWithProbe([]string{"install", "queue", "--nas", filepath.Join(home, "nas"), "--dry-run"}, dryInstallProbe(t, home, myce.MachineProbe{OS: "linux", Arch: "arm64"}), home); e != nil {
		t.Fatal(e)
	}
}

func TestInstallCLIStoresAbsoluteCatalogPaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("MYCE_TOKEN", "test-only-token")
	fleet := filepath.Join(home, ".config", "myce", "fleet.env")
	os.MkdirAll(filepath.Dir(fleet), 0700)
	os.WriteFile(fleet, []byte("MYCE_TOKEN=test-only-token\nMYCE_QUEUE=http://queue:7331\n"), 0600)
	p := myce.MachineProbe{OS: "linux", Arch: "amd64", Command: fakeSetupManager}
	if err := setupCommandWithProbe([]string{"install", "queue", "--nas", home, "--require-mounted-nas=false", "--model-config", "models.yaml", "--environment-config", "environments/catalog.yaml"}, p, home); err != nil {
		t.Fatal(err)
	}
	c, err := myce.ReadServiceConfig(filepath.Join(home, ".local", "share", "mycelium", "queue", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	models, _ := filepath.Abs("models.yaml")
	environments, _ := filepath.Abs("environments/catalog.yaml")
	if c.ModelCatalog != models || c.EnvironmentCatalog != environments || c.EnvironmentRoot != filepath.Dir(environments) {
		t.Fatalf("relative service paths: %+v", c)
	}
}

func TestDoctorCLIUsesInjectedRunner(t *testing.T) {
	home := t.TempDir()
	t.Setenv("MYCE_TOKEN", "test-only-token")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/status" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	c := myce.ServiceConfig{Role: "queue", Detection: myce.Detection{OS: "linux"}, Queue: server.URL, NAS: home, State: home}
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, "config.json")
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	lingering := "yes\n"
	calls := map[string]int{}
	p := myce.MachineProbe{OS: "linux", Arch: "amd64", Command: func(ctx context.Context, name string, args ...string) ([]byte, error) {
		calls[name]++
		switch name {
		case "mount":
			return []byte("server:/nas on " + home + " type nfs (rw)\n"), nil
		case "uv":
			return []byte("uv test-version"), nil
		case "loginctl":
			return []byte(lingering), nil
		default:
			t.Fatalf("unexpected live command %s %v", name, args)
			return nil, errors.New("unexpected command")
		}
	}}
	noAccount := func(string) (myce.WorkerAccount, error) {
		t.Fatal("doctor looked up worker account")
		return myce.WorkerAccount{}, myce.ErrHostIdentity
	}
	if err = setupCommandWithAccountLookup([]string{"doctor", "--config", path}, p, home, noAccount); err != nil {
		t.Fatal(err)
	}
	lingering = "no\n"
	if err = setupCommandWithAccountLookup([]string{"doctor", "--config", path}, p, home, noAccount); err == nil || !strings.Contains(err.Error(), "doctor found problems") {
		t.Fatal(err)
	}
	for _, name := range []string{"mount", "uv", "loginctl"} {
		if calls[name] != 2 {
			t.Fatalf("%s calls=%d", name, calls[name])
		}
	}
}

func TestDoctorCLIMissingInstall(t *testing.T) {
	err := setupCommandWithProbe([]string{"doctor"}, myce.MachineProbe{}, t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "no install found; run myce install first") {
		t.Fatalf("missing install guidance: %v", err)
	}
}

func TestSetupCLIRejectsMissingOrUnknownAction(t *testing.T) {
	for _, args := range [][]string{nil, {"unknown"}} {
		if err := setupCommandWithProbe(args, myce.MachineProbe{}, t.TempDir()); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}

func TestInstallCLICPUWithoutGPU(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		ok   bool
	}{
		{name: "CPU auto detection", ok: true},
		{name: "CPU no fake budget", args: []string{"--allow-deviceless"}, ok: true},
		{name: "CPU test budget", args: []string{"--allow-deviceless", "--fake-memory-gb", "2"}, ok: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			probe := myce.MachineProbe{OS: "linux", Arch: "amd64", Glob: func(string) ([]string, error) { return nil, nil }, Command: func(context.Context, string, ...string) ([]byte, error) { return nil, exec.ErrNotFound }}
			args := append([]string{"install", "worker", "--nas", home, "--dry-run", "--environment-cache-bytes", "1048576"}, tc.args...)
			err := setupCommandWithProbe(args, dryInstallProbe(t, home, probe), home)
			if (err == nil) != tc.ok {
				t.Fatal(err)
			}
			entries, _ := os.ReadDir(home)
			if len(entries) != 0 {
				t.Fatal("dry run wrote files")
			}
		})
	}
}

func TestInstallQueueDeploymentFlags(t *testing.T) {
	home := t.TempDir()
	policies := t.TempDir()
	for name, body := range map[string]string{
		"hosts.yaml":    "hosts:\n  fixture: {production_hold: true}\n",
		"projects.yaml": "fixture: {weight: 1}\n",
	} {
		if err := os.WriteFile(filepath.Join(policies, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	out, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stdout
	os.Stdout = out
	defer func() { os.Stdout = saved; out.Close() }()
	args := []string{"install", "queue", "--nas", home, "--dry-run", "--listen", "192.0.2.1:7331", "--db", home + "/db.sqlite", "--project-config", policies + "/projects.yaml", "--host-config", policies + "/hosts.yaml", "--log-retention", "24h", "--upload-spool-dir", home + "/uploads", "--upload-spool-bytes", "12345", "--restart-grace", "2m", "--production-infrastructure-retries", "4", "--production-loss-timeout", "6s", "--deadline-loss-timeout", "21s", "--experiment-loss-timeout", "61s", "--checkpoints", home + "/checkpoints", "--environment-file", home + "/fleet.env", "--private-devices=false", "--no-new-privileges=false", "--nice", "12", "--cpu-quota", "30%", "--memory-max", "600M", "--tasks-max", "70"}
	if err := setupCommandWithProbe(args, dryInstallProbe(t, home, myce.MachineProbe{OS: "linux", Arch: "amd64"}), home); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out.Name())
	for _, want := range []string{"--listen", "192.0.2.1:7331", "--db", home + "/db.sqlite", "--project-config", policies + "/projects.yaml", "--host-config", policies + "/hosts.yaml", "--log-retention", "24h0m0s", "--upload-spool-dir", home + "/uploads", "--upload-spool-bytes", "12345", "--restart-grace", "2m0s", "--production-infrastructure-retries", "4", "--production-loss-timeout", "6s", "--deadline-loss-timeout", "21s", "--experiment-loss-timeout", "1m1s", "--checkpoints", home + "/checkpoints", "EnvironmentFile=", home + "/fleet.env", "PrivateDevices=no", "NoNewPrivileges=no", "Nice=12", "CPUQuota=30%", "MemoryMax=600M", "TasksMax=70"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("missing %q in dry-run unit", want)
		}
	}
	entries, _ := os.ReadDir(home)
	if len(entries) != 0 {
		t.Fatal("dry run wrote files")
	}
}

func TestInstallWorkerDeploymentFlags(t *testing.T) {
	home := t.TempDir()
	out, _ := os.CreateTemp(t.TempDir(), "stdout")
	saved := os.Stdout
	os.Stdout = out
	defer func() { os.Stdout = saved; out.Close() }()
	args := []string{"host", "install", "worker", "--nas", home, "--dry-run", "--name", "fixture-gpu1", "--host-id", "fixture-host", "--device", "1", "--gpu", "xpu", "--reserve-memory-gb", "2", "--reserve-host-memory-gb", "4", "--memory-swap-max-bytes", "0", "--state-dir", home + "/spool", "--checkpoint-root", home + "/cp", "--model-root", home + "/models", "--environment-root", home + "/envs", "--model-cache", home + "/mc", "--model-cache-bytes", "1111", "--environment-cache", home + "/ec", "--environment-cache-bytes", "2222", "--heartbeat", "2s", "--log-retention", "24h", "--require-mounted-nas=false"}
	args = append(args, "--queue", "http://queue.example:7331", "--model-listen", ":7332", "--model-advertise", "http://localhost:7332")
	probe := integratedPCIFixture(myce.MachineProbe{OS: "linux", Arch: "amd64",
		CommandEnv: func(_ context.Context, _ map[string]string, name string, _ ...string) ([]byte, error) {
			if name == "python3" {
				return []byte(`[{"identity":"xpu-zero","fingerprint":"driver","pci_address":"0000:01:00.0"},{"identity":"xpu-one","fingerprint":"driver","pci_address":"0000:02:00.0","memory_bytes":17179869184}]`), nil
			}
			return nil, exec.ErrNotFound
		},
	})
	probe.Glob = func(pattern string) ([]string, error) {
		if strings.HasSuffix(pattern, "/class") {
			return []string{"/sys/bus/pci/devices/0000:01:00.0/class", "/sys/bus/pci/devices/0000:02:00.0/class"}, nil
		}
		return nil, nil
	}
	probe.ReadFile = func(path string) ([]byte, error) {
		switch filepath.Base(path) {
		case "class":
			return []byte("0x030000"), nil
		case "vendor":
			return []byte("0x8086"), nil
		case "current_link_width":
			return []byte("8"), nil
		}
		return nil, os.ErrNotExist
	}
	if err := setupCommandWithProbe(args, dryInstallProbe(t, home, probe), home); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out.Name())
	for _, want := range []string{
		`"--model-listen" ":7332"`,
		`"--model-advertise" "http://localhost:7332"`,
		"Warning: --model-advertise is loopback but the queue URL is not.",
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("dry run missing %q", want)
		}
	}
	for _, want := range []string{"fixture-gpu1", "--host-id", `"fixture-host"`, "myce-worker.service", "--device", `"1"`, "--gpu", `"xpu"`, "GPU owner reserve: 2 GiB; host RAM owner reserve: 4 GiB", "--memory-swap-max-bytes", "--state-dir", home + "/spool", "--checkpoint-root", home + "/cp", "--model-root", home + "/models", "--environment-root", home + "/envs", "--model-cache", home + "/mc", "--model-cache-bytes", "1111", "--environment-cache", home + "/ec", "--environment-cache-bytes", "2222", "--heartbeat", "2s", "--log-retention", "24h0m0s"} {
		if !strings.Contains(string(b), want) {
			t.Errorf("missing %q", want)
		}
	}
}

func TestInstallWorkerModelProxyReinstall(t *testing.T) {
	c, probe := savedInstallFixture(t, "worker")
	base := []string{"install", "worker", "--config", c.Config}
	const listen = ":7332"
	const advertise = "http://worker.example:7332"
	for _, step := range []struct {
		name                      string
		args                      []string
		wantListen, wantAdvertise string
	}{
		{name: "old config"},
		{name: "configure", args: []string{"--model-listen", listen, "--model-advertise", advertise}, wantListen: listen, wantAdvertise: advertise},
		{name: "preserve", wantListen: listen, wantAdvertise: advertise},
		{name: "reset", args: []string{"--model-listen=", "--model-advertise="}},
	} {
		t.Run(step.name, func(t *testing.T) {
			if err := setupCommandWithProbe(append(slices.Clone(base), step.args...), probe, c.NAS); err != nil {
				t.Fatal(err)
			}
			saved, err := myce.ReadServiceConfig(c.Config)
			if err != nil || saved.ModelListen != step.wantListen || saved.ModelAdvertise != step.wantAdvertise {
				t.Fatal("saved proxy addresses differ from install settings", err)
			}
			for flag, want := range map[string]string{"--model-listen": step.wantListen, "--model-advertise": step.wantAdvertise} {
				args := saved.Args()
				i := slices.Index(args, flag)
				if want == "" && i != -1 || want != "" && (i < 0 || args[i+1] != want) {
					t.Errorf("service arguments did not preserve %s", flag)
				}
			}
			if step.name == "configure" {
				before, err := os.ReadFile(c.Config)
				if err != nil {
					t.Fatal(err)
				}
				preview := dryInstallProbe(t, c.NAS, probe)
				readonly := preview.Command
				preview.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
					if name == "systemctl" && len(args) == 3 && args[0] == "--user" && args[1] == "show" {
						return probe.Command(ctx, name, args...)
					}
					return readonly(ctx, name, args...)
				}
				output := captureJoiningOutput(t, func() error {
					return setupCommandWithProbe(append(slices.Clone(base), "--dry-run"), preview, c.NAS)
				})
				for _, want := range []string{"--model-listen " + listen, "--model-advertise " + advertise} {
					if !strings.Contains(output, want) {
						t.Errorf("reinstall preview missing %q", want)
					}
				}
				after, err := os.ReadFile(c.Config)
				if err != nil || string(after) != string(before) {
					t.Fatal("reinstall preview changed saved config", err)
				}
			}
		})
	}
}

func TestInstallWorkerModelProxyValidation(t *testing.T) {
	for _, tc := range []struct {
		name, flag, value, wantError string
	}{
		{"relative URL", "--model-advertise", "/models", "absolute HTTP or HTTPS URL"},
		{"non-HTTP URL", "--model-advertise", "ftp://worker.example", "absolute HTTP or HTTPS URL"},
		{"missing URL host", "--model-advertise", "http://:7332", "absolute HTTP or HTTPS URL"},
		{"bad URL port", "--model-advertise", "http://worker.example:65536", "valid TCP port"},
		{"missing listen port", "--model-listen", "worker.example", "host:port"},
		{"bad listen host", "--model-listen", "worker/example:7332", "invalid listen host"},
		{"bad listen port", "--model-listen", ":65536", "numeric TCP port"},
		{"queue port", "--model-listen", ":07443", "different port from the queue"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			args := []string{"install", "worker", "--nas", home, "--gpu", "fake", "--fake-memory-gb", "4", "--dry-run", "--queue", "https://queue.example:7443", tc.flag, tc.value}
			err := setupCommandWithProbe(args, myce.MachineProbe{OS: "linux", Arch: "amd64"}, home)
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("want %q, got %v", tc.wantError, err)
			}
		})
	}
}

func TestRequireMemoryCeilingsExitPreventsRestart(t *testing.T) {
	if got := exitCode(fmt.Errorf("startup refused: %w", myce.ErrMemoryCeilingsRequired)); got != 78 {
		t.Fatal("wrong startup exit", got)
	}
}

// A subprocess exercises the installed service entry point without an OS service manager.
func TestInstalledQueueServiceProcess(t *testing.T) {
	if path := os.Getenv("MYCE_TEST_INSTALLED_SERVICE"); path != "" {
		if err := serviceCommand([]string{"--config", path}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInstallQueueStartsAndReportsLocally(t *testing.T) {
	home := t.TempDir()
	// A short path also fits Darwin's smaller sockaddr_un limit.
	notifyDir, err := os.MkdirTemp("/tmp", "myce-ready-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(notifyDir)
	notifyPath := filepath.Join(notifyDir, "notify")
	notify, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: notifyPath, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	defer notify.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := ln.Addr().String()
	ln.Close()
	c, err := myce.PlanInstall("queue", home, "", home, "http://"+address, "queue", myce.Detection{OS: "linux", Arch: "amd64"})
	if err != nil {
		t.Fatal(err)
	}
	c.Listen = address
	c.EnvironmentFile = filepath.Join(home, "fleet.env")
	os.WriteFile(c.EnvironmentFile, []byte("MYCE_TOKEN=private-test-only\nMYCE_QUEUE=http://"+address+"\n"), 0600)
	hook := filepath.Join(home, "check-notify-env")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ntest \"$1\" = --check && test -z \"${NOTIFY_SOCKET+x}\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	var child *exec.Cmd
	runner := func(_ context.Context, n string, a ...string) ([]byte, error) {
		if strings.Join(a, " ") == "--user enable --now myce-queue.service" {
			child = exec.Command(c.Binary, "-test.run=^TestInstalledQueueServiceProcess$")
			child.Env = append(os.Environ(), "MYCE_TEST_INSTALLED_SERVICE="+c.Config, "INVOCATION_ID=", "NOTIFY_SOCKET="+notifyPath, "MYCE_HEALTH_NOTIFY="+hook)
			return nil, child.Start()
		}
		return nil, nil
	}
	client := myce.Client{URL: "http://" + address, Token: "private-test-only"}
	var joiningBind string
	for start := 0; start < 2; start++ {
		if err = myce.Install(context.Background(), c, os.Args[0], "", runner); err != nil {
			t.Fatal(err)
		}
		func() {
			defer func() {
				child.Process.Signal(syscall.SIGTERM)
				if err := child.Wait(); err != nil {
					t.Error("queue shutdown", err)
				}
			}()
			if err := notify.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			message := make([]byte, 128)
			n, _, err := notify.ReadFromUnix(message)
			if err != nil || string(message[:n]) != "READY=1" {
				t.Fatalf("queue readiness: %q %v", message[:n], err)
			}
			var snapshot myce.Snapshot
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			err = client.WithoutRetries().Call(ctx, "GET", "/api/status", nil, &snapshot)
			cancel()
			if err != nil {
				t.Fatal("queue signaled ready before serving the API", err)
			}
			c, err = myce.ReadServiceConfig(c.Config)
			if err != nil || c.DiscoveryListen == "" {
				t.Fatal("queue did not save its joining bind", err)
			}
			if start == 0 {
				joiningBind = c.DiscoveryListen
			} else if c.DiscoveryListen != joiningBind {
				t.Fatal("queue reinstall/restart changed its joining port")
			}
			identity, err := myce.LoadJoiningIdentity(c.DB + ".joining")
			if err != nil {
				t.Fatal(err)
			}
			invitation := myce.Invitation{Version: 1, Token: "private-test-only", Fingerprint: identity.Fingerprint()}
			joined, err := myce.ResolveJoining(context.Background(), invitation, "https://"+joiningBind, nil)
			if err != nil {
				t.Fatal("saved HTTPS joining address failed after startup", err)
			}
			joined.HTTP.CloseIdleConnections()
		}()
	}
}

func TestInstallWorkerUnifiedReserve(t *testing.T) {
	home := t.TempDir()
	out, _ := os.CreateTemp(t.TempDir(), "stdout")
	saved := os.Stdout
	os.Stdout = out
	defer func() { os.Stdout = saved; out.Close() }()
	probe := myce.MachineProbe{OS: "linux", Arch: "arm64", Command: func(_ context.Context, n string, args ...string) ([]byte, error) {
		if n == "nvidia-smi" && strings.Contains(strings.Join(args, " "), "uuid,driver_version") {
			return []byte("GPU-test, driver"), nil
		}
		return []byte("NVIDIA GB10, [N/A]"), nil
	}}
	probe = cudaPCIFixture(probe, true)
	probe = dryInstallProbe(t, home, probe)
	base := []string{"install", "worker", "--nas", home, "--dry-run", "--environment-cache-bytes", "1048576"}
	for _, command := range [][]string{base, append([]string{"host"}, base...)} {
		args := append(append([]string(nil), command...), "--reserve-memory-gb=0")
		if err := setupCommandWithProbe(args, probe, home); !errors.Is(err, myce.ErrUnifiedMemoryReserve) {
			t.Fatalf("%v: wanted a pointer to the host reserve, got %v", command[:2], err)
		}
	}
	args := append([]string{"host"}, base...)
	if err := setupCommandWithProbe(append(args, "--reserve-host-memory-gb=4"), probe, home); err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile(out.Name())
	if strings.Count(string(b), "Unified memory owner reserve: 4 GiB") != 1 ||
		strings.Contains(string(b), "GPU owner reserve") || strings.Contains(string(b), "reserve_memory_gb") {
		t.Fatalf("preview did not show one reserve: %s", b)
	}
}

func TestInstallCLILingerMessage(t *testing.T) {
	for _, state := range []string{"yes\n", "no\n", "unknown\n"} {
		t.Run(strings.TrimSpace(state), func(t *testing.T) {
			out, err := os.CreateTemp(t.TempDir(), "stdout")
			if err != nil {
				t.Fatal(err)
			}
			saved := os.Stdout
			os.Stdout = out
			defer func() { os.Stdout = saved; out.Close() }()
			calls := 0
			home := t.TempDir()
			p := myce.MachineProbe{OS: "linux", Arch: "arm64", Command: func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name == "systemctl" && len(args) > 1 && args[0] == "--user" && (args[1] == "show" || args[1] == "is-active") {
					return nil, nil
				}
				if name == "cat" && len(args) == 1 && args[0] == "/proc/mounts" {
					return []byte("fixture " + home + " nfs rw 0 0\n"), nil
				}
				if name != "loginctl" || strings.Join(args, " ") != fmt.Sprintf("show-user %d --property=Linger --value", os.Getuid()) {
					t.Fatalf("unexpected command %s %v", name, args)
				}
				calls++
				return []byte(state), nil
			}}
			if err := setupCommandWithProbe([]string{"install", "queue", "--nas", home, "--dry-run"}, p, home); err != nil {
				t.Fatal(err)
			}
			b, _ := os.ReadFile(out.Name())
			if calls != 1 || strings.Contains(string(b), "must run loginctl enable-linger") != (state == "no\n") {
				t.Fatalf("incorrect linger advice: calls=%d %s", calls, b)
			}
			if state == "unknown\n" && !strings.Contains(string(b), "cannot inspect user lingering") {
				t.Fatal("unknown state hidden")
			}
		})
	}
}

func TestInstallQueueLocalDisableReceiptsFlags(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "test-only-token")
	for _, tc := range []struct {
		name    string
		flags   []string
		wantErr bool
	}{
		{"default", nil, false},
		{"missing-host", []string{"--local-disable-receipts", "host-state"}, true},
		{"missing-directory", []string{"--local-disable-receipts", "--host-id", "local-host"}, true},
		{"explicit", []string{"--local-disable-receipts", "--host-id", "local-host", "host-state"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			args := append([]string{"install", "queue", "--nas", home, "--dry-run"}, tc.flags...)
			err := setupCommandWithProbe(args, dryInstallProbe(t, home, myce.MachineProbe{OS: "linux", Arch: "arm64"}), home)
			if (err != nil) != tc.wantErr {
				t.Fatalf("flags: %v", err)
			}
			entries, err := os.ReadDir(home)
			if err != nil || len(entries) != 0 {
				t.Fatal("dry run wrote files", err)
			}
		})
	}
}

func TestQueueLocalDisableReceiptsOptionRemoved(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "test-only-token")
	for _, flags := range [][]string{
		{"--local-disable-receipts"},
		{"--local-disable-receipts", "--host-id", "local-host"},
		{"--local-disable-receipts", "host-state"},
	} {
		err := runWithProbe(append([]string{"queue"}, flags...), myce.MachineProbe{OS: "linux", Arch: "arm64"})
		if err == nil || !strings.Contains(err.Error(), "flag provided but not defined: -local-disable-receipts") {
			t.Fatal("removed delivery-mode flag accepted", err)
		}
	}
}

func TestLegacyReceiptInstalledServiceRejected(t *testing.T) {
	for _, configFlag := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "config.json")
		data, err := json.Marshal(myce.ServiceConfig{Role: "queue", LocalDisableReceipts: configFlag})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		args := []string{"--config", path}
		if !configFlag {
			args = append(args, "--", "queue", "--local-disable-receipts")
		}
		if err = serviceCommand(args); err == nil || !strings.Contains(err.Error(), "reinstall") {
			t.Fatal("installed legacy flag did not explain recovery", err)
		}
	}
}

func TestInstallWithoutPasswdEntry(t *testing.T) {
	for _, role := range []string{"queue", "worker"} {
		t.Run(role, func(t *testing.T) {
			home := t.TempDir()
			calls := 0
			lookup := func(string) (myce.WorkerAccount, error) {
				calls++
				if role != "worker" {
					t.Fatal("queue looked up worker account")
				}
				return myce.WorkerAccount{Name: "discard-on-error", Home: home}, myce.ErrHostIdentity
			}
			args := []string{"install", role, "--nas", home, "--dry-run"}
			if role == "worker" {
				args = append(args, "--gpu", "fake", "--fake-memory-gb", "2", "--environment-cache-bytes", "1048576")
			}
			captureJoiningOutput(t, func() error {
				return setupCommandWithAccountLookup(args, dryInstallProbe(t, home, myce.MachineProbe{OS: "linux", Arch: "amd64"}), home, lookup)
			})
			if (role == "worker" && calls != 1) || (role == "queue" && calls != 0) {
				t.Fatal(calls)
			}
		})
	}
}

func TestUninstallWithoutPasswdEntry(t *testing.T) {
	home := t.TempDir()
	config := filepath.Join(home, "config.json")
	b, err := json.Marshal(myce.ServiceConfig{Role: "queue", Config: config, Service: filepath.Join(home, "myce-queue.service"), Detection: myce.Detection{OS: "linux"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(config, b, 0600); err != nil {
		t.Fatal(err)
	}
	if err = setupCommandWithAccountLookup([]string{"uninstall", "--config", config, "--dry-run"}, myce.MachineProbe{}, home, func(string) (myce.WorkerAccount, error) {
		t.Fatal("uninstall looked up worker account")
		return myce.WorkerAccount{}, myce.ErrHostIdentity
	}); err != nil {
		t.Fatal(err)
	}
}

// A queue service installed with a shared authority runs as a member on both
// service managers. The DSN carries no password and the file is never read.
func TestInstallQueueSharedAuthorityDryRun(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "test-only-token")
	for _, goos := range []string{"linux", "darwin"} {
		t.Run(goos, func(t *testing.T) {
			home := t.TempDir()
			secrets := t.TempDir()
			password := filepath.Join(secrets, "authority-password")
			if err := os.WriteFile(password, []byte("canary-password-never-printed\n"), 0600); err != nil {
				t.Fatal(err)
			}
			// The shared store lives on the NAS, outside the member's own state.
			store := filepath.Join(home, "mycelium", "queue-files")
			const dsn = "host=192.0.2.10 port=5432 dbname=myce user=myce"
			dryRun := func(args []string) string {
				t.Helper()
				out, err := os.CreateTemp(t.TempDir(), "stdout")
				if err != nil {
					t.Fatal(err)
				}
				saved := os.Stdout
				os.Stdout = out
				err = setupCommandWithProbe(args, dryInstallProbe(t, home, myce.MachineProbe{OS: goos, Arch: "arm64"}), home)
				os.Stdout = saved
				out.Close()
				if err != nil {
					t.Fatal(err)
				}
				b, _ := os.ReadFile(out.Name())
				return string(b)
			}
			plain := []string{"install", "queue", "--nas", home, "--dry-run", "--listen", "0.0.0.0:7331", "--queue", "http://192.0.2.11:7331"}
			if text := dryRun(plain); strings.Contains(text, "--file-store ") || strings.Contains(text, "--shared-authority") {
				t.Fatalf("single-queue dry run rendered shared-member settings:\n%s", text)
			}
			args := append(slices.Clone(plain), "--file-store", store, "--shared-authority", dsn, "--shared-authority-password-file", password)
			text := dryRun(args)
			wantUnit := `"--file-store" "` + store + `"`
			if goos == "darwin" {
				// launchd runs `myce service --config`, which renders the same command.
				wantUnit = "<string>service</string><string>--config</string>"
			} else if !strings.Contains(text, `"--shared-authority" "`+dsn+`" "--shared-authority-password-file" "`+password+`"`) {
				t.Errorf("unit omitted the shared authority:\n%s", text)
			}
			for _, want := range []string{"Command: myce queue --listen 0.0.0.0:7331", "--queue http://192.0.2.11:7331", "--file-store " + store + " ", "--shared-authority " + dsn + " --shared-authority-password-file " + password, wantUnit} {
				if !strings.Contains(text, want) {
					t.Errorf("missing %q in dry run:\n%s", want, text)
				}
			}
			if strings.Contains(text, "canary-password-never-printed") {
				t.Fatal("dry run printed the password")
			}
			if entries, _ := os.ReadDir(home); len(entries) != 0 {
				t.Fatal("dry run wrote files")
			}
			inline := append(slices.Clone(args[:len(args)-4]), "--shared-authority", dsn+" password=inline")
			if err := setupCommandWithProbe(inline, dryInstallProbe(t, home, myce.MachineProbe{OS: goos, Arch: "arm64"}), home); err == nil {
				t.Fatal("install accepted a password in the authority settings")
			}
			// Like every install path, a relative value is saved absolute.
			cwd, _ := os.Getwd()
			if text := dryRun(append(slices.Clone(plain), "--file-store", "queue-files")); !strings.Contains(text, "--file-store "+filepath.Join(cwd, "queue-files")+" ") {
				t.Fatalf("relative file store was not made absolute:\n%s", text)
			}
		})
	}
}
