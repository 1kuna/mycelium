package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"

	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestInstallWorkerRepairsJoiningAddressWithSavedPin(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		mismatch, configUpdated bool
	}{{name: "new address"}, {name: "config already updated", configUpdated: true}, {name: "pin mismatch", mismatch: true}} {
		t.Run(tc.name, func(t *testing.T) {
			c, probe := savedInstallFixture(t, "worker")
			c.AllowDeviceless, c.Enrollment = true, false
			c.Queue = "https://old-queue.invalid:7443"
			c.JoiningFile = filepath.Join(filepath.Dir(c.Config), "joining.json")
			identity, err := myce.LoadJoiningIdentity(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			invitation := myce.Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: "synthetic-install-fixture", Address: c.Queue}
			if err := myce.WriteInvitation(c.JoiningFile, invitation); err != nil {
				t.Fatal(err)
			}
			data, _ := json.Marshal(c)
			if err := os.WriteFile(c.Config, data, 0600); err != nil {
				t.Fatal(err)
			}
			if tc.mismatch {
				identity, err = myce.LoadJoiningIdentity(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server, _, err := myce.ServeJoining(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.mismatch {
					t.Error("sent a request to a queue with the wrong pin")
				}
				if r.URL.Path != "/api/ping" || r.Header.Get("Authorization") != "Bearer synthetic-install-fixture" {
					w.WriteHeader(http.StatusUnauthorized)
				}
			}), identity)
			if err != nil {
				listener.Close()
				t.Fatal(err)
			}
			defer server.Close()
			address := "https://" + listener.Addr().String()
			if tc.configUpdated {
				c.Queue = address
				data, _ := json.Marshal(c)
				if err := os.WriteFile(c.Config, data, 0600); err != nil {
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
			err = setupCommandWithProbe([]string{"install", "worker", "--config", c.Config, "--queue", address}, probe, c.NAS)
			if tc.mismatch {
				if err == nil || !strings.Contains(err.Error(), "saved certificate pin") || !strings.Contains(err.Error(), "identity does not match") {
					t.Fatal("pin mismatch was not clearly refused", err)
				}
				for path, want := range before {
					got, err := os.ReadFile(path)
					if err != nil || !bytes.Equal(got, want) {
						t.Fatal("refused pin mismatch changed installed files", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			saved, err := myce.ReadServiceConfig(c.Config)
			if err != nil || saved.Queue != address {
				t.Fatal("worker config did not save the new address", err)
			}
			got, err := myce.ReadInvitation(saved.JoiningFile)
			invitation.Address = address
			if err != nil || got != invitation {
				t.Fatal("joining address repair changed the pin/authority or lost the address", err)
			}
		})
	}
}

func TestInstallEnrolledWorkerWithoutNAS(t *testing.T) {
	for _, layout := range []string{"saved mount", "legacy mount", "no NAS configured"} {
		t.Run(layout, func(t *testing.T) {
			home := currentTestStateRoot(t)
			nas := filepath.Join(home, "unmounted-nas")
			c, err := myce.PlanInstall("worker", home, "", nas, "https://old-queue.invalid:7443", "fixture-worker",
				myce.Detection{OS: "darwin", Arch: "arm64", Platform: "metal", MemoryMode: "unified", MemoryGB: 16, ReserveGB: 4})
			if err != nil {
				t.Fatal(err)
			}
			c.HostID = "fixture-host"
			c.Enrollment = true
			c.RequireMountedNAS = layout == "saved mount"
			if layout == "no NAS configured" {
				c.NAS, c.Checkpoints, c.ModelRoot, c.EnvironmentRoot = "", "", "", ""
			}
			c.JoiningFile = filepath.Join(filepath.Dir(c.Config), "joining.json")
			identity, err := myce.LoadJoiningIdentity(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			invitation := myce.Invitation{Version: 1, Fingerprint: identity.Fingerprint(), Token: "synthetic-install-fixture", Address: c.Queue}
			config, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			credential := []byte("synthetic installed credential")
			incumbent := []byte{0xfe, 0xed, 0xfa, 0xcf}
			for path, data := range map[string][]byte{
				c.Config: config, c.Credentials: credential, c.Binary: incumbent, c.Service: []byte(c.ServiceText()),
			} {
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := myce.WriteInvitation(c.JoiningFile, invitation); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			server, _, err := myce.ServeJoining(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/ping" || r.Header.Get("Authorization") != "Bearer synthetic-install-fixture" {
					w.WriteHeader(http.StatusUnauthorized)
				}
			}), identity)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			address := "https://" + listener.Addr().String()

			loaded, activations, serviceProbes := true, 0, 0
			var refuseSignature bool
			probe := myce.MachineProbe{OS: "darwin", Arch: "arm64"}
			probe.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
				switch name {
				case "/usr/sbin/system_profiler":
					return []byte("Metal: Supported"), nil
				case "myce:mounts-nowait":
					return nil, nil
				case "codesign":
					switch args[0] {
					case "--verify":
						if refuseSignature {
							return nil, installFixtureExit(1)
						}
						return nil, nil
					case "-dv":
						return []byte("Identifier=io.github.1kuna.mycelium\nAuthority=Developer ID Application: Fixture\n(runtime)"), nil
					case "-dr":
						return []byte(`designated => identifier "io.github.1kuna.mycelium" and anchor apple generic`), nil
					}
				case "launchctl":
					switch args[0] {
					case "print":
						if strings.Count(args[1], "/") == 1 {
							return nil, nil // GUI domain, as distinct from its worker.
						}
						if !loaded || strings.HasSuffix(args[1], "keepawake") {
							return nil, installFixtureExit(113)
						}
						return []byte("state = running\npid = 42\n"), nil
					case "bootout":
						if !strings.Contains(args[1], "local.mycelium.preflight.") {
							loaded = false
						}
						return nil, nil
					case "bootstrap":
						if filepath.Base(args[2]) == "probe.plist" {
							serviceProbes++
							dir := filepath.Dir(args[2])
							config, err := myce.ReadServiceConfig(filepath.Join(filepath.Dir(dir), "config.json"))
							if err != nil {
								return nil, err
							}
							hardware, err := myce.PreflightHardware(ctx, config, probe)
							if err != nil {
								return nil, err
							}
							result, err := json.Marshal(hardware)
							if err != nil {
								return nil, err
							}
							return nil, os.WriteFile(filepath.Join(dir, "result.json"), result, 0600)
						}
						loaded = true
						activations++
						return nil, nil
					}
				}
				return nil, fmt.Errorf("unexpected fixture command %s %v", name, args)
			}

			base := []string{"install", "worker", "--config", c.Config}
			if layout == "legacy mount" {
				base = append(base, "--require-mounted-nas=false")
			}
			for _, mode := range []string{"preview", "apply"} {
				signatureArgs := append(append([]string(nil), base...), "--queue", address)
				args := append(append([]string(nil), base...), "--nas", filepath.Join(home, "different-unmounted-nas"))
				if mode == "preview" {
					signatureArgs = append(signatureArgs, "--dry-run")
					args = append(args, "--dry-run")
				}
				refuseSignature = true
				err := setupCommandWithProbe(signatureArgs, probe, home)
				refuseSignature = false
				if err == nil || !strings.Contains(err.Error(), "Mac update would change privacy identity") {
					t.Fatalf("%s did not enforce the saved signing identity: %v", mode, err)
				}
				var refusal *myce.PreflightError
				if err := setupCommandWithProbe(args, probe, home); !errors.As(err, &refusal) || refusal.Code != "nas_not_mounted" {
					t.Fatalf("%s accepted a changed unmounted NAS: %v", mode, err)
				}
			}
			if activations != 0 || serviceProbes != 0 {
				t.Fatal("refused install changed service state")
			}
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			candidateHash, err := myce.FileSHA256(executable)
			if err != nil {
				t.Fatal(err)
			}
			for _, step := range []struct {
				name, queue string
				reserve     float64
				args        []string
			}{
				{name: "upgrade", queue: c.Queue, reserve: 4},
				{name: "repair", queue: address, reserve: 4, args: []string{"--queue", address}},
				{name: "reserve", queue: address, reserve: 0, args: []string{"--reserve-host-memory-gb", "0"}},
			} {
				args := append(append([]string(nil), base...), step.args...)
				if step.name == "reserve" {
					args = append([]string{"host"}, args...)
				}
				beforeActivations, beforeProbes := activations, serviceProbes
				if err := setupCommandWithProbe(append(args, "--dry-run"), probe, home); err != nil {
					t.Fatalf("%s preview: %v", step.name, err)
				}
				if activations != beforeActivations || serviceProbes != beforeProbes {
					t.Fatalf("%s preview changed service state", step.name)
				}
				if err := setupCommandWithProbe(args, probe, home); err != nil {
					t.Fatalf("%s: %v", step.name, err)
				}
				saved, err := myce.ReadServiceConfig(c.Config)
				if err != nil {
					t.Fatal(err)
				}
				if err := myce.ValidateInstallIdentity(c, saved); err != nil || saved.Name != c.Name ||
					!saved.Enrollment || saved.JoiningFile != c.JoiningFile || saved.Queue != step.queue || saved.NAS != c.NAS ||
					saved.Checkpoints != c.Checkpoints || saved.ModelRoot != c.ModelRoot || saved.EnvironmentRoot != c.EnvironmentRoot ||
					saved.RequireMountedNAS != c.RequireMountedNAS {
					t.Fatalf("%s changed worker identity or saved storage, or lost the new address: %v", step.name, err)
				}
				if saved.Detection.ReserveGB != 0 || saved.ReserveHostMemoryGB != step.reserve {
					t.Fatalf("%s: device reserve %g, host reserve %g, want 0 and %g", step.name, saved.Detection.ReserveGB, saved.ReserveHostMemoryGB, step.reserve)
				}
				if len(saved.MachineDevices) != 1 || saved.MachineDevices[0].Detection.ReserveGB != 0 {
					t.Fatalf("%s did not clear the selected Metal device's reserve", step.name)
				}
				if data, err := os.ReadFile(c.Config); err != nil || bytes.Contains(data, []byte(`"reserve_memory_gb"`)) {
					t.Fatalf("%s persisted a second reserve or could not read the saved config: %v", step.name, err)
				}
				got, err := myce.ReadInvitation(saved.JoiningFile)
				invitation.Address = step.queue
				if err != nil || got != invitation {
					t.Fatalf("%s changed joining authority or lost its address: %v", step.name, err)
				}
				if data, err := os.ReadFile(c.Credentials); err != nil || !bytes.Equal(data, credential) {
					t.Fatalf("%s changed the installed credential: %v", step.name, err)
				}
				if installedHash, err := myce.FileSHA256(c.Binary); err != nil || installedHash != candidateHash {
					t.Fatalf("%s did not publish the candidate binary: %v", step.name, err)
				}
			}
			if activations != 3 {
				t.Fatalf("activated %d times, want 3", activations)
			}
			if _, err := os.Stat(nas); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("install touched the unmounted NAS path: %v", err)
			}
		})
	}
}

func savedInstallFixture(t *testing.T, roles ...string) (myce.ServiceConfig, myce.MachineProbe) {
	t.Helper()
	home := currentTestStateRoot(t)
	role := "queue"
	if len(roles) > 0 {
		role = roles[0]
	}
	c, err := myce.PlanInstall(role, home, filepath.Join(home, "custom"), home, "http://queue.invalid", "fixture", myce.Detection{OS: "linux", Arch: "amd64", Platform: "fake", MemoryMode: "fixed", MemoryGB: 3, ReserveGB: 1, GPU: "fixture inventory"})
	if err != nil {
		t.Fatal(err)
	}
	// Set every persistent field, including fields without a CLI option, away
	// from its default. Invocation-only fields have no saved value to preserve.
	v := reflect.ValueOf(&c).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		field := v.Type().Field(i)
		if field.Tag.Get("json") == "-" {
			continue
		}
		name := field.Name
		switch name {
		case "Version", "LocalDisableReceipts", "PrivateDevices", "RequireMemoryCeilings", "Detection", "Role", "Config", "Binary", "Credentials", "State", "Service", "HostID", "Name", "Queue", "NAS":
			continue
		}
		switch f.Kind() {
		case reflect.String:
			switch name {
			case "DiscoveryListen":
				f.SetString("127.0.0.1:7443")
			case "ModelListen", "ModelAdvertise":
				// Leave these absent to exercise an older saved config.
				continue
			case "Slice":
				f.SetString("mycetest0123456789abcdef0123456789abcdef.slice")
			case "CPUQuota":
				f.SetString("37%")
			case "MemoryMax":
				f.SetString("700M")
			case "TasksMax":
				f.SetString("73")
			case "Path":
				f.SetString("/fixture/bin:/usr/bin")
			default:
				f.SetString(filepath.Join(home, "custom-"+name))
			}
		case reflect.Bool:
			f.SetBool(!f.Bool())
		case reflect.Int:
			f.SetInt(7)
		case reflect.Int64:
			if f.Type() == reflect.TypeOf(time.Duration(0)) {
				f.SetInt(int64(17 * time.Second))
			} else {
				f.SetInt(23456)
			}
		case reflect.Float64:
			f.SetFloat(3)
		}
	}
	c.HostID = "fixture-host"
	// Chassis declarations are exclusive; preserve both true and false policy
	// values without constructing an invalid laptop+desktop fixture.
	c.Desktop = false
	if role == "worker" {
		c.RequireMemoryCeilings = true

		c.WorkerUser = "fixture-worker"
		c.WorkerHome = home
		c.Device = "selected-device"
	}
	c.RequireMountedNAS = false
	c.EnvironmentFile = "" // synthetic credential file; no real fleet file is read
	c.JoiningFile = ""
	// Saved catalog and policy references must point to files the new binary can decode.
	for path, body := range map[string]string{
		c.EnvironmentCatalog: "environments: {}\n",
		c.HostConfig:         "hosts:\n  fixture-host: {production_hold: true}\n",
		c.ProjectConfig:      "fixture: {weight: 1}\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}

	os.MkdirAll(filepath.Dir(c.Config), 0700)
	data, _ := json.Marshal(c)
	if err = os.WriteFile(c.Config, data, 0600); err != nil {
		t.Fatal(err)
	}
	data = []byte("MYCE_TOKEN=synthetic-install-fixture\nMYCE_QUEUE=" + c.Queue + "\n")
	os.WriteFile(c.Credentials, data, 0600)
	os.WriteFile(c.Binary, []byte("old binary"), 0700)
	os.MkdirAll(filepath.Dir(c.Service), 0700)
	os.WriteFile(c.Service, []byte(c.ServiceText()), 0600)
	return c, myce.MachineProbe{OS: "linux", Arch: "amd64", Command: func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && len(args) == 3 && args[1] == "show" {
			return []byte("FragmentPath=" + c.Service + "\nDropInPaths=\nActiveState=active\nSlice=" + c.Slice + "\nOOMScoreAdjust=0\nControlGroup=/user.slice/" + c.Slice + "/" + filepath.Base(c.Service) + "\n"), nil
		}
		return fakeSetupManager(ctx, name, args...)
	}}
}

func TestInstallPreservesEveryConfigField(t *testing.T) {
	for _, role := range []string{"queue", "worker"} {
		t.Run(role, func(t *testing.T) {
			c, p := savedInstallFixture(t, role)
			if role == "worker" {
				c.JoiningFile = filepath.Join(c.NAS, "private-invitation.json")
				invitation := myce.Invitation{Version: 1, Fingerprint: strings.Repeat("ab", 32), Token: "synthetic-install-fixture", Address: "https://queue.invalid"}
				if err := myce.WriteInvitation(c.JoiningFile, invitation); err != nil {
					t.Fatal(err)
				}
			} else {
				c.EnvironmentFile = filepath.Join(c.NAS, "private-environment-reference")
				// Installing an upgrade must preserve the reference without reading it.
			}
			c.Version = 0 // current pre-versioning configs are upgraded, not default-filled
			data, _ := json.Marshal(c)
			if err := os.WriteFile(c.Config, data, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("MYCE_QUEUE", "http://ambient.invalid")
			t.Setenv("PATH", "/usr/bin:/bin")
			if err := setupCommandWithProbe([]string{"install", role, "--config", c.Config}, p, filepath.Dir(c.NAS)); err != nil {
				t.Fatal(err)
			}
			got, err := myce.ReadServiceConfig(c.Config)
			if err != nil {
				t.Fatal(err)
			}
			c.Version = 1
			if !reflect.DeepEqual(c, got) {
				t.Fatal("omitted flags changed saved configuration")
			}
		})
	}
}

func TestInstallQueueFileStoreSettings(t *testing.T) {
	c, p := savedInstallFixture(t)
	// Exercise the real install command, then the saved-config upgrade path.
	for i, flags := range [][]string{
		{"--file-store-bytes=12", "--file-store-production-reserve=6"},
		nil,
		{"--file-store-production-reserve=0"},
		nil,
	} {
		args := append([]string{"install", "queue", "--config", c.Config}, flags...)
		if err := setupCommandWithProbe(args, p, c.NAS); err != nil {
			t.Fatal(err)
		}
		got, err := myce.ReadServiceConfig(c.Config)
		if err != nil {
			t.Fatal(err)
		}
		reserve := int64(6)
		if i >= 2 {
			reserve = 0
		}
		if got.FileStoreBytes != 12 || got.FileStoreProductionReserve != reserve {
			t.Fatalf("install %d lost file-store settings: capacity=%d reserve=%d", i, got.FileStoreBytes, got.FileStoreProductionReserve)
		}
		unit, err := os.ReadFile(c.Service)
		if err != nil {
			t.Fatal(err)
		}
		for _, pair := range []string{
			`"--file-store-bytes" "12"`,
			fmt.Sprintf(`"--file-store-production-reserve" "%d"`, reserve),
		} {
			if !strings.Contains(string(unit), pair) {
				t.Errorf("install %d service omitted %s", i, pair)
			}
		}
	}
}

func TestInstallQueueFileStoreWithExecStartOverride(t *testing.T) {
	c, p := savedInstallFixture(t)
	if !c.Enrollment {
		t.Fatal("fixture must exercise enrollment preflight")
	}
	path := filepath.Join(t.TempDir(), "override.conf")
	override := []byte("[Service]\nExecStart=\nExecStart=/fixture/myce queue --file-store-bytes 12 --file-store-production-reserve 6\n")
	if err := os.WriteFile(path, override, 0600); err != nil {
		t.Fatal(err)
	}
	before := map[string][]byte{}
	for _, path := range []string{c.Config, c.Service, c.Binary, c.Credentials, path} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		before[path] = data
	}
	original := p.Command
	p.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" {
			switch strings.Join(args, " ") {
			case "--user show myce-queue.service --property=DropInPaths --value":
				return []byte(path), nil
			}
			if len(args) > 1 && args[1] != "show" && args[1] != "is-active" {
				t.Fatalf("refused override reached manager mutation: %v", args)
			}
		}
		return original(ctx, name, args...)
	}
	args := []string{"install", "queue", "--config", c.Config, "--file-store-bytes=12", "--file-store-production-reserve=6"}
	if err := setupCommandWithProbe(args, p, c.NAS); !errors.Is(err, myce.ErrQueueExecStartOverride) {
		t.Fatalf("conflicting override was not refused: %v", err)
	}
	for path, want := range before {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
			t.Fatal("refused override changed installed files", err)
		}
	}
}

func TestInstallQueueOutputDeliveryRoot(t *testing.T) {
	c, p := savedInstallFixture(t)
	root := filepath.Join(t.TempDir(), "offline NAS 100%")
	base := []string{"install", "queue", "--config", c.Config}
	if err := setupCommandWithProbe(append(base, "--output-delivery-root", root), p, c.NAS); err != nil {
		t.Fatal(err)
	}
	checkSaved := func(want string) string {
		t.Helper()
		got, err := myce.ReadServiceConfig(c.Config)
		if err != nil || got.OutputDeliveryRoot != want {
			t.Fatalf("saved output-delivery root = %q, want %q: %v", got.OutputDeliveryRoot, want, err)
		}
		unit, err := os.ReadFile(c.Service)
		if err != nil {
			t.Fatal(err)
		}
		if want != "" {
			pair := fmt.Sprintf(`"--output-delivery-root" %q`, strings.ReplaceAll(want, "%", "%%"))
			if !strings.Contains(string(unit), pair) {
				t.Fatal("service omitted the quoted output-delivery root")
			}
		} else if strings.Contains(string(unit), "--output-delivery-root") {
			t.Fatal("service kept the cleared output-delivery root")
		}
		for _, line := range strings.Split(string(unit), "\n") {
			if strings.HasPrefix(line, "ExecStart=") {
				return line
			}
		}
		t.Fatal("no generated ExecStart")
		return ""
	}
	start := checkSaved(root)
	override := filepath.Join(t.TempDir(), "override.conf")
	if err := os.WriteFile(override, []byte("[Service]\nExecStart=\n"+start+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	withOverride := p
	withOverride.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && strings.Join(args, " ") == "--user show myce-queue.service --property=DropInPaths --value" {
			return []byte(override), nil
		}
		return p.Command(ctx, name, args...)
	}
	if err := setupCommandWithProbe(base, withOverride, c.NAS); err != nil {
		t.Fatal("upgrade with the generated ExecStart override:", err)
	}
	var refusal *myce.InstallExecStartOverrideError
	if err := setupCommandWithProbe(append(base, "--output-delivery-root="), withOverride, c.NAS); !errors.As(err, &refusal) || !reflect.DeepEqual(refusal.Flags, []string{"--output-delivery-root"}) {
		t.Fatal("override with the old root did not refuse clearing it:", err)
	}
	checkSaved(root)
	if err := setupCommandWithProbe(append(base, "--output-delivery-root="), p, c.NAS); err != nil {
		t.Fatal(err)
	}
	if err := setupCommandWithProbe(base, p, c.NAS); err != nil {
		t.Fatal(err)
	}
	checkSaved("")
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("installer should leave the unavailable destination alone: %v", err)
	}
}

func TestInstallExplicitQueueNASName(t *testing.T) {
	for _, role := range []string{"queue", "worker"} {
		for _, field := range []string{"queue", "nas", "name"} {
			t.Run(role+"/"+field, func(t *testing.T) {
				c, p := savedInstallFixture(t, role)
				want := c
				value := "changed-fixture"
				switch field {
				case "queue":
					value = "http://changed.invalid"
					want.Queue = value
				case "nas":
					value = t.TempDir()
					want.NAS = value
				case "name":
					want.Name = value
				}
				if err := setupCommandWithProbe([]string{"install", role, "--config", c.Config, "--" + field, value}, p, c.NAS); err != nil {
					t.Fatal(err)
				}
				got, err := myce.ReadServiceConfig(c.Config)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(want, got) {
					t.Fatalf("explicit --%s was ignored or changed unrelated saved fields", field)
				}
				if role == "queue" && field == "queue" {
					c = got
					args := []string{"install", "queue", "--config", c.Config, "--nice=0", "--restart-grace=0", "--production-infrastructure-retries=0", "--no-new-privileges=false"}
					if err := setupCommandWithProbe(args, p, c.NAS); err != nil {
						t.Fatal(err)
					}
					got, err := myce.ReadServiceConfig(c.Config)
					if err != nil {
						t.Fatal(err)
					}
					if got.Nice != 0 || got.RestartGrace != 0 || got.ProductionInfrastructureRetries != 0 || got.ReserveHostMemoryGB != c.ReserveHostMemoryGB || got.MemoryCeilingSlackGB != c.MemoryCeilingSlackGB || got.MemorySwapMaxBytes != c.MemorySwapMaxBytes || got.NoNewPrivileges {
						t.Fatal("explicit zero/false was ignored")
					}
					if got.DB != c.DB || got.Path != c.Path || got.ModelCache != c.ModelCache {
						t.Fatal("unrelated field changed")
					}
					if err := setupCommandWithProbe([]string{"install", "queue", "--config", c.Config}, p, c.NAS); err != nil {
						t.Fatal(err)
					}
					preserved, err := myce.ReadServiceConfig(c.Config)
					if err != nil || !reflect.DeepEqual(got, preserved) {
						t.Fatal("omitted flags reset saved zero/false values", err)
					}
				}
			})
		}
	}
}

func TestInstallWorkerExplicitOverlayAndIdentity(t *testing.T) {
	c, p := savedInstallFixture(t, "worker")
	checkpoint := filepath.Join(c.NAS, "new-checkpoints")
	args := []string{"host", "install", "worker", "--config", c.Config, "--reserve-memory-gb=0", "--checkpoint-root", checkpoint}
	if err := setupCommandWithProbe(args, p, c.NAS); err != nil {
		t.Fatal(err)
	}
	got, err := myce.ReadServiceConfig(c.Config)
	if err != nil {
		t.Fatal(err)
	}
	if got.Detection.MemoryGB != c.Detection.MemoryGB || got.Detection.ReserveGB != 0 || got.RequireMemoryCeilings != c.RequireMemoryCeilings || got.Checkpoints != checkpoint {
		t.Fatal("worker explicit overlay ignored")
	}
	for _, flag := range []string{"--state-dir", "--host-id", "--device"} {
		if err = setupCommandWithProbe([]string{"install", "worker", "--config", c.Config, flag, "different"}, p, c.NAS); err == nil {
			t.Fatal("changed immutable identity", flag)
		}
	}
}

func TestInstallExplicitEmptyPaths(t *testing.T) {
	for _, name := range []string{"checkpoint-root", "checkpoints", "model-root", "environment-root", "model-cache", "environment-cache", "db", "upload-spool-dir", "project-config", "host-config", "model-config", "environment-config"} {
		t.Run(name, func(t *testing.T) {
			role := "queue"
			switch name {
			case "checkpoint-root", "model-root", "environment-root", "model-cache", "environment-cache":
				role = "worker"
			}
			c, probe := savedInstallFixture(t, role)
			if err := setupCommandWithProbe([]string{"install", role, "--config", c.Config, "--" + name + "="}, probe, c.NAS); err != nil {
				t.Fatal(err)
			}
			got, err := myce.ReadServiceConfig(c.Config)
			if err != nil {
				t.Fatal(err)
			}
			if got.InstallFlags()[name] != "" {
				t.Fatal("explicit empty path was ignored")
			}
			if name == "environment-root" {
				want := c
				want.EnvironmentRoot = ""
				if err := setupCommandWithProbe([]string{"install", role, "--config", c.Config}, probe, c.NAS); err != nil {
					t.Fatal(err)
				}
				preserved, err := myce.ReadServiceConfig(c.Config)
				if err != nil || !reflect.DeepEqual(want, preserved) {
					t.Fatal("omitted flag changed saved empty root", err)
				}
			}
		})
	}
}

func TestInstallExplicitEmptyEnvironmentFile(t *testing.T) {
	for _, role := range []string{"queue", "worker"} {
		for _, withToken := range []bool{false, true} {
			name := role + "/without-token"
			if withToken {
				name = role + "/with-token"
			}
			t.Run(name, func(t *testing.T) {
				c, probe := savedInstallFixture(t, role)
				// Only the reference is needed: never read an environment file.
				c.EnvironmentFile = filepath.Join(c.NAS, "absent-private-reference")
				before, err := json.Marshal(c)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(c.Config, before, 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(c.Credentials); err != nil {
					t.Fatal(err)
				}
				serviceBefore, err := os.ReadFile(c.Service)
				if err != nil {
					t.Fatal(err)
				}
				t.Setenv("MYCE_TOKEN", "")
				if withToken {
					t.Setenv("MYCE_TOKEN", "synthetic-empty-environment-test")
				}
				probe.Command = func(context.Context, string, ...string) ([]byte, error) {
					t.Fatal("invalid environment file reached a service command")
					return nil, nil
				}
				err = setupCommandWithProbe([]string{"install", role, "--config", c.Config, "--environment-file="}, probe, c.NAS)
				if err == nil || !strings.HasPrefix(err.Error(), "usage:") || !strings.Contains(err.Error(), "--environment-file") {
					t.Fatal("empty environment file was not a flag-specific usage error")
				}
				after, err := os.ReadFile(c.Config)
				if err != nil || string(after) != string(before) {
					t.Fatal("rejected install changed saved config")
				}
				serviceAfter, err := os.ReadFile(c.Service)
				if err != nil || string(serviceAfter) != string(serviceBefore) {
					t.Fatal("rejected install changed service definition")
				}
				if _, err := os.Lstat(c.Credentials); !os.IsNotExist(err) {
					t.Fatal("rejected install created credentials")
				}
			})
		}
	}
}

func TestInstallFreshEmptyRequiredValuesAreUsageErrors(t *testing.T) {
	for _, name := range []string{"nas", "queue", "name", "state-dir", "config", "environment-file"} {
		t.Run(name, func(t *testing.T) {
			home := currentTestStateRoot(t)
			probe := myce.MachineProbe{OS: "linux", Arch: "amd64", Command: func(context.Context, string, ...string) ([]byte, error) {
				t.Fatal("invalid value reached a service command")
				return nil, nil
			}}
			err := setupCommandWithProbe([]string{"install", "queue", "--dry-run", "--" + name + "="}, probe, home)
			if err == nil || !strings.HasPrefix(err.Error(), "usage:") {
				t.Fatal("empty required value was not a usage error", err)
			}
		})
	}
}

func TestInstallWorkerFileCacheCapacity(t *testing.T) {
	c, probe := savedInstallFixture(t, "worker")
	for _, flags := range [][]string{{"--file-cache-bytes=34359738368"}, nil} {
		args := append([]string{"install", "worker", "--config", c.Config}, flags...)
		if err := setupCommandWithProbe(args, probe, c.NAS); err != nil {
			t.Fatal(err)
		}
		got, err := myce.ReadServiceConfig(c.Config)
		if err != nil || got.FileCacheBytes != 32<<30 || !got.FileCacheBytesExplicit {
			t.Fatalf("install/reinstall lost file cache capacity: %d, %v", got.FileCacheBytes, err)
		}
		unit, err := os.ReadFile(got.Service)
		if err != nil || !strings.Contains(string(unit), `"--file-cache-bytes" "34359738368"`) {
			t.Fatal("generated service lost file cache capacity", err)
		}
	}
	for _, value := range []string{"-1"} {
		err := setupCommandWithProbe([]string{"install", "worker", "--config", c.Config, "--file-cache-bytes=" + value}, probe, c.NAS)
		if err == nil || !strings.Contains(err.Error(), "file-cache-bytes") {
			t.Fatal("nonpositive file cache capacity accepted", err)
		}
	}
}

func TestInstallWorkerLegacyCatalogPlanRefusesActivation(t *testing.T) {
	c, p := savedInstallFixture(t, "worker")
	c.AllowDeviceless, c.Enrollment = true, false
	c.ModelCatalog = ""
	data, _ := json.Marshal(c)
	if err := os.WriteFile(c.Config, data, 0600); err != nil {
		t.Fatal(err)
	}
	legacy := strings.ReplaceAll(strings.ReplaceAll(c.ServiceText(), "Slice="+c.Slice, "Slice=app.slice"), "OOMScoreAdjust=0", "OOMScoreAdjust=200")
	if err := os.WriteFile(c.Service, []byte(legacy), 0600); err != nil {
		t.Fatal(err)
	}
	catalog := filepath.Join(c.NAS, "catalog.yaml")
	if err := os.WriteFile(catalog, []byte("models: {}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	original := p.Command
	p.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && len(args) == 3 && args[1] == "show" {
			return []byte("FragmentPath=" + c.Service + "\nDropInPaths=\nActiveState=active\nSlice=app.slice\nOOMScoreAdjust=200\nControlGroup=/user.slice/app.slice/myce-worker.service\n"), nil
		}
		return original(ctx, name, args...)
	}
	args := []string{"install", "worker", "--config", c.Config, "--model-config", catalog}
	output := captureJoiningOutput(t, func() error {
		if err := setupCommandWithProbe(append(args, "--dry-run"), p, c.NAS); !errors.Is(err, myce.ErrWorkerUnitMigrationRequired) {
			t.Fatalf("preview should refuse activation: %v", err)
		}
		return nil
	})
	for _, want := range []string{"model_catalog: changed", `Slice: "app.slice" -> "` + c.Slice + `"`, `OOMScoreAdjust: "200" -> "0"`, "worker_unit_migration_required", "myce migrate worker-unit", "normal myce fleet upgrade"} {
		if !strings.Contains(output, want) {
			t.Fatalf("missing %q in plan:\n%s", want, output)
		}
	}
	output = captureJoiningOutput(t, func() error {
		err := setupCommandWithProbe(args, p, c.NAS)
		if !errors.Is(err, myce.ErrWorkerUnitMigrationRequired) {
			t.Fatal(err)
		}
		return nil
	})
	if got, _ := os.ReadFile(c.Config); string(got) != string(data) {
		t.Fatal("refusal changed config")
	}
	if got, _ := os.ReadFile(c.Service); string(got) != legacy {
		t.Fatal("refusal changed unit")
	}
}

func TestInstallPreviewRefusesUnavailableFleetService(t *testing.T) {
	c, p := savedInstallFixture(t, "worker")
	c.Enrollment = false
	c.AllowDeviceless = true
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/api/hosts/"+c.HostID+"/maintenance" {
			t.Errorf("unexpected queue request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(myce.HostMaintenanceStatus{
			Workers: []myce.MaintenanceWorker{{Machine: myce.Machine{ID: c.Name}, Fresh: false}},
		})
	}))
	defer server.Close()
	c.Queue = server.URL
	config, _ := json.Marshal(c)
	if err := os.WriteFile(c.Config, config, 0600); err != nil {
		t.Fatal(err)
	}
	if err := myce.PrepareStateRoots(c.State); err != nil {
		t.Fatal(err)
	}
	public, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(c.State, "fleet-publisher.pub"), public, 0600); err != nil {
		t.Fatal(err)
	}
	original := p.Command
	p.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
		if name != "systemctl" || len(args) < 2 || args[1] != "show" && args[1] != "is-active" {
			t.Fatalf("refusal changed manager state: %s %v", name, args)
		}
		return original(ctx, name, args...)
	}
	args := []string{"install", "worker", "--config", c.Config}
	for _, invocation := range [][]string{append(append([]string{}, args...), "--dry-run"), args} {
		err := setupCommandWithProbe(invocation, p, c.NAS)
		if err == nil || err.Error() != "fleet_existing_service_unavailable" {
			t.Fatalf("expected the active service custody refusal: %v", err)
		}
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("expected one custody check per invocation, got %d", got)
	}
	if got, err := os.ReadFile(c.Config); err != nil || !bytes.Equal(got, config) {
		t.Fatal("refusal changed the saved configuration", err)
	}
}
