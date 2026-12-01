package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/internal/installation"
)

func TestInstallationShadowFreshService(t *testing.T) {
	for _, platform := range []string{"linux", "darwin"} {
		for _, role := range []string{"queue", "worker"} {
			t.Run(platform+"/"+role, func(t *testing.T) {
				fixture := newInstallMatrixFixture(t, platform, role, -1)
				const token = "fixture-credential"
				plan := shadowInstallPlan(t, fixture, token)
				if err := Install(t.Context(), fixture.c, fixture.source, token, fixture.manager.run); err != nil {
					t.Fatal("install:", err)
				}
				for _, artifact := range plan.Artifacts {
					data, err := os.ReadFile(artifact.Path)
					if err != nil {
						t.Fatal(err)
					}
					info, err := os.Stat(artifact.Path)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(data, artifact.Data) || info.Mode().Perm() != artifact.Mode {
						t.Errorf("installed artifact differs from plan: %s", filepath.Base(artifact.Path))
					}
				}
				primary := fixture.manager.states[filepath.Base(fixture.c.Service)]
				if platform == "linux" && !primary.active {
					t.Fatal("installed service did not start")
				}
			})
		}
	}
}

// Fixture conversion supplies the existing saved-config and runtime argv
// formats while the replacement owns artifact ordering and service rendering.
func shadowInstallPlan(t *testing.T, fixture installMatrixFixture, token string) installation.Plan {
	t.Helper()
	c := fixture.c
	home := c.WorkerHome
	if home == "" {
		home = filepath.Dir(fixture.source)
	}
	paths, err := installation.PlanLayout(c.Detection.OS, c.Role, home, "", c.NAS)
	if err != nil {
		t.Fatal(err)
	}
	if paths.Binary != c.Binary || paths.Config != c.Config || paths.Credentials != c.Credentials ||
		paths.Unit != c.Service || paths.State != c.State || paths.Database != c.DB ||
		paths.Uploads != c.UploadSpoolDir || paths.ModelCache != c.ModelCache || paths.EnvironmentCache != c.EnvironmentCache ||
		paths.Checkpoints != c.Checkpoints || paths.Models != c.ModelRoot || paths.Environments != c.EnvironmentRoot {
		t.Fatal("replacement planned a different installation layout")
	}
	private := map[string][]byte{filepath.Join(c.State, installStorageReceiptFile): []byte("{}")}
	if c.JoiningFile != "" {
		invite, err := ReadInvitation(c.JoiningFile)
		if err != nil {
			t.Fatal(err)
		}
		invite.Address = c.Queue
		c.JoiningFile = filepath.Join(filepath.Dir(c.Config), "joining.json")
		private[c.JoiningFile], err = json.Marshal(invite)
		if err != nil {
			t.Fatal(err)
		}
	} else if c.EnvironmentFile == "" && fixture.files[c.Config] == nil {
		private[c.Credentials] = []byte("MYCE_TOKEN=" + strconv.Quote(token) + "\nMYCE_QUEUE=" + strconv.Quote(c.Queue) + "\n")
	}
	if c.Detection.OS == "linux" && c.Role == "worker" && fixture.files[c.GPUEnvironmentFile()] == nil {
		private[c.GPUEnvironmentFile()] = []byte(gpuRuntimeEnvironment(os.Environ()))
	}
	config, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(fixture.source)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := installation.PlanInstall(installation.InstallRequest{
		Service: c.installService(),
		Binary:  binary, Config: config, Private: private,
	})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestInstallationShadowDevService(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "myce")
	build := exec.CommandContext(t.Context(), "go", "build", "-p", "2", "-tags=myce_test", "-o", binary, "./cmd/myce")
	build.Dir = "../.."
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build disposable installer binary: %v\n%s", err, output)
	}
	root := t.TempDir()
	const token = "disposable-install-credential"
	dev, err := StartDev(DevConfig{Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), Token: token, Workers: 1, MemoryGB: 8,
		Interval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dev.Close(); err != nil {
			t.Error(err)
		}
	})
	client := Client{URL: dev.URL, Token: token}
	const name = "installed-fixture-worker"
	t.Run(name, func(t *testing.T) {
		f := newInstallMatrixFixture(t, "linux", "worker", -1)
		c := &f.c
		f.source = binary
		c.Name, c.HostID, c.Queue, c.JoiningFile = name, name, dev.URL, ""
		c.NAS, c.Checkpoints, c.ModelRoot, c.EnvironmentRoot = "", "", "", ""
		c.RequireMountedNAS, c.AllowDeviceless = false, true
		f.manager.c = *c
		err := Install(t.Context(), *c, binary, token, f.manager.run)
		if err != nil {
			t.Fatal("install disposable worker:", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, c.Binary, "service", "--config", c.Config)
		cmd.Dir = c.WorkerHome
		cmd.Env = []string{"HOME=" + c.WorkerHome, "PATH=/usr/bin:/bin", "MYCE_TEST_UNPRIVILEGED=1"}
		cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
		cmd.WaitDelay = 3 * time.Second
		var diagnostics bytes.Buffer
		cmd.Stdout, cmd.Stderr = &diagnostics, &diagnostics
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			cancel()
			_ = cmd.Wait() // The fixture owner interrupts a successful worker.
			if strings.Contains(diagnostics.String(), token) {
				t.Error("disposable worker exposed its credential")
			}
			if t.Failed() {
				t.Log(strings.ReplaceAll(diagnostics.String(), token, "[fixture credential]"))
			}
		}()
		for {
			var snap Snapshot
			if err := client.Call(ctx, "GET", "/api/status?view=snapshot", nil, &snap); err != nil {
				t.Fatal("read worker check-in:", err)
			}
			for _, worker := range snap.Machines {
				if worker.ID == name && !worker.Gone {
					if worker.HostID != name || worker.GPU != "fake" {
						t.Fatal("installed worker reported a different identity or device")
					}
					return
				}
			}
			select {
			case <-ctx.Done():
				t.Fatal("installed worker did not check in:", ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	})
}

func TestInstallationShadowEnrollmentDrain(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		name := "established"
		if replacement {
			name = "replacement"
		}
		t.Run(name, func(t *testing.T) {
			q, clock := fixture(t)
			machine := cpuMachine("fixture-worker", "fixture-host", "fake", 8, 32)
			check(t, q, machine, nil)
			const token = "fixture-credential"
			server := httptest.NewServer((API{Queue: q, Token: token}).Handler())
			defer server.Close()
			client := Client{URL: server.URL, Token: token}
			state := filepath.Join(t.TempDir(), "state")
			if err := os.Mkdir(state, 0700); err != nil {
				t.Fatal(err)
			}
			config := ServiceConfig{Name: machine.ID, HostID: machine.HostID, State: state}
			var owned string
			if replacement {
				drain := installation.DrainRecovery{Name: machine.ID, Host: machine.HostID,
					State: state, Queue: &enrollmentDrainQueue{client: client}}
				receipt, err := drain.Start(t.Context(), "fixture-upgrade")
				if err != nil {
					t.Fatal(err)
				}
				recovered, err := drain.Recover(t.Context())
				if err != nil || recovered != receipt || !recovered.Quiescent {
					t.Fatal("replacement did not recover its quiescent receipt", err)
				}
				owned = recovered.Owner
				if err := drain.Finish(t.Context(), recovered); err != nil {
					t.Fatal(err)
				}
			} else {
				receipt, err := PrepareEnrollmentUpgrade(t.Context(), config, client, clock, time.Second, nil)
				if err != nil {
					t.Fatal(err)
				}
				recovered, err := ResolveEnrollmentUpgrade(t.Context(), config, client)
				if err != nil || recovered.Policy.DrainOwner != receipt.Policy.DrainOwner || !recovered.Quiescent {
					t.Fatal("established install did not recover its quiescent receipt", err)
				}
				owned = recovered.Policy.DrainOwner
				if err := FinishEnrollmentUpgrade(t.Context(), config, client, recovered); err != nil {
					t.Fatal(err)
				}
			}
			status, err := client.HostMaintenance(t.Context(), machine.HostID, nil)
			if err != nil || owned == "" || status.Policy.Mode != "enabled" {
				t.Fatal("owned drain did not resume through the queue API", err)
			}
			if _, err := os.Stat(filepath.Join(state, enrollmentResumeFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("resumed drain retained a receipt", err)
			}
		})
	}
}

func TestInstallationShadowQueueSettingsOnly(t *testing.T) {
	f := newInstallMatrixFixture(t, "linux", "queue", 3)
	c := f.c
	c.SaveSettingsOnly = true
	c.OutputDeliveryRoot = filepath.Join(filepath.Dir(f.source), "delivery")
	config, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := installation.PlanInstall(installation.InstallRequest{
		Service: c.installService(), Config: config, SettingsOnly: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Any action other than reading the manager would change its loaded unit.
	f.manager.event = func(event string) error {
		if strings.Contains(event, "show") || strings.Contains(event, "is-active") {
			return nil
		}
		return errors.New("settings-only changed the service manager")
	}
	if err := Install(t.Context(), c, f.source, "", f.manager.run); err != nil {
		t.Fatal("settings-only install:", err)
	}
	for _, artifact := range plan.Artifacts {
		if actual, err := os.ReadFile(artifact.Path); err != nil || !bytes.Equal(actual, artifact.Data) {
			t.Errorf("settings-only published unexpected %s", filepath.Base(artifact.Path))
		}
	}
	if actual, err := os.ReadFile(c.Binary); err != nil || !bytes.Equal(actual, f.files[c.Binary]) {
		t.Fatal("settings-only changed installed binary", err)
	}
}

// The real queue authorizes the candidate and adopts its new worker process
// under the same running-attempt fixture as the established helper.
func shadowQueueHandover(t *testing.T, q *Queue, instruction FleetUpdateInstruction) {
	t.Helper()
	root := t.TempDir()
	binary := filepath.Join(root, "myce")
	old, next := []byte("old retained worker"), []byte("candidate worker")
	if err := os.WriteFile(binary, old, 0700); err != nil {
		t.Fatal(err)
	}
	process := q.s.Machines[instruction.Machine].Fleet.PID
	record := installation.HandoverRecord{Operation: instruction.Operation, Host: instruction.Host,
		Machine: instruction.Machine, Session: instruction.Session, Revision: instruction.Revision,
		Phase: "prepared", Process: process, Config: sha256.Sum256([]byte("unchanged settings")),
		Before: sha256.Sum256(old), Candidate: sha256.Sum256(next)}
	host := queueShadowHandover{q: q, record: record, binary: binary, receipt: filepath.Join(root, "receipt.json")}
	if err := host.Save(record); err != nil {
		t.Fatal(err)
	}
	if err := installation.ApplyHandover(t.Context(), filepath.Join(root, "state"), binary, next, &host); err != nil {
		t.Fatal("replacement did not complete queue-authorized restart:", err)
	}
}

type queueShadowHandover struct {
	q               *Queue
	record          installation.HandoverRecord
	binary, receipt string
}

func (h *queueShadowHandover) Load() (installation.HandoverRecord, error) {
	var r installation.HandoverRecord
	b, err := os.ReadFile(h.receipt)
	if err != nil {
		return r, err
	}
	err = json.Unmarshal(b, &r)
	return r, err
}

func (h *queueShadowHandover) Observe(context.Context) (installation.InstalledWorker, error) {
	data, err := os.ReadFile(h.binary)
	pid := h.q.s.Machines[h.record.Machine].Fleet.PID
	return installation.InstalledWorker{Config: h.record.Config, Binary: sha256.Sum256(data), Process: pid}, err
}
func (h *queueShadowHandover) Authorize(_ context.Context, r installation.HandoverRecord) error {
	return h.q.authorizeFleetUpdate(r.Operation, r.Host, r.Machine, r.Session)
}
func (h *queueShadowHandover) Save(r installation.HandoverRecord) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return os.WriteFile(h.receipt, b, 0600)
}
func (h *queueShadowHandover) Restart(context.Context) error {
	r, err := h.Load()
	if err != nil {
		return err
	}
	if r.Phase != "restarting" {
		return errors.New("restart phase is not persisted")
	}
	return h.q.AckFleetUpgrade(FleetUpgradeAck{Operation: r.Operation, Revision: r.Revision,
		Host: r.Host, Machine: r.Machine, Session: r.Session, Phase: r.Phase})
}

func TestInstallationShadowBootstrapAuthority(t *testing.T) {
	q, _ := fixture(t)
	var handler http.Handler
	server, authority := joiningTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
	}))
	handler = (API{Queue: q, Token: authority.Token}).HandlerWithJoiningIdentity(authority.Fingerprint)
	oldTicket, err := q.MintEnrollmentTicket(authority.Fingerprint, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	established, err := RedeemInvitation(t.Context(), server.URL, authority.Fingerprint, oldTicket.Ticket)
	if err != nil {
		t.Fatal("established enrollment:", err)
	}
	newTicket, err := q.MintEnrollmentTicket(authority.Fingerprint, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	request := installation.BootstrapRequest{Queue: server.URL, Pin: authority.Fingerprint,
		Version: BuildVersion, TicketStdin: true}
	state := filepath.Join(t.TempDir(), "bootstrap")
	exchanges := 0
	exchange := func(ctx context.Context, address, pin, ticket string) ([]byte, error) {
		exchanges++
		verified, err := RedeemInvitation(ctx, address, pin, ticket)
		if err != nil {
			return nil, err
		}
		return json.Marshal(verified)
	}
	pending, err := installation.BeginBootstrap(t.Context(), state, "", BuildVersion, request,
		strings.NewReader(newTicket.Ticket+"\n"), exchange)
	if err != nil {
		t.Fatal("replacement enrollment exchange:", err)
	}
	pending.Close() // Simulate interruption before copying the joining file.
	pending, err = installation.BeginBootstrap(t.Context(), state, "", BuildVersion, request,
		strings.NewReader(newTicket.Ticket+"\n"), exchange)
	if err != nil || exchanges != 1 {
		t.Fatal("interrupted enrollment spent a second ticket", err)
	}
	defer pending.Close()
	existing, err := ReadInvitation(filepath.Join(state, "invitation.json"))
	if err != nil || existing != established {
		t.Fatal("replacement persisted different joining authority", err)
	}
	installed := filepath.Join(t.TempDir(), "joining.json")
	if err := WriteInvitation(installed, established); err != nil {
		t.Fatal(err)
	}
	if err := pending.ConfirmInstalled(installed); err != nil {
		t.Fatal("replacement did not retire its installed bootstrap copy", err)
	}
	if _, err := os.Stat(filepath.Join(state, "invitation.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("verified bootstrap copy remained after install", err)
	}
}

func TestInstallationShadowActivationRollback(t *testing.T) {
	for _, platform := range []string{"linux", "darwin"} {
		t.Run(platform, func(t *testing.T) {
			fixture := newInstallMatrixFixture(t, platform, "worker", 2)
			fixture.c.Heartbeat = 2 * time.Second
			interrupted := errors.New("fixture lost activation reply")
			fired := false
			fixture.manager.event = func(event string) error {
				activation := platform == "linux" && strings.Contains(event, " restart ") ||
					platform == "darwin" && strings.HasPrefix(event, "launchctl bootstrap ") && strings.HasSuffix(event, fixture.c.Service)
				if !fired && activation {
					fired = true
					return interrupted
				}
				return nil
			}
			err := Install(t.Context(), fixture.c, fixture.source, "", fixture.manager.run)
			if !fired || !errors.Is(err, interrupted) {
				t.Fatal("activation interruption not exercised:", err)
			}
			fixture.assertRestored(t)
		})
	}
}

func TestInstallationShadowEffectiveExecStart(t *testing.T) {
	for _, shape := range []string{"equivalent", "wrapped", "conflict", "conflict-after-reload"} {
		t.Run(shape, func(t *testing.T) {
			f := newInstallMatrixFixture(t, "linux", "queue", 3)
			before := f.c
			next := before
			next.FileStoreBytes = 12
			next.ExperimentLossTimeout = time.Minute
			override := filepath.Join(t.TempDir(), "override.conf")
			writeOverride := func(c ServiceConfig) error {
				args := c.Args()
				if shape == "wrapped" {
					args = []string{"service", "--config", c.Config}
				}
				text := "[Service]\nExecStart=\nExecStart=" + queueOverrideCommand(c, args) + "\n"
				return os.WriteFile(override, []byte(text), 0600)
			}
			config := next
			if shape == "conflict" {
				config = before
			}
			if err := writeOverride(config); err != nil {
				t.Fatal(err)
			}
			restarts, activations, inspected := 0, 0, 0
			changed := false
			command := func(ctx context.Context, tool string, argv ...string) ([]byte, error) {
				if strings.Contains(strings.Join(argv, " "), "--property=DropInPaths") {
					inspected++
					if shape == "conflict" {
						for _, path := range []string{before.Binary, before.Config, before.Service} {
							data, err := os.ReadFile(path)
							if err != nil || !bytes.Equal(data, f.files[path]) {
								t.Fatal("publication preceded the effective ExecStart check")
							}
						}
					}
					return []byte(override), nil
				}
				if len(argv) > 1 {
					if argv[1] == "restart" {
						restarts++
					}
					if argv[1] == "enable" && slices.Contains(argv, "--now") {
						activations++
					}
					if shape == "conflict-after-reload" && argv[1] == "daemon-reload" && !changed {
						changed = true
						if err := writeOverride(before); err != nil {
							return nil, err
						}
					}
				}
				return f.manager.run(ctx, tool, argv...)
			}
			err := Install(t.Context(), next, f.source, "", command)
			switch shape {
			case "conflict", "conflict-after-reload":
				if !errors.Is(err, ErrQueueExecStartOverride) || activations != 0 {
					t.Fatal("conflicting ExecStart reached activation:", err)
				}
				if shape == "conflict" && restarts != 0 {
					t.Fatal("prepublication refusal restarted the service")
				}
				f.assertRestored(t)
			default:
				if err != nil || activations != 1 || restarts != 1 || inspected < 2 {
					t.Fatal("equivalent override did not install with both checks:", err)
				}
			}
		})
	}
}
