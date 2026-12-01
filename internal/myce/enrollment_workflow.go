package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type EnrollmentOptions struct {
	Pin, Version, SHA           string
	Timeout                     time.Duration
	TicketStdin, AllowDowngrade bool
}

// RunEnrollment enrolls or upgrades a local installation with pinned authority.
func RunEnrollment(ctx context.Context, o EnrollmentOptions, setup SetupOptions, probe MachineProbe, home string, lookup func(string) (WorkerAccount, error), input io.Reader, out, notice io.Writer) (resultErr error) {
	explicit := setup.Explicit
	if explicit["dry-run"] || explicit["joining-file"] || explicit["environment-file"] {
		return errors.New("enrollment owns joining authority; use the normal installer for previews")
	}
	if o.Timeout <= 0 {
		return errors.New("invalid enrollment timeout")
	}
	if o.Version != BuildVersion {
		return errors.New("release version mismatch before install")
	}
	var ticket string
	if o.TicketStdin {
		// Read a bounded private channel, never argv or the environment.
		data, e := io.ReadAll(io.LimitReader(input, 66))
		if e != nil || len(data) > 65 {
			return errors.New("invalid enrollment ticket input")
		}
		ticket = strings.TrimSpace(string(data))
		if len(ticket) != 64 {
			return errors.New("invalid enrollment ticket input")
		}
	}
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	actualHash, err := FileSHA256(executable)
	if err != nil {
		return err
	}
	if o.SHA != "" && o.SHA != actualHash {
		return errors.New("release checksum refused before install")
	}
	config := setup.Values.Config
	address := ""
	if explicit["queue"] {
		address = setup.Values.Queue
	}
	if config == "" {
		base := setup.Root
		if base == "" {
			base = filepath.Join(home, ".local", "share", "mycelium")
		}
		config = filepath.Join(base, "worker", "config.json")
	}
	config, err = filepath.Abs(config)
	if err != nil {
		return err
	}
	// Serialize onboarding without owning or replacing the worker's spool lock.
	lockDir := filepath.Join(home, ".cache", "mycelium", "bootstrap")
	if err = os.MkdirAll(lockDir, 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(lockDir, "enroll.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return errors.New("another enrollment is active; wait for it to finish")
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	// Each phase owns its budget. Time spent draining never consumes the
	// install/readiness budget; the existing installer has its own setup timeout.
	clock := RealClock{}
	waitReady := func(c ServiceConfig, client Client) (EnrollmentResult, error) {
		phase, cancel := context.WithTimeout(ctx, o.Timeout)
		defer cancel()
		return WaitEnrollment(phase, c, client, EnrollmentWait{Clock: clock, Timeout: o.Timeout, Command: probe.Command})
	}
	var old *ServiceConfig
	if saved, e := ReadServiceConfig(config); e == nil {
		old = &saved
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	var client Client
	var drain *HostMaintenanceStatus
	var previousHash, previousVersion string
	var rollback func(context.Context) error
	var resumed bool
	defer func() {
		if resultErr == nil || old == nil || drain == nil || drain.Policy.Mode != "drained" || drain.Policy.UpdatedAt.IsZero() {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if len(drain.Workers) == 0 {
			// There was no accepted prior session to restore. Retire only our
			// admission fence; leave an installed consent-waiting agent alive.
			resultErr = errors.Join(resultErr, FinishEnrollmentUpgrade(cleanup, *old, client, *drain))
			return
		}
		recoveryFailed := func(reason error) {
			resultErr = fmt.Errorf("upgrade failed; host could not be resumed: %v; rerun to recover: %w", reason, resultErr)
		}
		// If final verification fails after resume, regain quiescence before rollback.
		if resumed {
			status, e := PrepareEnrollmentUpgrade(cleanup, *old, client, clock, o.Timeout, nil)
			if e != nil {
				recoveryFailed(e)
				return
			}
			drain = &status
		}
		if rollback != nil {
			if e := rollback(cleanup); e != nil {
				recoveryFailed(e)
				return
			}
		}
		hash, e := FileSHA256(old.Binary)
		if e != nil || hash != previousHash || strings.Contains(resultErr.Error(), "rollback incomplete") {
			recoveryFailed(errors.New("previous installation could not be restored; preserve the drain and repair the install"))
			return
		}
		if old.Enrollment {
			_, e = WaitEnrollment(cleanup, *old, client, EnrollmentWait{Clock: clock, Timeout: 2 * time.Minute, Command: probe.Command, Version: previousVersion})
			if e != nil {
				recoveryFailed(fmt.Errorf("previous release did not become ready: %w", e))
				return
			}
		}
		if e = FinishEnrollmentUpgrade(cleanup, *old, client, *drain); e != nil {
			recoveryFailed(e)
			return
		}
		resultErr = fmt.Errorf("upgrade failed; host resumed on previous release: %w", resultErr)
	}()
	if old != nil {
		if old.Role != "worker" || old.Config != config {
			return errors.New("existing installation is not the selected worker config; select its exact saved worker config")
		}
		if old.Detection.OS != probe.OS || old.Detection.Arch != probe.Arch {
			return errors.New("existing worker platform does not match this release binary; use a release for its saved OS and architecture")
		}
		if old.JoiningFile == "" && old.EnvironmentFile != "" {
			return fmt.Errorf("existing worker uses legacy EnvironmentFile authority; preserve it with the supported in-place installer: drain the host and wait, preview with %s install worker --config %s --dry-run, then repeat without --dry-run; verify health before resuming only your own drain (see docs/operations.md, Legacy EnvironmentFile workers)", ShellQuote(executable), ShellQuote(config))
		}
		if old.JoiningFile == "" || old.EnvironmentFile != "" {
			return errors.New("existing worker requires one saved joining authority; use myce install worker --config with its exact saved config to inspect and repair authority")
		}
		authority, e := ReadInvitation(old.JoiningFile)
		if e != nil {
			return e
		}
		if o.Pin != "" && o.Pin != authority.Fingerprint || address != "" && address != authority.Address {
			return errors.New("enrollment cannot change the saved mycelium identity")
		}
		client, e = authority.Client(authority.Address)
		if e != nil {
			return e
		}
		defer client.HTTP.CloseIdleConnections()
		installedHash, e := FileSHA256(old.Binary)
		if e != nil {
			return e
		}
		versionCtx, cancelVersion := context.WithTimeout(ctx, 10*time.Second)
		installedVersion, e := installedEnrollmentVersion(versionCtx, old.Binary)
		cancelVersion()
		if e != nil {
			return e
		}
		previousHash, previousVersion = installedHash, installedVersion
		if e = CheckReleaseUpgrade(o.Version, installedVersion, o.AllowDowngrade, installedHash == actualHash); e != nil {
			return e
		}
		if old.State == "" {
			return errors.New("upgrade state directory required")
		}
		pendingDrain, e := ResolveEnrollmentUpgrade(ctx, *old, client)
		if e != nil {
			return e
		}
		if installedHash == actualHash && old.Enrollment {
			// An earlier process may have installed new bytes without leaving a durable
			// installer snapshot. Never claim that this invocation can roll those back.
			if pendingDrain.Policy.Mode == "drained" {
				drain = &pendingDrain
			}
			result, e := waitReady(*old, client)
			if e != nil {
				if drain != nil {
					drain = nil
					return fmt.Errorf("upgrade failed; rollback unavailable for the already-installed binary; host could not be resumed; rerun to recover: %w", e)
				}
				return e
			}
			if pendingDrain.Policy.Mode == "drained" {
				if e = FinishEnrollmentUpgrade(ctx, *old, client, pendingDrain); e != nil {
					return e
				}
				resumed = true
				result, e = waitReady(*old, client)
				if e != nil {
					return e
				}
			}
			if e = cleanupPendingEnrollment(lockDir, *old); e != nil {
				return e
			}
			fmt.Fprintln(out, "Same release: installer flags are not reapplied; use myce install worker --config with the desired flags to change settings.")
			fmt.Fprintln(out, result.Summary(*old))
			return nil
		}
		setup.Root, setup.Values.Config = "", config
		delete(explicit, "root")
		delete(explicit, "queue")
		explicit["config"] = true
	} else {
		// Keep redeemed authority private and durable if setup is interrupted.
		// It is outside the worker state roots and never printed.
		pending := filepath.Join(lockDir, "invitation.json")
		authority, e := ReadInvitation(pending)
		resuming := e == nil
		if e == nil {
			if authority.Address != address || authority.Fingerprint != o.Pin {
				return errors.New("pending enrollment belongs to another mycelium; preserve its private authority and resolve explicitly")
			}
		} else {
			if !errors.Is(e, os.ErrNotExist) {
				return e
			}
			phase, cancel := context.WithTimeout(ctx, o.Timeout)
			authority, e = RedeemInvitation(phase, address, o.Pin, ticket)
			cancel()
			if e != nil {
				return e
			}
			if e = WriteInvitation(pending, authority); e != nil {
				return e
			}
		}
		client, e = authority.Client(authority.Address)
		if e != nil {
			return e
		}
		defer client.HTTP.CloseIdleConnections()
		if resuming && authority.NASIdentity.Fingerprint == "" && !explicit["nas"] {
			// Older interrupted installs saved authority before NAS metadata existed.
			// Refresh only public selection metadata through that same pinned authority;
			// a resumed install must not spend another one-time ticket.
			var current EnrollmentRelease
			phase, cancel := context.WithTimeout(ctx, o.Timeout)
			e = client.Call(phase, "GET", "/api/invites/release", nil, &current)
			cancel()
			if e != nil {
				return e
			}
			if current.NASIdentity.Fingerprint != "" {
				authority.NASIdentity = current.NASIdentity
				if e = WriteInvitation(pending, authority); e != nil {
					return e
				}
			}
		}
		setup.Values.JoiningFile, explicit["joining-file"] = pending, true
		if !explicit["name"] && !explicit["host-id"] {
			identityPath := filepath.Join(lockDir, "hypha-id")
			id, e := os.ReadFile(identityPath)
			if errors.Is(e, os.ErrNotExist) {
				name, _ := os.Hostname()
				if name == "" {
					name = "hypha"
				}
				id = []byte(name + "-" + ID()[:12])
				e = os.WriteFile(identityPath, id, 0600)
			}
			if e != nil {
				return e
			}
			setup.Values.Name, setup.Values.HostID = string(id), string(id)
			explicit["name"], explicit["host-id"] = true, true
		} else if explicit["name"] != explicit["host-id"] {
			return errors.New("explicit enrollment identity requires both --name and --host-id")
		}
	}
	setup.Values.Enrollment, explicit["enrollment"] = true, true
	install := func(setupCtx context.Context, c ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) error {
		if err := ProbeEnrollmentCandidate(setupCtx, c, old, executable, command); err != nil {
			return err
		}
		if old != nil {
			drainCtx, cancelDrain := context.WithTimeout(ctx, o.Timeout)
			status, e := PrepareEnrollmentUpgrade(drainCtx, *old, client, clock, o.Timeout, nil)
			cancelDrain()
			if e != nil {
				return e
			}
			drain = &status
		}
		// Preflight's setup budget has continued ticking during drain. Installation
		// starts a new budget under the same signal cancellation, never that context.
		installCtx, cancelInstall := context.WithCancel(ctx)
		defer cancelInstall()
		if e := EnsureSetupServiceSession(installCtx, c, command); e != nil {
			return e
		}
		var e error
		rollback, e = InstallWithRollback(installCtx, c, executable, token, command)
		return e
	}
	if err = RunSetup(ctx, setup, probe, home, lookup, install, context.WithCancel, out, notice); err != nil {
		return err
	}
	c, err := ReadServiceConfig(config)
	if err != nil {
		return err
	}
	// The installed joining file is durable now. Drop the bootstrap copy even
	// if later readiness fails, and also on a resumed same-version invocation.
	if err = cleanupPendingEnrollment(lockDir, c); err != nil {
		return err
	}
	if drain != nil && len(drain.Workers) == 0 {
		// First enrollment resumes admission after installation, like a fresh
		// install. Consent may arrive after the foreground readiness deadline.
		if err = FinishEnrollmentUpgrade(ctx, c, client, *drain); err != nil {
			return err
		}
		drain = nil
	}
	result, err := waitReady(c, client)
	if err != nil {
		return err
	}
	if drain != nil && drain.Policy.Mode == "drained" {
		if err = FinishEnrollmentUpgrade(ctx, c, client, *drain); err != nil {
			return err
		}
		resumed = true
		result, err = waitReady(c, client)
		if err != nil {
			return err
		}
	}
	fmt.Fprintln(out, result.Summary(c))
	return nil
}

func installedEnrollmentVersion(ctx context.Context, binary string) (string, error) {
	cmd := exec.CommandContext(ctx, binary, "version", "--json")
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if key != "MYCE_TOKEN" {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	data, err := cmd.Output()
	if err != nil {
		return "", errors.New("cannot inspect installed release version")
	}
	var info VersionInfo
	if json.Unmarshal(data, &info) != nil || info.Version == "" {
		return "", errors.New("installed release version unavailable")
	}
	return info.Version, nil
}

func cleanupPendingEnrollment(lockDir string, c ServiceConfig) error {
	path := filepath.Join(lockDir, "invitation.json")
	pending, err := ReadInvitation(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	installed, err := ReadInvitation(c.JoiningFile)
	if err != nil {
		return err
	}
	if c.JoiningFile == path || pending != installed {
		return errors.New("pending joining authority differs from installation; preserve private invitation")
	}
	return os.Remove(path)
}
func HasSetupFlag(args []string, key string) bool {
	for _, arg := range args {
		if arg == key || strings.HasPrefix(arg, key+"=") {
			return true
		}
	}
	return false
}

// ShellQuote escapes a single operand for the POSIX installer command.
func ShellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}
