package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type EnrollmentOptions struct {
	Pin, Version, SHA string
	Timeout           time.Duration
	TicketStdin       bool
}

// RunEnrollment installs this machine as a worker with the pasted line's
// pinned authority, then waits until the queue sees it. On a machine that
// already joined, the line reinstalls it in place with its saved identity.
func RunEnrollment(ctx context.Context, o EnrollmentOptions, setup SetupOptions, probe MachineProbe, home string, lookup func(string) (WorkerAccount, error), input io.Reader, out, notice io.Writer) error {
	explicit := setup.Explicit
	if setup.DryRun {
		return errors.New("enrollment owns joining authority; preview with myce install worker --dry-run")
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
	// Only the join line enrolls, and it verified this binary's checksum first.
	if o.SHA == "" || o.SHA != actualHash {
		return errors.New("release checksum refused before install")
	}
	address := ""
	if explicit["queue"] {
		address = setup.Values.Queue
	}
	config, err := InstallConfigPath(home, "worker", setup.Config)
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
	var authority Invitation
	if old, e := ReadServiceConfig(config); e == nil {
		if old.Role != "worker" || old.Config != config || old.Detection.OS != probe.OS || old.Detection.Arch != probe.Arch || old.JoiningFile == "" {
			return errors.New("existing installation is not a joined worker for this platform; use myce install worker --config with its saved config")
		}
		if authority, e = ReadInvitation(old.JoiningFile); e != nil {
			return e
		}
		if o.Pin != "" && o.Pin != authority.Fingerprint || address != "" && address != authority.Address {
			return errors.New("enrollment cannot change the saved mycelium identity")
		}
		setup.Config = config
		delete(explicit, "queue")
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	} else {
		// Keep redeemed authority private and durable if setup is interrupted.
		// It is outside the worker state roots and never printed.
		pending := filepath.Join(lockDir, "invitation.json")
		authority, e = ReadInvitation(pending)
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
		setup.Values.JoiningFile, explicit["joining-file"] = pending, true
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
	}
	client, err := authority.Client(authority.Address)
	if err != nil {
		return err
	}
	defer client.HTTP.CloseIdleConnections()
	if err = RunSetup(ctx, setup, probe, home, lookup, SetupWithServiceSession(Install), context.WithCancel, out, notice); err != nil {
		return err
	}
	c, err := ReadServiceConfig(config)
	if err != nil {
		return err
	}
	// The installed joining file is durable now. Drop the bootstrap copy even
	// if the queue hasn't seen the worker yet.
	if err = cleanupPendingEnrollment(lockDir, c); err != nil {
		return err
	}
	phase, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	joined, err := waitJoined(phase, c, client)
	if err != nil {
		return err
	}
	p := joined.Machine.CapabilityProfile
	devices := []string{}
	for _, d := range joined.Machine.Devices {
		devices = append(devices, d.Platform+" "+d.ID)
	}
	if len(devices) == 0 {
		devices = append(devices, "CPU only")
	}
	platform := ""
	if p != nil {
		platform = " · " + p.OS + "/" + p.Arch
	}
	fmt.Fprintf(out, "Joined: %s%s · %s. myce status shows its state.\n", joined.Machine.ID, platform, strings.Join(devices, ", "))
	return nil
}

// waitJoined waits until the queue reports this worker's fresh session.
func waitJoined(ctx context.Context, c ServiceConfig, client Client) (MaintenanceWorker, error) {
	var last error
	for {
		var status HostMaintenanceStatus
		last = client.Call(ctx, "GET", "/api/hosts/"+url.PathEscape(c.HostID)+"/maintenance", nil, &status)
		if last == nil {
			for _, worker := range status.Workers {
				if worker.Machine.ID == c.Name && worker.Fresh {
					return worker, nil
				}
			}
		}
		if err := sleepContext(ctx, time.Second); err != nil {
			if last == nil {
				last = errors.New("the queue has not seen this worker yet")
			}
			return MaintenanceWorker{}, fmt.Errorf("installed, but %w; check the service, then myce status", last)
		}
	}
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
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
