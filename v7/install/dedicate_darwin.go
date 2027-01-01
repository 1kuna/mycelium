package install

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/startup"
	"mycelium/v7/localfs"
	"mycelium/v7/machine"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

const dedicateUsage = "usage: myce dedicate [--queue URL --pin PIN --ticket CODE] | --status | --undo"

const privacySettings = "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension"

// dedicateCmd gives this Mac to Mycelium. It asks for everything a person
// must do, once; the privileged helper applies the settings and keeps them.
func dedicateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 1 && args[0] == "--status" {
		s, err := machine.ReadStatus()
		if err != nil {
			return errors.New("this Mac is not dedicated")
		}
		for _, f := range s.Findings {
			fmt.Fprintf(stdout, "%-9s %s %s\n", f.State, f.Name, f.Detail)
		}
		_, err = fmt.Fprintln(stdout, machine.Care())
		return err
	}
	undo := len(args) == 1 && args[0] == "--undo"
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		fmt.Fprintln(stdout, dedicateUsage)
		return flag.ErrHelp
	}
	l, err := localLayout("", "worker")
	if err != nil {
		return err
	}
	var prev previous
	if !undo {
		prev, err = readPrevious(l.Config())
		if err != nil {
			return err
		}
	}
	fresh := !undo && prev.Host == ""
	if err := machine.CheckWorkerBuild(l.Binary(), fresh); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if undo {
		return elevate(ctx, stdout, stderr, self, "release")
	}
	if prev.Host != "" {
		l.explainLocalNetwork(stderr)
		if unloaded, _ := l.macServiceUnloaded(ctx); !unloaded {
			s := Setup{Layout: l, Node: prev.NodeConfig}
			if err := s.waitForWorker(ctx, io.Discard); err != nil {
				return fmt.Errorf("update or start the installed worker on version %s and wait for it to check in before changing dedication: %w", Version, err)
			}
		}
	}
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return errors.New("myce dedicate needs a person at a terminal")
	}
	defer tty.Close()
	in := bufio.NewReader(tty)
	if reason := notDedicated(prev.NodeConfig, laptop()); reason != "" {
		return errors.New(reason)
	}
	var join workerJoin
	if prev.Host == "" {
		join, err = planJoin(args, stderr)
		if err != nil {
			return err
		}
		if join.setup.Root != "" {
			return errors.New("dedication uses the Mac's normal worker installation")
		}
	} else if len(args) != 0 {
		return errors.New("this Mac has already joined: run myce dedicate without join options")
	}
	if err := machine.CheckJobAccounts(os.Getuid()); err != nil {
		return err
	}
	if _, err := fileVaultOn(ctx); err != nil {
		return err
	}
	// The queue can mark a machine as shared after it joined, which its own
	// configuration doesn't show. Without an answer, don't guess.
	if prev.Host != "" {
		c, err := client.FromInstalled(l.Config())
		if err != nil {
			return err
		}
		st, err := hostState(ctx, c, prev.Host)
		var api *contract.APIError
		// Redeeming a ticket can leave a local install that has never
		// checked in. The queue has no role or reservation for it yet.
		switch {
		case errors.As(err, &api) && api.Code == "machine_unknown":
		case err != nil:
			return fmt.Errorf("could not ask the queue whether somebody uses this Mac: %w", err)
		default:
			if reason := sharedHost(st); reason != "" {
				return errors.New(reason)
			}
		}
	}
	if out, err := exec.Command("/usr/bin/plutil", "-extract", "Accounts", "raw", "-o", "-",
		filepath.Join(l.Home, "Library/Preferences/MobileMeAccounts.plist")).Output(); err == nil && strings.TrimSpace(string(out)) != "0" {
		return errors.New("somebody is signed in to an Apple Account on this Mac. If nobody uses it, sign out in System Settings, then run myce dedicate again")
	}
	u, err := user.Current()
	if err != nil {
		return err
	}
	name, err := exec.Command("/usr/sbin/scutil", "--get", "ComputerName").Output()
	if err != nil {
		return err
	}
	computer := strings.TrimSpace(string(name))
	fmt.Fprintf(tty, `This gives %q to Mycelium.
  - It signs in to %s by itself and never locks, so anyone who can touch it can use it.
  - Automatic login requires FileVault to be off.
  - Mycelium changes its settings, updates and restarts it without asking.
  - Spotlight stops indexing the worker's storage volume, so searches there find nothing.
  - Mycelium turns down sound that macOS controls.
Use it only on a Mac nobody works on. Undo later with: myce dedicate --undo

%s
Type the computer's name to continue: `, computer, u.Username, openApps())
	if answer, err := in.ReadString('\n'); err != nil || !sameName(answer, computer) {
		return errors.New("the name did not match; nothing was changed")
	}
	fmt.Fprintf(tty, "\nPassword for %s: ", u.Username)
	password, err := hidden(tty, in)
	if err != nil {
		return err
	}
	admin := exec.CommandContext(ctx, "/usr/bin/sudo", "-k", "-S", "-p", "", "-v")
	admin.Stdin = strings.NewReader(password + "\n")
	if err := admin.Run(); err != nil {
		return errors.New("dedication needs this Mac's administrator password")
	}
	if err := waitForFileVaultOff(ctx, tty); err != nil {
		return err
	}
	request, err := json.Marshal(machine.Request{Password: password,
		Record: machine.Record{User: u.Username, Host: prev.Host, Binary: l.Binary()}})
	if err != nil {
		return err
	}
	n := prev.NodeConfig
	if prev.Host == "" {
		n = join.setup.Node
	}
	err = finishLocalSetup(ctx, func(ctx context.Context) error {
		if err := machine.CheckWorkerBuild(l.Binary(), fresh); err != nil {
			return err
		}
		if _, err := os.Stat(l.Binary()); fresh && errors.Is(err, os.ErrNotExist) {
			if err := ensureSelf(ctx, l.Binary()); err != nil {
				return err
			}
		}
		if err := elevateWith(ctx, password, request, stdout, stderr, self, "install"); err != nil {
			return err
		}
		return walk(ctx, tty)
	}, func(ctx context.Context) error {
		return checkLockedPayload(ctx, l, n, tty)
	}, func(ctx context.Context) error {
		if prev.Host == "" {
			fmt.Fprintln(tty, "Joining the fleet...")
			if err := join.run(ctx, stdout, stderr); err != nil {
				fmt.Fprintln(tty, "Local setup is complete. Run myce dedicate again to finish joining, with a new invite if needed.")
				return err
			}
		} else {
			s := Setup{Layout: l, Node: n}
			// A previous join can have written the identity before launchd
			// accepted the service. Repair the service using that identity.
			if unloaded, _ := l.macServiceUnloaded(ctx); unloaded {
				unlock, err := s.lockWorkerInstall()
				if err != nil {
					return err
				}
				defer unlock()
				if err := s.checkWorkerIdle(ctx); err != nil {
					return err
				}
				if err := s.applyUnit(ctx); err != nil {
					return err
				}
			}
			if err := s.waitForWorker(ctx, tty); err != nil {
				return err
			}
		}
		return elevateWith(ctx, password, nil, stdout, stderr, machine.Helper, "connected")
	})
	if err != nil {
		return err
	}
	return finish(ctx, tty, n, stdout, stderr)
}

// UndoDedicatedWorker runs with the dedication lock held and the helper stopped.
func UndoDedicatedWorker(ctx context.Context, account string, out io.Writer, undo func() error) error {
	u, err := user.Lookup(account)
	if err != nil {
		return err
	}
	return installProbe.undoDedicatedWorker(ctx, Layout{Home: u.HomeDir, OS: "darwin", Role: "worker"}, u, out, undo)
}

func (p workerProbe) undoDedicatedWorker(ctx context.Context, l Layout, u *user.User, out io.Writer, undo func() error) (err error) {
	prev, err := readPrevious(l.Config())
	if err != nil {
		return err
	}
	if prev.StateRoot != "" && prev.StateRoot != l.State() {
		return errors.New("undo requires the Mac worker's standard state directory")
	}
	_, statErr := os.Lstat(l.Unit())
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	domain := "gui/" + u.Uid
	if statErr == nil {
		defer func() {
			restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if unloaded, _ := p.macServiceUnloaded(restartCtx, l.Role, u.Uid); !unloaded {
				return
			}
			if startErr := l.startMacAgent(restartCtx, domain); startErr != nil {
				err = errors.Join(err, fmt.Errorf("could not restart the worker: %w. To start it, run as the worker account: launchctl bootstrap %s \"$HOME/Library/LaunchAgents/local.mycelium.worker.plist\"", startErr, domain))
			} else {
				fmt.Fprintln(out, "Started the Mac worker.")
			}
		}()
	}

	unloaded, noSession := p.macServiceUnloaded(ctx, l.Role, u.Uid)
	if !unloaded && !noSession {
		if err := l.stopMacAgent(ctx, domain); err != nil {
			return err
		}
	}
	lock, err := lockUndoCustody(ctx, l.State(), u)
	if err != nil {
		return fmt.Errorf("could not take worker custody for undo: %w", err)
	}
	defer lock.Close()

	// A new worker may already be waiting for this lock after a login.
	// Check job trees, including legacy agents, without counting that worker.
	if _, noSession := p.macServiceUnloaded(ctx, l.Role, u.Uid); !noSession {
		if err := p.macAgentsIdle(ctx, true, "asuser", u.Uid, "/bin/launchctl", "list"); err != nil {
			return undoJobError(err)
		}
	}
	if err := p.macProcessesIdle(ctx, l, u.Uid, true); err != nil {
		return undoJobError(err)
	}
	return undo()
}

func lockUndoCustody(ctx context.Context, state string, u *user.User) (lock *localfs.HeldLock, err error) {
	if _, err := os.Stat(state); errors.Is(err, os.ErrNotExist) {
		// Setup can be interrupted before join makes this directory.
		if err := Service(ctx, "/usr/bin/sudo", "-n", "-u", "#"+u.Uid, "/bin/mkdir", "-m", "700", "-p", state); err != nil {
			return nil, err
		}
	}
	path := filepath.Join(state, worker.CustodyLockName)
	const flags = unix.O_RDWR | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK
	fd, err := unix.Open(path, flags|unix.O_CREAT|unix.O_EXCL, 0o600)
	created := err == nil
	if errors.Is(err, unix.EEXIST) {
		fd, err = unix.Open(path, flags, 0)
	}
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() {
		if lock == nil {
			_ = f.Close()
		}
	}()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("the worker custody lock is not a regular file")
	}
	if created {
		uid, uidErr := strconv.Atoi(u.Uid)
		gid, gidErr := strconv.Atoi(u.Gid)
		if err := errors.Join(uidErr, gidErr); err != nil {
			return nil, err
		}
		if err := errors.Join(f.Chmod(0o600), f.Chown(uid, gid)); err != nil {
			// Only the file we created could now have incomplete permissions.
			if current, statErr := os.Lstat(path); statErr == nil && os.SameFile(info, current) {
				_ = os.Remove(path)
			}
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := startup.Wait(ctx, "the Mac worker's custody lock", func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return localfs.TryLockCurrent(f)
	}); err != nil {
		return nil, err
	}
	return &localfs.HeldLock{File: f}, nil
}

func undoJobError(err error) error {
	if errors.Is(err, errWorkerBusy) {
		return errors.New("wait until this Mac's Mycelium jobs finish, then retry undo")
	}
	return err
}

func finishLocalSetup(ctx context.Context, apply, check, join func(context.Context) error) error {
	for _, step := range []func(context.Context) error{apply, check, join} {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := step(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

const setupJobWrongAccount = 78

func checkLockedPayload(ctx context.Context, l Layout, n contract.NodeConfig, out io.Writer) error {
	ctx, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	cfg := worker.NativeRuntimeConfig(l.Home, n, true, true)
	cfg.Executable = l.Binary()
	runner := runtime.New(cfg).(*runtime.Runner)
	if err := errors.Join(os.MkdirAll(cfg.PrivateWheelCache, 0o700), os.MkdirAll(env.PublicArchiveRoot(cfg.EnvironmentCache), 0o700)); err != nil {
		return err
	}
	cache := env.NewWithProjectWheels(cfg.EnvironmentCache, files.NewSweeper(files.LentBytes(n.StorageGB)), runner, nil, nil).(*env.Cache)
	if err := cache.PrepareEnvironmentCache(ctx); err != nil {
		return fmt.Errorf("protect the worker's environment cache: %w", err)
	}
	// An interrupted earlier check can leave a lease. Use the same repair
	// the worker runs before advertising its locked accounts.
	repairErr := runner.RepairDarwinJobSlots()
	attempts := filepath.Join(n.StateRoot, "attempts")
	if err := os.MkdirAll(attempts, 0o700); err != nil {
		return err
	}
	root, err := os.MkdirTemp(attempts, "setup-")
	if err != nil {
		return err
	}
	remove := true
	defer func() {
		if remove {
			_ = os.RemoveAll(root)
		}
	}()
	roster, err := runtime.DarwinJobAccountRoster()
	if err != nil {
		return fmt.Errorf("read the locked job account roster: %w", err)
	}
	proc, err := runner.Start(ctx, contract.ProcessSpec{
		Ref:     contract.AttemptRef{Job: filepath.Base(root), Attempt: 1},
		Dirs:    contract.AttemptDirs{Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"), Scratch: filepath.Join(root, "scratch")},
		Command: lockedAccountCheck(roster), PlainPayload: true, Cores: 1,
	})
	if err != nil {
		return fmt.Errorf("launch the local setup job: %w", errors.Join(err, repairErr))
	}
	select {
	case exit := <-proc.Done():
		if exit.Code == setupJobWrongAccount {
			return errors.New("the local setup job ran outside the locked job account pool. Check the protected environment cache and job accounts with myce dedicate --status")
		}
		if exit.Cause != nil {
			return errors.New(exit.Cause.Reason)
		}
		if exit.Code != 0 || exit.Signaled {
			return fmt.Errorf("the local setup job exited with code %d", exit.Code)
		}
		_, err = fmt.Fprintln(out, "This computer ran its local setup job using a locked job account.")
		return err
	case <-ctx.Done():
		remove = false
		if err := proc.Kill(); err != nil {
			return errors.Join(ctx.Err(), err)
		}
		select {
		case <-proc.Done():
			remove = true
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errors.Join(ctx.Err(), errors.New("the local setup job has not confirmed cleanup"))
		}
	}
}

// A setup job under Seatbelt retains the worker's UID. Prove that the actual
// payload switched to one of the administrator's locked accounts.
func lockedAccountCheck(roster string) []string {
	// Read the roster while the payload holds its account lease, so a
	// rotation before the launch cannot make the observed UID look wrong.
	return []string{"/bin/sh", "-ec", `uid=$(/usr/bin/id -u)
if /usr/bin/grep -Fxq "$uid" "$1"; then echo hello; exit 0; fi
exit ` + fmt.Sprint(setupJobWrongAccount), "myce-setup", roster}
}

// FileVault has to be off before setting up an unattended login. Keep the
// same setup session open while a person makes the change in Settings.
func waitForFileVaultOff(ctx context.Context, status io.Writer) error {
	for shown := false; ; {
		// fdesetup exits nonzero when FileVault is off, so read its answer.
		on, err := fileVaultOn(ctx)
		switch {
		case err != nil:
			return err
		case !on:
			return nil
		default:
			if !shown {
				fmt.Fprintln(status, "Turn FileVault off in System Settings > Privacy & Security > FileVault. Setup will continue here when macOS reports it off.")
				_ = exec.CommandContext(ctx, "/usr/bin/open", privacySettings).Run()
				shown = true
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

func fileVaultOn(ctx context.Context) (bool, error) {
	out, err := exec.CommandContext(ctx, "/usr/bin/fdesetup", "isactive").Output()
	switch strings.TrimSpace(string(out)) {
	case "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("could not check whether FileVault is off: %v", err)
	}
}

func hostState(ctx context.Context, c *client.Client, host string) (contract.HostState, error) {
	var st contract.HostState
	err := c.Call(ctx, http.MethodGet, "/api/hosts/"+url.PathEscape(host)+"/maintenance", nil, &st)
	return st, err
}

func sharedHost(st contract.HostState) string {
	if st.Role != "node" || st.InteractiveReserveGB != 0 {
		return "the fleet lists this Mac as " + cmpOr(st.Role, "a machine with no role") + ", so other things may run here; myce dedicate refuses it"
	}
	return ""
}

// openApps lists running apps that didn't come with macOS, as a last hint
// that this is the wrong Mac.
func openApps() string {
	out, _ := exec.Command("/usr/bin/lsappinfo", "list").Output()
	var names []string
	for _, line := range strings.Split(string(out), "\n") {
		if _, path, ok := strings.Cut(line, `bundle path="/Applications/`); ok {
			name, _, _ := strings.Cut(path, ".app")
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
	}
	if len(names) == 0 {
		return ""
	}
	return "\nOpen right now: " + strings.Join(names, ", ") + "\n"
}

func sameName(answer, computer string) bool {
	plain := strings.NewReplacer("’", "'", "‘", "'")
	return computer != "" && plain.Replace(strings.TrimSpace(answer)) == plain.Replace(computer)
}

// notDedicated names what marks this Mac as one somebody uses.
func notDedicated(n contract.NodeConfig, laptop bool) string {
	switch {
	case laptop:
		return "this is a laptop, which its owner carries and uses; myce dedicate refuses it"
	case n.Personal || n.PersonalApp:
		return "this Mac joined as someone's own machine; uninstall that worker before dedicating it"
	case n.Role != "" && n.Role != "node":
		return "this Mac's worker is installed as " + n.Role + ", so other things run here; myce dedicate refuses it"
	}
	return ""
}

// walk shows the steps only a person can do, one at a time, and moves on
// when macOS reports each one done.
func walk(ctx context.Context, tty io.Writer) error {
	shown := ""
	tick := time.NewTicker(2 * time.Second)
	defer tick.Stop()
	fmt.Fprintln(tty, "\nChecking this Mac...")
	for step := 1; ; {
		s, err := machine.ReadStatus()
		if err == nil {
			var next *machine.Finding
			for i := range s.Findings {
				if s.Findings[i].State == machine.Person {
					next = &s.Findings[i]
					break
				}
			}
			if next == nil {
				for _, f := range s.Findings {
					if f.State == machine.Note {
						fmt.Fprintf(tty, "\nNote: %s\n", f.Detail)
					}
					if f.State == machine.Failed {
						return fmt.Errorf("could not set %s: %s", f.Name, f.Detail)
					}
				}
				return nil
			}
			if next.Name != shown {
				fmt.Fprintf(tty, "\nStep %d. %s\n        %s\n        Waiting...\n", step, next.Name, next.Person)
				if next.Pane != "" {
					_ = exec.CommandContext(ctx, "/usr/bin/open", next.Pane).Run()
				}
				shown = next.Name
				step++
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		if err == nil { // the first check is still running until it reports
			_ = exec.CommandContext(ctx, "/usr/bin/sudo", "-n", "/bin/launchctl", "kickstart", "system/local.mycelium.machine").Run()
		}
	}
}

// finish restarts for the settings that need it. The helper can't ask the
// queue yet on a new Mac: macOS still blocks it until this restart.
func finish(ctx context.Context, tty io.Writer, n contract.NodeConfig, stdout, stderr io.Writer) error {
	if !strings.Contains(machine.Care(), "restart") {
		_, err := fmt.Fprintln(tty, "\nDone. This Mac needs nobody from here on.")
		return err
	}
	c, err := client.FromInstalled("")
	if err != nil {
		return err
	}
	fmt.Fprintln(tty, "\nWaiting for running jobs, then restarting once. This Mac needs nobody after that: unplug the display and keyboard whenever you like.")
	if err := machine.Hold(ctx, c, n.Host); err != nil {
		return err
	}
	return elevate(ctx, stdout, stderr, machine.Helper, "restart")
}

func elevate(ctx context.Context, stdout, stderr io.Writer, exe, action string) error {
	cmd := exec.CommandContext(ctx, "/usr/bin/sudo", exe, machine.Command, action)
	if action == "release" {
		// Let sudo forward cancellation so undo can finish service recovery.
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	return cmd.Run()
}

// elevateWith sends the password and the request on standard input. sudo
// takes the first line only when it needs one; the helper reads the last.
func elevateWith(ctx context.Context, password string, request []byte, stdout, stderr io.Writer, exe, action string) error {
	in := io.MultiReader(strings.NewReader(password+"\n"), strings.NewReader(string(request)+"\n"))
	cmd := exec.CommandContext(ctx, "/usr/bin/sudo", "-S", "-p", "", exe, machine.Command, action)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, stdout, stderr
	return cmd.Run()
}

// hidden reads one line without showing it.
func hidden(tty *os.File, in *bufio.Reader) (string, error) {
	fd := int(tty.Fd())
	old, err := unix.IoctlGetTermios(fd, unix.TIOCGETA)
	if err != nil {
		return "", err
	}
	quiet := *old
	quiet.Lflag &^= unix.ECHO
	if err := unix.IoctlSetTermios(fd, unix.TIOCSETA, &quiet); err != nil {
		return "", err
	}
	defer unix.IoctlSetTermios(fd, unix.TIOCSETA, old)
	line, err := in.ReadString('\n')
	fmt.Fprintln(tty)
	return strings.TrimRight(line, "\r\n"), err
}
