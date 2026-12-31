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
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/machine"
	"mycelium/v7/runtime"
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
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return errors.New("myce dedicate needs a person at a terminal")
	}
	defer tty.Close()
	in := bufio.NewReader(tty)
	if undo {
		return elevate(ctx, stdout, stderr, machine.Helper, "release")
	}
	l, err := localLayout("", "worker")
	if err != nil {
		return err
	}
	prev, err := readPrevious(l.Config())
	if err != nil {
		return err
	}
	if reason := notDedicated(prev.NodeConfig, laptop()); reason != "" {
		return errors.New(reason)
	}
	var join workerJoin
	if prev.Host == "" {
		join, err = planJoin(args, stderr)
		if err != nil {
			return err
		}
	} else if len(args) != 0 {
		return errors.New("this Mac has already joined: run myce dedicate without join options")
	}
	if err := machine.CheckJobAccounts(os.Getuid()); err != nil {
		return err
	}
	accounts, err := runtime.DarwinJobAccountUIDs()
	if err != nil {
		return fmt.Errorf("read the locked job account roster: %w", err)
	}
	// The queue can mark a machine as shared after it joined, which its own
	// configuration doesn't show. Without an answer, don't guess.
	if prev.Host != "" {
		l.explainLocalNetwork(stderr)
		c, err := client.FromInstalled(l.Config())
		if err != nil {
			return err
		}
		st, err := hostState(ctx, c, prev.Host)
		if err != nil {
			return fmt.Errorf("could not ask the queue whether somebody uses this Mac: %w", err)
		}
		if reason := sharedHost(st); reason != "" {
			return errors.New(reason)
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
  - Spotlight stops indexing its disks, so searches there find nothing.
  - Mycelium turns down sound that macOS controls.
Use it only on a Mac nobody works on. Undo later with: myce dedicate --undo

%s
Type the computer's name to continue: `, computer, u.Username, openApps())
	if answer, err := in.ReadString('\n'); err != nil || !sameName(answer, computer) {
		return errors.New("the name did not match; nothing was changed")
	}
	if prev.Host == "" {
		fmt.Fprintln(tty, "Joining the fleet...")
		if err := join.run(ctx, stdout, stderr); err != nil {
			return err
		}
	}
	if err := waitForFileVaultOff(ctx, tty); err != nil {
		return err
	}
	n, err := client.ReadInstalled(l.Config())
	if err != nil {
		return err
	}
	fmt.Fprintf(tty, "\nPassword for %s: ", u.Username)
	password, err := hidden(tty, in)
	if err != nil {
		return err
	}
	request, err := json.Marshal(machine.Request{Password: password,
		Record: machine.Record{User: u.Username, Host: n.Host, Binary: l.Binary()}})
	if err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if err := elevateWith(ctx, password, request, stdout, stderr, self, "install"); err != nil {
		return err
	}
	if err := walk(ctx, tty); err != nil {
		return err
	}
	if err := (Setup{Layout: l, Node: n}).checkSetupCommand(ctx, tty, lockedAccountCheck(accounts), true); err != nil {
		return err
	}
	return finish(ctx, tty, n, stdout, stderr)
}

// A setup job under Seatbelt retains the worker's UID. Prove that the actual
// payload switched to one of the administrator's locked accounts.
func lockedAccountCheck(accounts []uint32) []string {
	command := []string{"/bin/sh", "-ec", `uid=$(/usr/bin/id -u)
for expected do
	if [ "$uid" = "$expected" ]; then echo hello; exit 0; fi
done
exit ` + strconv.Itoa(setupJobWrongAccount), "myce-setup"}
	for _, uid := range accounts {
		command = append(command, strconv.FormatUint(uint64(uid), 10))
	}
	return command
}

// FileVault has to be off before setting up an unattended login. Keep the
// same setup session open while a person makes the change in Settings.
func waitForFileVaultOff(ctx context.Context, status io.Writer) error {
	for shown := false; ; {
		// fdesetup exits nonzero when FileVault is off, so read its answer.
		out, err := exec.CommandContext(ctx, "/usr/bin/fdesetup", "isactive").Output()
		switch strings.TrimSpace(string(out)) {
		case "false":
			return nil
		case "true":
			if !shown {
				fmt.Fprintln(status, "Turn FileVault off in System Settings > Privacy & Security > FileVault. Setup will continue here when macOS reports it off.")
				_ = exec.CommandContext(ctx, "/usr/bin/open", privacySettings).Run()
				shown = true
			}
		default:
			return fmt.Errorf("could not check whether FileVault is off: %v", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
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
