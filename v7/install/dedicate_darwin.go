package install

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/machine"
)

const dedicateUsage = "usage: myce dedicate [--ticket CODE --queue URL ...] | --status | --undo"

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
	if out, _ := exec.Command("/usr/bin/fdesetup", "isactive").Output(); strings.TrimSpace(string(out)) != "false" {
		return errors.New("FileVault is on, so this Mac would stop at a password screen after every restart. Turn it off in System Settings > Privacy & Security > FileVault, then run myce dedicate again")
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
  - Its disk is not encrypted.
  - Mycelium changes its settings, updates and restarts it without asking.
Use it only on a Mac nobody works on. Undo later with: myce dedicate --undo

Type the computer's name to continue: `, computer, u.Username)
	if answer, err := in.ReadString('\n'); err != nil || !sameName(answer, computer) {
		return errors.New("the name did not match; nothing was changed")
	}
	if prev.Host == "" {
		if len(args) == 0 {
			return errors.New("this Mac has not joined yet: add the --queue and --ticket from myce invite")
		}
		fmt.Fprintln(tty, "Joining the fleet...")
		if err := joinCmd(ctx, args, stdout, stderr); err != nil {
			return err
		}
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
		Record: machine.Record{User: u.Username, Host: n.Host, Binary: l.Binary(), Slots: machine.Slots()}})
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
	return finish(ctx, tty, n, stdout, stderr)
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
