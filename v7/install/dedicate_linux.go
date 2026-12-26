package install

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/machine"
)

func linuxEligible(n contract.NodeConfig, st contract.HostState, portable bool) error {
	if portable || n.Personal || n.PersonalApp || n.Here || n.WSLDistro != "" || (n.Role != "" && n.Role != "node" && n.Role != "services") || (st.Role != "node" && st.Role != "services") || st.InteractiveReserveGB != 0 || st.Machine != n.Host || n.Host == "" {
		return errors.New("dedication requires a joined, non-personal Linux worker with no interactive profile")
	}
	return nil
}

func dedicateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: myce dedicate [--status | --undo]"
	action := "install"
	if len(args) > 1 {
		return errors.New(usage)
	}
	if len(args) == 1 {
		switch args[0] {
		case "--help", "-h":
			fmt.Fprintln(stdout, usage)
			return flag.ErrHelp
		case "--status":
			s := machine.LinuxStatus(ctx)
			if s == "" {
				return errors.New("this machine is not dedicated")
			}
			fmt.Fprintln(stdout, s)
			return nil
		case "--undo":
			action = "undo"
		default:
			return errors.New(usage)
		}
	}
	if os.Geteuid() == 0 {
		return errors.New("run as the worker account; sudo will ask if needed")
	}
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return errors.New("dedication needs a terminal")
	}
	defer tty.Close()
	if action != "undo" {
		l, err := localLayout("", "worker")
		if err != nil {
			return err
		}
		n, err := client.ReadInstalled(l.Config())
		if err != nil {
			return fmt.Errorf("join this worker first: %w", err)
		}
		c, err := client.FromInstalled(l.Config())
		if err != nil {
			return err
		}
		check := func() error {
			var st contract.HostState
			if err := c.Call(ctx, http.MethodGet, "/api/hosts/"+url.PathEscape(n.Host)+"/maintenance", nil, &st); err != nil {
				return err
			}
			return linuxEligible(n, st, laptop())
		}
		if err := check(); err != nil {
			return err
		}
		if err := checkBootServices(ctx); err != nil {
			return err
		}
		name, err := os.Hostname()
		if err != nil || name == "" {
			return errors.New("cannot identify this computer")
		}
		services, err := exec.CommandContext(ctx, "/usr/bin/systemctl", "list-units", "--type=service", "--state=running", "--no-legend", "--plain", "--no-pager").Output()
		if err != nil {
			return fmt.Errorf("list running services: %w", err)
		}
		fmt.Fprintf(tty, "Running services on this Linux machine:\n%s\n", services)
		fmt.Fprintf(tty, `Dedicate %q only if nobody uses its screen and it boots without a password.
It respects vendor update policy, prevents automatic update restarts, holds kernel
and GPU packages out of unattended updates, and sets kernel panic recovery.
It does not enable a freeze watchdog. Undo with myce dedicate --undo.
Type the computer name to continue: `, name)
		if line, err := bufio.NewReader(tty).ReadString('\n'); err != nil || strings.TrimSpace(line) != name {
			return errors.New("name did not match; nothing changed")
		}
		if err := check(); err != nil {
			return err
		}
	}
	cmd := machine.LinuxSetup(ctx, action)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = tty, stdout, stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	if action == "install" {
		fmt.Fprintln(stdout, machine.LinuxStatus(ctx))
	}
	return nil
}

func checkBootServices(ctx context.Context) error {
	ok := func(args ...string) bool { return exec.CommandContext(ctx, "/usr/bin/systemctl", args...).Run() == nil }
	ssh := func(unit string) bool { return ok("is-enabled", unit) && ok("is-active", unit) }
	linger, err := exec.CommandContext(ctx, "/usr/bin/loginctl", "show-user", fmt.Sprint(os.Getuid()), "-p", "Linger", "--value").Output()
	if err != nil || strings.TrimSpace(string(linger)) != "yes" || !(ssh("ssh.service") || ssh("ssh.socket")) || !ok("--user", "is-enabled", "myce-worker.service") || !ok("--user", "is-active", "myce-worker.service") {
		return errors.New("enable SSH, the worker service and user lingering first")
	}
	return nil
}
