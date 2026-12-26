package install

import (
	"bufio"
	"context"
	_ "embed"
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

//go:embed dedicate-linux.sh
var linuxCare string

func linuxEligible(n contract.NodeConfig, st contract.HostState, portable bool) error {
	if portable || n.Personal || n.PersonalApp || n.Here || n.WSLDistro != "" || (n.Role != "" && n.Role != "node") || st.Role != "node" || st.InteractiveReserveGB != 0 || st.Machine != n.Host || n.Host == "" {
		return errors.New("dedication requires a joined, non-personal Linux node with no shared profile")
	}
	return nil
}

func trialReady(st contract.HostState) error {
	if st.Off != "kernel trial" || !st.Quiescent || len(st.Running) != 0 || st.BuildCleanup != nil {
		return errors.New("need a fresh empty worker under the kernel trial hold: myce host off HOST --wait --reason 'kernel trial'")
	}
	return nil
}

func dedicateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: myce dedicate [--status | --undo | --trial KERNEL]"
	action := "install"
	var kernel string
	if len(args) == 2 && args[0] == "--trial" {
		action, kernel = "stage", args[1]
	} else if len(args) > 1 {
		return errors.New(usage)
	}
	if len(args) == 1 {
		switch args[0] {
		case "--help", "-h":
			fmt.Fprintln(stdout, usage)
			return flag.ErrHelp
		case "--status":
			s := machine.Care()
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
			if err := linuxEligible(n, st, laptop()); err != nil {
				return err
			}
			if action == "stage" {
				q := l
				q.Role = "queue"
				if _, err := os.Stat(q.Config()); !errors.Is(err, os.ErrNotExist) {
					return errors.New("move the queue off this machine before a trial")
				}
				return trialReady(st)
			}
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		name, err := os.Hostname()
		if err != nil || name == "" {
			return errors.New("cannot identify this computer")
		}
		if action == "stage" {
			fmt.Fprintf(tty, "Stage a one-time boot of %q on %q. Verify the saved kernel, recovery access and all non-fleet work first. This does not reboot. Type the computer name to continue: ", kernel, name)
		} else {
			fmt.Fprintf(tty, `Dedicate %q only if nobody uses its screen and it boots without a password.
This prevents sleep, enables one reboot after a panic, and hands unattended
APT installs to the administrator. Schedule drained maintenance for updates.
Check firmware power restore and hardware watchdog coverage separately.
Undo with myce dedicate --undo. After an unclean boot inspect the previous
journal before continuing. This re-arms panic recovery.
Type the computer name to continue: `, name)
		}
		if line, err := bufio.NewReader(tty).ReadString('\n'); err != nil || strings.TrimSpace(line) != name {
			return errors.New("name did not match; nothing changed")
		}
		if err := check(); err != nil {
			return err
		}
	}
	cmd := exec.CommandContext(ctx, "/usr/bin/sudo", "/bin/bash", "-c", linuxCare, "myce-care", action, kernel)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = tty, stdout, stderr
	return cmd.Run()
}
