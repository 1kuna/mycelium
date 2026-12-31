package install

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
	"mycelium/v7/worker"
)

// Version is set by the binary so the first registration identifies the build.
var Version = "dev"

// enrolledMarker says beside an app worker's settings that it finished joining.
const enrolledMarker = "personal-enrolled"

// joined reports whether this computer finished joining. Without its settings
// it has no fleet, so a marker that outlived them doesn't count.
func joined(marker string, n contract.NodeConfig) bool {
	_, err := os.Stat(marker)
	return err == nil && n.Queue != ""
}

func personalCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	const usage = "usage: myce personal join|move|discover"
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "--help" || args[0] == "-h" {
		_, err := fmt.Fprintln(stdout, usage)
		return err
	}
	f := flag.NewFlagSet("personal "+args[0], flag.ContinueOnError)
	f.SetOutput(stderr)
	root := f.String("root", "", "stage the installation under this root without loading a service (tests)")
	data := f.String("data", "", "macOS: dedicated worker data directory")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("enter the join code on standard input")
	}
	l, err := localLayout(*root, "worker")
	if err != nil {
		return err
	}
	locked := l.OS == "darwin" && (args[0] == "join" || args[0] == "move")
	if locked {
		unlock, err := (Setup{Layout: l}).lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
	}
	marker := filepath.Join(l.base(), enrolledMarker)
	n, readErr := client.ReadInstalled(l.Config())
	if readErr == nil && !n.PersonalApp {
		return errors.New("this account already hosts a worker managed outside the app")
	}
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return errors.New("the worker installation is unreadable")
	}
	switch args[0] {
	case "discover":
		return discoverFleet(ctx, stdout)
	case "move":
		if !joined(marker, n) {
			return errors.New("join the fleet first")
		}
		return movePersonalData(ctx, l, *data, stderr)
	case "join":
		if joined(marker, n) {
			if l.OS == "darwin" {
				if Ending(l.Config()) {
					return errors.New("this Mac has an unfinished uninstall. Run myce uninstall again before joining")
				}
				if _, err := os.Lstat(l.Unit()); errors.Is(err, os.ErrNotExist) {
					return errors.New("this Mac has an unfinished uninstall. Run myce uninstall again before joining")
				} else if err != nil {
					return err
				}
			}
			return nil
		}
		step := stepWriter(stdout)
		if readErr != nil {
			if l.OS == "darwin" && *data == "" {
				return errors.New("choose a Mac worker data directory")
			}
			code, origin, err := readCode(stdin)
			if err != nil {
				return err
			}
			s, err := Plan(l, contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Personal: true, PersonalApp: true, Path: os.Getenv("PATH")})
			if err != nil {
				return err
			}
			if err := s.checkWorkerIdle(ctx); err != nil {
				return err
			}
			// Check storage before spending the one-use code.
			if *data != "" {
				if err := linkPersonalData(l, *data); err != nil {
					return err
				}
			}
			addr, pin, token, err := claimCode(ctx, code, origin, s.Node.Host, step)
			if err != nil {
				return err
			}
			if err := runStep(step, "install", "Installing the worker", func() error {
				s.Authorize(addr, token, pin)
				if locked {
					return s.apply(ctx, false)
				}
				return s.Apply(ctx)
			}); err != nil {
				return err
			}
			n = s.Node
		} else if err := runStep(step, "install", "Starting the installed worker", func() error {
			s := Setup{Layout: l, Node: n, priorSlice: n.Slice}
			if err := s.checkWorkerIdle(ctx); err != nil {
				return err
			}
			return s.start(ctx)
		}); err != nil {
			return err
		}
		if err := runStep(step, "register", "Registering this machine with the fleet, Off", func() error {
			c, err := client.FromInstalled(l.Config())
			if err != nil {
				return err
			}
			p := probe.Local(n)
			defer p.Close()
			return worker.RegisterOff(ctx, c, p, n, Version)
		}); err != nil {
			return err
		}
		return writeFile(marker, []byte("joined\n"), 0o600)
	}
	return errors.New(usage)
}
