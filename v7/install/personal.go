package install

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
	"mycelium/v7/worker"
)

var invalidAppInvite = errors.New("paste the code from myce invite --app")

func appInvite(origin, pin, ticket string) string {
	query := url.Values{"queue": {origin}, "pin": {pin}, "ticket": {ticket}}
	return "mycelium://join?" + query.Encode()
}

func parseAppInvite(in io.Reader) (origin, pin, ticket string, err error) {
	line, readErr := bufio.NewReader(io.LimitReader(in, 4097)).ReadString('\n')
	if readErr != nil && !errors.Is(readErr, io.EOF) || len(line) > 4096 {
		return "", "", "", invalidAppInvite
	}
	u, err := url.Parse(strings.TrimSpace(line))
	if err != nil || u.Scheme != "mycelium" || u.Host != "join" || u.User != nil || u.Path != "" || u.Fragment != "" {
		return "", "", "", invalidAppInvite
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil || len(q) != 3 || len(q["queue"]) != 1 || len(q["pin"]) != 1 || len(q["ticket"]) != 1 {
		return "", "", "", invalidAppInvite
	}
	origin, pin, ticket = q.Get("queue"), q.Get("pin"), q.Get("ticket")
	addr, err := url.Parse(origin)
	digest, pinErr := hex.DecodeString(pin)
	if err != nil || addr.Scheme != "https" || addr.Hostname() == "" || addr.User != nil ||
		addr.RawQuery != "" || addr.Fragment != "" || addr.Path != "" && addr.Path != "/" ||
		pinErr != nil || len(digest) != 32 || ticket == "" {
		return "", "", "", invalidAppInvite
	}
	return origin, pin, ticket, nil
}

// Version is set by the binary so the first registration identifies the build.
var Version = "dev"

func personalCmd(ctx context.Context, args []string, stdin io.Reader, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: myce personal join|move")
	}
	f := flag.NewFlagSet("personal "+args[0], flag.ContinueOnError)
	f.SetOutput(stderr)
	root := f.String("root", "", "stage the installation under this root without loading a service (tests)")
	data := f.String("data", "", "macOS: dedicated worker data directory")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("paste the invite on standard input")
	}
	l, err := localLayout(*root, "worker")
	if err != nil {
		return err
	}
	marker := filepath.Join(l.base(), "personal-enrolled")
	n, readErr := client.ReadInstalled(l.Config())
	if readErr == nil && !n.PersonalApp {
		return errors.New("this account already hosts a worker managed outside the app")
	}
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		return errors.New("the worker installation is unreadable")
	}
	switch args[0] {
	case "move":
		if _, err := os.Stat(marker); err != nil {
			return errors.New("join the fleet first")
		}
		return movePersonalData(ctx, l, *data)
	case "join":
		if _, err := os.Stat(marker); err == nil {
			return nil
		}
		if readErr != nil {
			if l.OS == "darwin" && *data == "" {
				return errors.New("choose a Mac worker data directory")
			}
			origin, pin, ticket, err := parseAppInvite(stdin)
			if err != nil {
				return err
			}
			s, err := Plan(l, contract.NodeConfig{Roles: []string{"worker"}, Role: "node", Personal: true, PersonalApp: true, Path: os.Getenv("PATH")})
			if err != nil {
				return err
			}
			s.Manual = true
			if err := s.checkWorkerIdle(ctx); err != nil {
				return err
			}
			if *data != "" {
				if err := linkPersonalData(l, *data); err != nil {
					return err
				}
			}
			token, err := redeemAt(ctx, origin, pin, ticket, s.Node.Host)
			if err != nil {
				return err
			}
			s.Authorize(origin, token, pin)
			if err := s.Apply(ctx); err != nil {
				return err
			}
			n = s.Node
		} else {
			s := Setup{Layout: l, Node: n, Manual: true, priorSlice: n.Slice}
			if err := s.checkWorkerIdle(ctx); err != nil {
				return err
			}
			if err := s.start(ctx); err != nil {
				return err
			}
		}
		c, err := client.FromInstalled(l.Config())
		if err != nil {
			return err
		}
		if err := worker.RegisterOff(ctx, c, probe.Local(n), n, Version); err != nil {
			return err
		}
		return writeFile(marker, []byte("joined\n"), 0o600)
	}
	return errors.New("usage: myce personal join|move")
}
