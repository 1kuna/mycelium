package main

import (
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func runCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	command := queueCLI(out, errOut, false)
	parent := os.Getppid()
	command.ParentContext = func(ctx context.Context) (context.Context, context.CancelFunc) {
		return waitParentContext(ctx, parent, time.Second, os.Getppid)
	}
	command.RunEntry = func(ctx context.Context, req cli.RunEntry) error {
		// Detached submissions wake their submitter by default (MY-52).
		// A foreground waiter already returns the result.
		if !req.NotifySet && req.Notify == "" && !req.Wait {
			req.Notify = harnessWakeDefault
		}
		overrides := profileOverrides{
			Foreground: req.Wait, Platform: req.Platform, Supersedes: req.Supersedes,
			Class: req.Class, Deadline: req.Deadline,
		}
		submit := func(receipt io.Writer) error {
			if req.Profile == "" {
				return runAdapter(ctx, req.Adapter, req.Entry, req.Args, req.Inputs, req.Key, req.Notify, req.Config, req.Joining, req.Address, req.Token, receipt, errOut, overrides)
			}
			return runProfile(ctx, req.Profile, req.Args, req.Inputs, req.Key, req.Notify, req.Config, req.Joining, req.Address, req.Token, receipt, errOut, overrides)
		}
		if req.Wait {
			return runReceiptWait(ctx, submit, parent, req.OutDir, req.Config, req.Joining, req.Address, req.Token, out, errOut)
		}
		return submit(out)
	}
	_, err := command.Dispatch(ctx, "run", args)
	return err
}

// Reuse installed trust even when credentials are supplied explicitly. A queue override
// changes only the endpoint, never removes installed trust.
func runClient(config, joining, address, token string) (myce.Client, error) {
	authority := runAuthority{Config: config, Joining: joining}
	return authority.client(address, token)
}

// Retain only private authority references for detached observers, never credentials.
// Both foreground and detached clients resolve through this same implementation.
type runAuthority struct {
	Config, Joining string
	workerName      string
}

func (authority *runAuthority) client(address, token string) (myce.Client, error) {
	client, err := authority.resolve(address, token)
	if err != nil {
		return client, err
	}
	// A dev session's token reaches only its own queue, and its queue receives
	// only that token (#1270). Neither fleet nor dev authority crosses over.
	if queue, token, ok := devSessionQueue(); ok && queue != "" && token != "" && (client.Token == token) != (strings.TrimRight(client.URL, "/") == queue) {
		if client.HTTP != nil {
			client.HTTP.CloseIdleConnections()
		}
		return myce.Client{}, errors.New("inside myce dev, commands use only the dev session queue and its token")
	}
	return client, nil
}

// devSessionQueue reports a `myce dev -- COMMAND` session and the queue it
// exported. Detached observers keep only the marker and carry their own
// registered dev authority.
func devSessionQueue() (queue, token string, ok bool) {
	if os.Getenv("MYCE_DEV_SESSION_ROOT") == "" {
		return "", "", false
	}
	return strings.TrimRight(os.Getenv("MYCE_QUEUE"), "/"), os.Getenv("MYCE_TOKEN"), true
}

func (authority *runAuthority) resolve(address, token string) (myce.Client, error) {
	if path := os.Getenv("MYCE_PROJECT_TOKEN_FILE"); path != "" {
		var err error
		token, err = readScopedCredentialFile(path)
		if err != nil {
			return myce.Client{}, err
		}
	}
	if myce.IsScopedQueueCredential(token) {
		// An explicitly scoped client must never fall back to an installed
		// joining file, which carries fleet authority.
		if address == "" {
			return myce.Client{}, errors.New("set MYCE_QUEUE when using a scoped queue credential")
		}
		if strings.Contains(address, ",") {
			client, err := myce.NewMultiEndpointClient(address, token)
			return client.WithProgressWatch(), err
		}
		u, err := url.Parse(address)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
			u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return myce.Client{}, errors.New("queue must be an HTTP(S) URL without credentials, query or fragment")
		}
		return myce.Client{URL: address, Token: token}.WithProgressWatch(), nil
	}
	config, joining := authority.Config, authority.Joining
	explicitAddress := address != ""
	if strings.Contains(address, ",") {
		if _, _, dev := devSessionQueue(); joining != "" || dev {
			return myce.Client{}, errors.New("a queue endpoint list requires fleet credentials outside joining or dev authority")
		}
		if config == "" && token != "" {
			client, err := myce.NewMultiEndpointClient(address, token)
			return client.WithProgressWatch(), err
		}
	}
	if queue, sessionToken, ok := devSessionQueue(); ok && config == "" && joining == "" {
		// The dev session outranks installed fleet authority: never read the
		// installed config, joining file or fleet token here (#1270).
		if address == "" {
			address = queue
		}
		if token == "" {
			token = sessionToken
		}
	} else if config != "" || joining == "" {
		paths := []string{config}
		if config == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return myce.Client{}, err
			}
			paths = []string{filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json"), filepath.Join(home, ".local", "share", "mycelium", "queue", "config.json")}
		}
		var saved myce.ServiceConfig
		for i, path := range paths {
			c, err := myce.ReadServiceConfig(path)
			if err == nil {
				saved = c
				if c.Role == "worker" {
					authority.workerName = c.Name
				}
				authority.Config, err = filepath.Abs(path)
				if err != nil {
					return myce.Client{}, err
				}
				break
			}
			if config == "" && token != "" && os.IsNotExist(err) {
				continue // Explicit credentials still support an uninstalled dev client.
			}
			if !os.IsNotExist(err) || i == len(paths)-1 {
				return myce.Client{}, errors.New("cannot read installed config; use --config, --joining-file or MYCE_QUEUE/MYCE_TOKEN")
			}
		}
		if joining == "" {
			joining = saved.JoiningFile
		}
		if joining == "" && token == "" {
			var err error
			if saved.EnvironmentFile != "" {
				var queue string
				token, queue, err = myce.ReadFleetEnvironment(saved.EnvironmentFile)
				if address == "" {
					address = queue
				}
			} else {
				token, err = myce.ReadServiceToken(saved)
			}
			if err != nil {
				return myce.Client{}, errors.New("cannot read installed queue credentials")
			}
		}
		if address == "" {
			address = saved.Queue
		}
	}
	if joining != "" {
		if strings.Contains(address, ",") {
			return myce.Client{}, errors.New("a queue endpoint list requires fleet credentials outside joining or dev authority")
		}
		var err error
		authority.Joining, err = filepath.Abs(joining)
		if err != nil {
			return myce.Client{}, err
		}
		invitation, err := myce.ReadInvitation(authority.Joining)
		if err != nil {
			return myce.Client{}, errors.New("cannot read private joining authority")
		}
		if !explicitAddress {
			saved := invitation.SavedJoiningAddress(authority.Joining)
			if address == "" || saved != invitation.Address {
				address = saved
			}
		}
		client, err := invitation.Client(address)
		return client.WithProgressWatch(), err
	}
	if address == "" {
		address = "http://127.0.0.1:7331"
	}
	if strings.Contains(address, ",") {
		// An installed fleet environment can list the shared queue members.
		client, err := myce.NewMultiEndpointClient(address, token)
		return client.WithProgressWatch(), err
	}
	u, err := url.Parse(address)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return myce.Client{}, errors.New("queue must be an HTTP(S) URL without credentials, query or fragment")
	}
	if token == "" {
		return myce.Client{}, errors.New("queue credential is missing")
	}
	// Queue progress, not a fixed timeout, bounds each control call (#1016).
	return myce.Client{URL: address, Token: token}.WithProgressWatch(), nil
}
