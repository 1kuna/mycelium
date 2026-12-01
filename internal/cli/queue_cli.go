package cli

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) parentContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return myce.ContextUntilParentExit(ctx, a.parentPID, time.Second, os.Getppid)
}

func (a CLI) connect(options Authority) (Connection, error) {
	if options.Token == "" {
		options.Token = os.Getenv("MYCE_TOKEN")
	}
	auth := myce.ClientAuthority{Config: options.Config, Joining: options.Joining}
	if options.Owner {
		client, err := auth.OwnerClient(options.Address, options.Token)
		return Connection{Client: client}, err
	}
	if options.ForegroundWorker && options.Config == "" && (options.Token != "" || options.Joining != "") {
		address, token := options.Address, options.Token
		if options.Joining != "" {
			invite, err := myce.ReadInvitation(options.Joining)
			if err != nil {
				return Connection{}, err
			}
			if !options.ExplicitAddress {
				address = invite.Address
			}
			client, err := invite.Client(address)
			return Connection{Client: client}, err
		}
		if address == "" {
			address = "http://127.0.0.1:7331"
		}
		return Connection{Client: myce.Client{URL: address, Token: token}}, nil
	}
	client, err := auth.Client(options.Address, options.Token)
	var local *myce.CompactLocal
	if a.localStatus {
		if runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(auth.Joining) {
			fmt.Fprintln(a.Err, myce.JoiningLocalNetworkHint)
		}
		if err == nil {
			local = localStatus(auth, client)
		}
	}
	return Connection{Client: client, Local: local, Worker: auth.WorkerName}, err
}

// localStatus tells a local reader, such as the macOS menu-bar app, which queue
// serves the status page at its root and which host this machine's installed
// worker reports as. The CLI fills it; the queue never does. No credential.
func localStatus(authority myce.ClientAuthority, client myce.Client) *myce.CompactLocal {
	local := &myce.CompactLocal{}
	if !strings.Contains(client.URL, ",") {
		local.Queue = strings.TrimRight(client.URL, "/")
	}
	if authority.Config != "" {
		if c, err := myce.ReadServiceConfig(authority.Config); err == nil && c.Role == "worker" {
			local.Host = c.HostID
		}
	}
	return local
}
