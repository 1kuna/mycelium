package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func queueCLI(out, errOut io.Writer, status bool) cli.CLI {
	return cli.CLI{ReadSpec: readJobSpec, In: os.Stdin, Out: out, Err: errOut, Open: func(options cli.Authority) (cli.Connection, error) {
		if options.Owner {
			client, err := (clientFlags{&options.Config, &options.Joining, &options.Address, &options.Token}).ownerClient()
			return cli.Connection{Client: client}, err
		}
		if options.ForegroundWorker && options.Config == "" && (options.Token != "" || options.Joining != "") {
			address, token := options.Address, options.Token
			if options.Joining != "" {
				invite, err := myce.ReadInvitation(options.Joining)
				if err != nil {
					return cli.Connection{}, err
				}
				if !options.ExplicitAddress {
					address = invite.Address
				}
				client, err := invite.Client(address)
				return cli.Connection{Client: client}, err
			}
			if address == "" {
				address = "http://127.0.0.1:7331"
			}
			return cli.Connection{Client: myce.Client{URL: address, Token: token}}, nil
		}
		auth := runAuthority{Config: options.Config, Joining: options.Joining}
		client, err := auth.client(options.Address, options.Token)
		var local *myce.CompactLocal
		if status {
			if runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(auth.Joining) {
				fmt.Fprintln(errOut, myce.JoiningLocalNetworkHint)
			}
			if err == nil {
				local = localStatus(auth, client)
			}
		}
		return cli.Connection{Client: client, Local: local, Worker: auth.workerName}, err
	}}
}

// localStatus tells a local reader, such as the macOS menu-bar app, which queue
// serves the status page at its root and which host this machine's installed
// worker reports as. The CLI fills it; the queue never does. No credential.
func localStatus(authority runAuthority, client myce.Client) *myce.CompactLocal {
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
