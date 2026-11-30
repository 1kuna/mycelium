package main

import (
	"fmt"
	"io"
	"runtime"
	"strings"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func queueCLI(out, errOut io.Writer, status bool) cli.CLI {
	return cli.CLI{ReadSpec: readJobSpec, Out: out, Err: errOut, Open: func(options cli.Authority) (cli.Connection, error) {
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
		return cli.Connection{Client: client, Local: local}, err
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
