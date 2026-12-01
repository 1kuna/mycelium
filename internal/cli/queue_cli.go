package cli

import (
	"context"
	"fmt"
	"os"
	"runtime"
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
		client, err := myce.ForegroundWorkerClient(options.Address, options.Token, options.Joining, options.ExplicitAddress)
		return Connection{Client: client}, err
	}
	client, err := auth.Client(options.Address, options.Token)
	var local *myce.CompactLocal
	if a.localStatus {
		if runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(auth.Joining) {
			fmt.Fprintln(a.Err, myce.JoiningLocalNetworkHint)
		}
		if err == nil {
			local = auth.StatusLocal(client.URL)
		}
	}
	return Connection{Client: client, Local: local, Worker: auth.WorkerName}, err
}
