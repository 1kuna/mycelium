package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	neturl "net/url"
	"os"
	"time"
)

// NodeRuntime starts the foreground worker, queue or disposable dev runtime.
type NodeRuntime struct {
	Queue  QueueServiceConfig
	Worker WorkerStartup
	Dev    DevConfig

	SharedQueueProof                        bool
	EnvironmentFile, ModelFile              string
	GPU, HostID, ExtensionRoot, JobFileRoot string
	Heartbeat, ModelIdle, ModelWait         time.Duration
	EnvironmentLimit                        int64
	Environments, Models                    []string
}

func (opts NodeRuntime) Start(ctx context.Context, command string, positionals int, explicit map[string]bool, out, notice io.Writer) error {
	queue, worker, dev := opts.Queue, opts.Worker, opts.Dev
	w, m := &worker.Worker, &worker.Worker.Machine
	if command == "join" {
		if w.ServiceConfig == nil {
			if dev.MemoryGB != 0 && opts.GPU != "fake" {
				return errors.New("--fake-memory-gb requires --gpu fake")
			}
			m.FreeMemoryGB = dev.MemoryGB
		} else if w.Desktop && w.Laptop {
			return errors.New("installed worker cannot be both a desktop and a laptop")
		}
	}
	if command == "dev" && queue.Token == "" {
		queue.Token = "dev-token"
	}
	if command == "join" {
		var e error
		w.Unit, e = CurrentWorkerUnit(w.Custodian)
		if e != nil {
			return e
		}
		if w.Unit != "" && !ValidWorkerUnit(w.Unit) {
			return errors.New("invalid worker unit")
		}
	}
	if queue.SharedAuthority != "" && command != "queue" || queue.SharedAuthorityPasswordFile != "" && queue.SharedAuthority == "" {
		return errors.New("--shared-authority applies to myce queue; --shared-authority-password-file requires it")
	}
	if opts.SharedQueueProof {
		if command != "queue" && command != "join" {
			return errors.New("--shared-queue-proof requires queue or join")
		}
		hasUnsupported := false
		for name := range explicit {
			switch name {
			case "token", "db", "checkpoints", "shared-queue-proof", "listen", "file-store":
			default:
				hasUnsupported = true
			}
		}
		if !explicit["token"] || queue.Token == "" || queue.ServiceConfigPath != "" || worker.JoiningFile != "" {
			return errors.New("shared queue proof requires an explicit disposable --token and no installed configuration")
		}
		if command == "queue" {
			if hasUnsupported || positionals != 0 || !explicit["db"] || !explicit["checkpoints"] || queue.FileStore == "" {
				return errors.New("shared queue proof uses only --listen, --db, --checkpoints, --file-store and --token, with explicit disposable paths")
			}
			listener, err := net.Listen("tcp", queue.Address)
			if err != nil {
				return err
			}
			defer listener.Close()
			return ServeSharedQueueProof(ctx, listener, SharedQueueMemberConfig{
				Postgres: os.Getenv("MYCE_SHARED_QUEUE_PG_DSN"),
				Database: queue.Database, Checkpoints: queue.Checkpoints, FileStore: queue.FileStore,
				Token: queue.Token, Clock: RealClock{},
			})
		}
		endpoint, err := neturl.Parse(queue.Endpoint)
		if err != nil || endpoint.Scheme != "http" || !net.ParseIP(endpoint.Hostname()).IsLoopback() || w.StateDir == "" {
			return errors.New("shared queue proof worker requires a loopback queue URL and a disposable --state-dir")
		}
	}
	var client Client
	var invitation *Invitation
	if worker.JoiningFile != "" {
		i, e := ReadInvitation(worker.JoiningFile)
		if e != nil {
			return e
		}
		invitation = &i
		queue.Token = i.Token
	}
	if queue.Token == "" {
		return errors.New("set MYCE_TOKEN to the shared fleet token (dev defaults to dev-token)")
	}
	client = Client{URL: queue.Endpoint, Token: queue.Token, SharedQueueProof: opts.SharedQueueProof}
	if invitation != nil && command != "join" {
		address := invitation.Address
		if explicit["queue"] && queue.Endpoint != "" {
			address = queue.Endpoint
		}
		var e error
		client, e = invitation.Client(address)
		if e != nil {
			return e
		}
	}

	mc, err := ReadModels(opts.ModelFile)
	if err != nil {
		return err
	}
	if opts.ModelIdle > 0 {
		mc.Idle = opts.ModelIdle
	}
	if opts.ModelWait > 0 {
		mc.Wait = opts.ModelWait
	}
	hosts, err := ReadHostPolicies(queue.HostConfigPath)
	if err != nil {
		return err
	}
	ec, err := ReadEnvironments(opts.EnvironmentFile)
	if err != nil {
		return err
	}
	switch command {
	case "dev":
		if queue.FileRetention < 0 {
			return errors.New("file-retention must be nonnegative")
		}
		if positionals != 0 {
			return errors.New("unexpected dev arguments; use myce dev clock advance <duration>")
		}
		if dev.MemoryGB == 0 {
			dev.MemoryGB = 64
		}
		dev.ProjectPolicies, err = ReadProjectPolicies(queue.ProjectConfigPath)
		if err != nil {
			return err
		}
		dev.HostPolicies, dev.EnvironmentConfig, dev.ModelConfig = hosts, ec, mc
		dev.Address, dev.Database, dev.Checkpoints, dev.Token = queue.Address, queue.Database, queue.Checkpoints, queue.Token
		dev.GPU, dev.HostID, dev.Environments, dev.Models = opts.GPU, opts.HostID, opts.Environments, opts.Models
		dev.FileStore, dev.FileStoreLimit, dev.FileStoreProductionReserve = queue.FileStore, queue.FileStoreBytes, queue.FileStoreProductionReserve
		dev.FileRetention, dev.NASCheckpoints, dev.OutputDeliveryRoot = queue.FileRetention, explicit["checkpoints"], queue.OutputDeliveryRoot
		dev.ExtensionRoot, dev.JobFileRoot, dev.EnvironmentCacheLimit = opts.ExtensionRoot, opts.JobFileRoot, opts.EnvironmentLimit
		dev.ProductionInfrastructureRetries, dev.Interval = &queue.ProductionRetries, opts.Heartbeat
		return dev.Serve(ctx, out)
	case "queue":
		if positionals != 0 {
			return errors.New("queue accepts flags only")
		}
		queue.NASConfigured = explicit["checkpoints"]
		queue.HostPolicies, queue.Environments, queue.Models = hosts, ec, mc
		return queue.Serve(ctx, out, notice)
	case "join":
		worker.Invitation, worker.QueueAddressExplicit, worker.ExplicitGPUOptions = invitation, explicit["queue"], explicit
		w.ExtensionRoot, w.JobFileRoot, w.EnvironmentLimit = opts.ExtensionRoot, opts.JobFileRoot, opts.EnvironmentLimit
		w.LogRetention, w.SuperviseProcess, w.Interval, w.ModelConfig, w.Client = queue.LogRetention, true, opts.Heartbeat, mc, client
		m.HostID, m.GPU, m.Environments, m.Models = opts.HostID, opts.GPU, opts.Environments, opts.Models
		return worker.Run(ctx, out, notice)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}
