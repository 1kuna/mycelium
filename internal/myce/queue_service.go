package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"time"
)

// QueueServiceConfig contains the foreground queue's startup settings.
type QueueServiceConfig struct {
	Address, Database, Checkpoints, Endpoint, Token                                 string
	FileStore, OutputDeliveryRoot, UploadSpoolDir                                   string
	FileStoreBytes, FileStoreProductionReserve, UploadSpoolBytes                    int64
	IdentityDir, DiscoveryListen, DebugListen, HealthNotify                         string
	ServiceConfigPath, HostConfigPath, ProjectConfigPath                            string
	ReleaseManifest, ReleaseKey, ReleaseURL, ReleaseCA                              string
	SharedAuthority, SharedAuthorityPasswordFile                                    string
	NotifyAllow, RetiredCompletionWebhooks                                          string
	Discovery, NASConfigured, AllowReleaseDowngrade, CommitUnderLock                bool
	FileRetention, LogRetention, HealthStorageDelay, CheckpointExpiryGrace          time.Duration
	ProductionLossTimeout, DeadlineLossTimeout, ExperimentLossTimeout, RestartGrace time.Duration
	ProductionRetries                                                               int

	Probe        MachineProbe
	HostPolicies map[string]HostPolicy
	Environments EnvironmentCatalog
	Models       ModelConfig
}

// Serve runs either the local queue or a shared member until shutdown.
func (c QueueServiceConfig) Serve(ctx context.Context, out, errOut io.Writer) error {
	ctx, stopQueue := context.WithCancel(ctx)
	defer stopQueue()
	notifySocket := os.Getenv("NOTIFY_SOCKET")
	if err := os.Unsetenv("NOTIFY_SOCKET"); err != nil {
		return err
	}
	startupPhase := queueStartupTrace(RealClock{}, log.Printf)
	// Reject invalid admission limits before opening storage and starting
	// background checkpoint preparation.
	if c.UploadSpoolBytes == 0 || c.UploadSpoolBytes < -1 {
		return errors.New("upload-spool-bytes must be positive or -1 for automatic capacity")
	}
	debugListener, debugServer, err := queueDebugListener(c.DebugListen)
	if err != nil {
		return err
	}
	if debugListener != nil {
		defer debugListener.Close()
		defer debugServer.Close()
	}
	if err := CheckQueueGPUDescriptors(); err != nil {
		return err
	}

	if err := PrepareStateRoots(QueueStateRoots(c.Database, c.UploadSpoolDir, c.FileStore, c.IdentityDir, c.Discovery)...); err != nil {
		return err
	}

	if c.HealthStorageDelay <= 0 {
		return errors.New("health-storage-delay must be positive")
	}
	if c.CheckpointExpiryGrace <= 0 {
		return errors.New("checkpoint-expiry-grace must be positive")
	}
	destinations, err := ParseNotifyDestinations(c.NotifyAllow)
	if err != nil {
		return err
	}
	queueOptions := []QueueOption{WithNotifyDestinations(destinations), WithRetiredCompletionWebhooks(c.RetiredCompletionWebhooks), WithCheckpointShards(), WithFileStoreProductionReserve(c.FileStoreProductionReserve), WithFileStore(c.FileStore, c.FileStoreBytes, !c.NASConfigured), WithOutputDeliveryRoot(c.OutputDeliveryRoot), WithHealthStorageDelay(c.HealthStorageDelay), WithCheckpointExpiryGrace(c.CheckpointExpiryGrace)}
	// The single queue applies these settings once. A shared member
	// applies them to the queue that each of its coordinator turns opens.
	configureQueue := func(ctx context.Context, q *Queue, shared bool) (err error) {
		if err = q.ConfigureHealthNotifier(ctx, c.HealthNotify); err != nil {
			return err
		}
		if c.ServiceConfigPath != "" {
			c, e := ReadServiceConfig(c.ServiceConfigPath)
			if e != nil {
				return e
			}
			if e = q.ConfigureFleetService(c); e != nil {
				return e
			}
		}

		if err = q.ConfigureFileRetention(c.FileRetention); err != nil {
			return err
		}
		startupPhase("service_and_retention")
		if c.ReleaseManifest != "" || c.ReleaseKey != "" || c.ReleaseURL != "" || c.ReleaseCA != "" {
			data, e := os.ReadFile(c.ReleaseManifest)
			if e != nil {
				return e
			}
			key, e := ReadReleasePublicKey(c.ReleaseKey)
			if e != nil {
				return e
			}
			var ca []byte
			if c.ReleaseCA != "" {
				ca, e = os.ReadFile(c.ReleaseCA)
				if e != nil {
					return e
				}
			}
			if e = q.ConfigureStartupEnrollmentRelease(data, key, c.ReleaseURL, string(ca), c.AllowReleaseDowngrade); e != nil {
				return e
			}
		}

		if c.NASConfigured && c.Discovery {
			if err = q.ConfigureOnboardingNAS(ctx, c.Probe.OS, c.Probe.Command); err != nil {
				return err
			}
		}
		if !c.NASConfigured {
			if err = os.MkdirAll(c.Checkpoints, 0700); err != nil {
				return err
			}
		}
		if c.HostConfigPath != "" {
			if err = q.ConfigureHosts(c.HostPolicies); err != nil {
				return err
			}
		}
		startupPhase("catalogs_and_host_policy")
		if err = q.ConfigureLogRetention(c.LogRetention); err != nil {
			return err
		}
		startupPhase("log_retention")
		if !shared {
			// A shared member owns one spool across all of its turns.
			if err = q.ConfigureUploadSpool(c.UploadSpoolDir, c.UploadSpoolBytes); err != nil {
				return err
			}
		}
		startupPhase("upload_spool")
		if err = q.ConfigureEnvironments(c.Environments); err != nil {
			return err
		}
		startupPhase("environments")
		if err = q.ConfigureModels(c.Models); err != nil {
			return err
		}
		startupPhase("models")
		if c.ProjectConfigPath != "" {
			policies, e := ReadProjectPolicies(c.ProjectConfigPath)
			if e != nil {
				return e
			}
			if e = q.SeedProjects(policies); e != nil {
				return e
			}
		}
		if err = q.SetProductionInfrastructureRetries(c.ProductionRetries); err != nil {
			return err
		}
		q.SetRestartGrace(c.RestartGrace)
		if err = q.SetLossTimeouts(c.ProductionLossTimeout, c.DeadlineLossTimeout, c.ExperimentLossTimeout); err != nil {
			return err
		}
		startupPhase("policy")
		return nil
	}
	listeners := queueServiceListeners{
		address: c.Address, discovery: c.Discovery, discoveryListen: c.DiscoveryListen,
		identityDir: c.IdentityDir, serviceConfig: c.ServiceConfigPath, db: c.Database,
		notifySocket: notifySocket, out: out, errOut: errOut,
	}
	queueOptions = append([]QueueOption{WithStartupTrace(queueStartupTrace(RealClock{}, log.Printf))}, queueOptions...)
	if c.SharedAuthority != "" {
		if endpoint, err := neturl.Parse(c.Endpoint); err != nil || net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Hostname() == "localhost" {
			return errors.New("a shared queue member needs --queue set to its own address on the local network, which the other members use")
		}
		if debugListener != nil {
			go func() { _ = debugServer.Serve(debugListener) }()
		}
		return serveSharedQueueMember(ctx, SharedQueueMemberConfig{
			Postgres: c.SharedAuthority, PostgresPasswordFile: c.SharedAuthorityPasswordFile,
			Database: c.Database, Checkpoints: c.Checkpoints, FileStore: c.FileStore, Token: c.Token, Clock: RealClock{},
			Endpoint: c.Endpoint, FileStoreBytes: c.FileStoreBytes, UploadSpoolDir: c.UploadSpoolDir, UploadSpoolBytes: c.UploadSpoolBytes,
			Options:   queueOptions,
			Configure: func(ctx context.Context, q *Queue) error { return configureQueue(ctx, q, true) },
			// Members never seed an empty authority: cutover imports first.
			AwaitImport: true,
		}, listeners)
	}
	q, err := Open(c.Database, c.Checkpoints, RealClock{}, queueOptions...)
	if err != nil {
		return err
	}
	defer q.Close()
	startupPhase("load_state")
	if err = configureQueue(ctx, q, false); err != nil {
		return err
	}
	listener, err := listenWithRetry(ctx, c.Address, net.Listen, RealClock{}, startupPause, log.Printf)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}

	defer listener.Close()
	var queueServers []*http.Server
	api := API{Queue: q, Token: c.Token}
	if c.Discovery {
		joining, _, closeJoining, err := listeners.serveJoining(ctx, listener.Addr(), api.HandlerWithJoiningIdentity)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			return err
		}
		defer closeJoining()
		defer q.BeginShutdown()
		queueServers = append(queueServers, joining)
	}
	server := &http.Server{Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second, ConnContext: QueueConnectionContext}
	queueServers = append(queueServers, server)
	errs := make(chan error, 3)
	if debugListener != nil {
		go func() { errs <- debugServer.Serve(debugListener) }()
		fmt.Fprintf(out, "Mycelium queue debug: http://%s\n", debugListener.Addr())
	}
	go func() { errs <- server.Serve(listener) }()
	// Open has already restored restart custody. Periodic diagnostics and
	// retention can run alongside requests as in steady state.
	go func() { errs <- q.Run(ctx) }()
	fmt.Fprintf(out, "Mycelium queue: http://%s\n", listener.Addr())
	startupPhase("listener_ready")
	if err = notifyQueueReady(notifySocket); err == nil {
		select {
		case <-ctx.Done():
		case err = <-errs:
		}
	}
	q.BeginShutdown()
	stopQueue()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(err, q.ShutdownServers(shutdown, queueServers...))
}
