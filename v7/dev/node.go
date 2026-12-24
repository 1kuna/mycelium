package dev

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"sync"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/feedback/state"
	"mycelium/v7/files"
	"mycelium/v7/internal/paged"
	"mycelium/v7/internal/startup"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/pour"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

// The queue and worker assemblies. `myce queue`, `myce join` and `myce dev`
// all build from these, so a dev session runs exactly the pieces the fleet
// runs, with its own clock, inventory, listener and shutdown policy.

// planners are the ways a queue can decide what runs where.
var planners = map[string]func() contract.Planner{"": pour.New, "pour": pour.New, "plan": plan.New}

// QueueConfig is one queue node.
type QueueConfig struct {
	DB          string // the queue database
	FileStore   FileStoreConfig
	Clock       contract.Clock
	Retention   time.Duration // file retention, MY-47's 72 h by default; 0 keeps everything
	NASRoot     string        // shared inputs, when set
	Hook        string        // health hook executable
	Planner     string        // "plan" for the old planner
	RebuildFor  []string      // platforms jobs may be rebuilt for; nil for the default
	RebuildOnly []string      // the only projects whose jobs may be rebuilt; nil for all, empty for none
	Shadow      string        // a planner that decides too, and acts on nothing
	NotifyAllow []string      // receivers besides public HTTPS
	API         api.Options
}

type Authority interface {
	contract.Queue
	files.ColdIndex
	FileReused(context.Context, contract.FileRef) (bool, error)
	RecordStoreRefusal(string, string, string, uint64) error
	PruneRecords(context.Context) error
	Close() error
}

// QueueNode is a running queue authority and its HTTP surface.
type QueueNode struct {
	// Converge runs once a new leader has a quorum for release reads.
	Converge     func(context.Context)
	routes       *memberRoutes
	inputs       func(context.Context, contract.Spec) []error
	cluster      *contract.QueueCluster
	Queue        Authority
	data         *paged.Store
	Blobs        contract.Blobs
	Handler      http.Handler
	cfg          QueueConfig
	backup       *queueBackup
	pressure     <-chan struct{}
	cold         *files.ColdTier
	secondCopies func(context.Context) // drives cold; nil without a NAS
	pictures     *api.Watch            // what the web page draws
	store        *files.Store
	host         string // this machine, as its worker reports its holdings
}

// NewQueue opens the queue database and its configured file store.
func NewQueue(cfg QueueConfig) (*QueueNode, error) {
	newPlanner := planners[cfg.Planner]
	if newPlanner == nil {
		return nil, fmt.Errorf("unknown planner %q: use \"pour\" or \"plan\"", cfg.Planner)
	}
	local := filepath.Dir(cfg.DB)
	var watch func(contract.Snapshot, contract.Plan)
	if cfg.Shadow != "" {
		beside := planners[cfg.Shadow]
		if beside == nil {
			return nil, fmt.Errorf("unknown shadow planner %q: use \"pour\" or \"plan\"", cfg.Shadow)
		}
		watch = (&shadow{planner: beside(), path: filepath.Join(local, "shadow.jsonl")}).watch
	}
	if err := cfg.FileStore.validate(local); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(local, 0o700); err != nil {
		return nil, err
	}
	root, floor := local, uint64(0)
	if cfg.FileStore.Mount == "" {
		floor = cfg.FileStore.MinFreeBytes
		if cfg.FileStore.Root != "" {
			root = cfg.FileStore.Root
		}
	}
	n := &QueueNode{cfg: cfg, pictures: &api.Watch{}}
	host := "queue"
	if cfg.API.Local != nil && cfg.API.Local.Host != "" {
		host = cfg.API.Local.Host
	}
	ctx := context.Background()
	// Placed bytes are indexed so an upload no job names is condemned too.
	// Reused bytes are named again, so retention keeps them for their sender.
	blobs, err := files.OpenStore(root, floor, files.WithPeerToken(cfg.API.Token), files.OnCapacityRefused(func(stage, remedy string, bytes uint64) {
		if _, err := n.publishFile(ctx, fileCall{Method: "refusal", Machine: host, Stage: stage, Remedy: remedy, Bytes: bytes}); err != nil {
			log.Printf("queue: could not record storage refusal: %v", err)
		}
	}), files.OnStored(func(ref contract.FileRef) error {
		_, err := n.publishFile(ctx, fileCall{Method: "stored", Ref: ref})
		return err
	}), files.OnReused(func(ctx context.Context, ref contract.FileRef) (bool, error) {
		return n.publishFile(ctx, fileCall{Method: "reused", Ref: ref})
	}), files.OnExpired(func(ctx context.Context, sha string) (bool, error) {
		if _, ok := n.Queue.(*core.Member); !ok {
			return false, nil
		}
		return n.publishFile(ctx, fileCall{Method: "expired", Ref: contract.FileRef{SHA256: sha}})
	}))
	if err != nil {
		return nil, err
	}
	n.pressure = blobs.Pressure()
	var storeHost string
	var storeVolume func() string
	if cfg.API.Local != nil {
		storeHost = cfg.API.Local.Host
		if vol, err := probe.Volume(root); err == nil {
			storeVolume = func() string { return vol.ID }
		}
	}
	checkInputs := files.CheckInputs(cfg.NASRoot)
	config := core.Config{
		DB: cfg.DB, Clock: cfg.Clock, Blobs: blobs,
		CheckInputs: func(ctx context.Context, s contract.Spec) []error {
			findings := checkInputs(ctx, s)
			refs, err := env.ProjectWheelFiles(s.Environment.LockFile, s.Environment.Files)
			if err != nil {
				return findings // the variant compiler reports malformed wheel plans
			}
			checked := make(map[contract.FileRef]bool, len(refs))
			for _, ref := range refs {
				if checked[ref] {
					continue
				}
				checked[ref] = true
				present, err := blobs.ProjectWheelPresent(s.Project, ref)
				if err != nil {
					return append(findings, &contract.APIError{Status: 503, Code: contract.CodeFileStoreUnavailable,
						Message: "project wheel storage is unavailable"})
				}
				if !present {
					findings = append(findings, &contract.APIError{Status: 400, Code: "job_environment_invalid",
						Message: "upload the project wheel with SHA-256 " + ref.SHA256 + " and the locked size before submitting"})
				}
			}
			return findings
		},
		Planner: newPlanner(), RebuildFor: cfg.RebuildFor, RebuildOnly: cfg.RebuildOnly, Watch: watch, Show: n.pictures.See, Learn: learn.Build, Variants: env.Variants, Register: env.Register, Portability: env.JobPortability,
		LegacyFingerprint: author.LegacyFingerprint,
		FileRetention:     cfg.Retention,
		StoreHost:         storeHost, StoreVolume: storeVolume, StoreDemand: blobs.Demand,
	}
	n.inputs = config.CheckInputs
	q, err := n.openAuthority(ctx, config)
	if err != nil {
		return nil, err
	}
	n.Queue, n.Blobs, n.store, n.host = q, blobs, blobs, host
	if n.routes != nil && n.routes.remoteStore() {
		n.Blobs = remoteBlobs{Blobs: blobs, routes: n.routes}
	}
	budget := files.NewNASCopyBudget(cfg.FileStore.NASCopyBytesPerSecond, cfg.Clock)
	if n.backup != nil {
		n.backup.budget = budget
	}
	if cfg.FileStore.Mount != "" {
		n.cold = blobs.WithColdTier(cfg.FileStore.Root, cfg.FileStore.Mount, cfg.FileStore.MinFreeBytes, q, cfg.Clock, budget)
		if cfg.FileStore.Migrate {
			if err := n.cold.RestoreUploads(); err != nil {
				n.Close()
				return nil, err
			}
		}
	}
	if n.cold != nil {
		pause := filepath.Join(local, "file-store.pause")
		n.secondCopies = func(ctx context.Context) {
			n.cold.Run(ctx, func() bool {
				_, err := os.Stat(pause)
				return !errors.Is(err, os.ErrNotExist)
			})
		}
	}
	if member, ok := q.(*core.Member); ok {
		if err := member.UpgradeLegacyFileSweep(ctx); err != nil {
			return nil, errors.Join(err, n.Close())
		}
	}
	n.Handler = n.HandlerWith(cfg.API)
	return n, nil
}

// HandlerWith is the queue's HTTP surface with o's options, the advice
// functions and the notify allow-list filled in. The queue role uses it to
// add the install handlers, which need the open queue.
func (n *QueueNode) HandlerWith(o api.Options) http.Handler {
	o.Resolve, o.Portability, o.NotifyAllow = env.Resolve, env.Portability, n.cfg.NotifyAllow
	o.Watch = n.pictures
	if n.backup != nil {
		o.QueueBackup = n.backup.health
	}
	if n.cold != nil {
		o.FileCopies = n.cold.Health
	}
	if member, ok := n.Queue.(*core.Member); ok {
		o.WorkerTransfer = member
		o.Cluster = n.cluster
	}
	if q, ok := n.Queue.(*core.Queue); ok {
		o.Queue = contract.QueueID(q.ID())
	}
	if n.routes == nil || !n.routes.remoteStore() {
		o.FeedbackDir = state.InboxDir(n.cfg.DB)
	}
	if q, ok := n.Queue.(interface {
		RecordRetentionHealth() contract.RecordRetentionHealth
	}); ok {
		o.RecordRetention = q.RecordRetentionHealth
	}
	o.Pipeline, _ = n.Queue.(contract.PipelineControl)
	o.CheckinHints, _ = n.Queue.(contract.CheckinHints)
	h := api.Handler(n.Queue, n.Blobs, o)
	if n.routes != nil {
		return n.routes.handler(n, h)
	}
	return h
}

// tickEvery is the driver's period for clocked decisions (loss after a
// machine's allowance, give_up_at, start windows): the queue's own busy
// check-in period, so none is decided more than a period late.
const tickEvery = time.Second

// sweepEvery spaces retention passes. Files are kept 72 hours; freeing
// their bytes up to an hour late costs nothing.
const sweepEvery = time.Hour

// droppedEvery is how soon files go that nobody will want again. Those of a
// copied job hold its memory, and new ones come all the time.
const droppedEvery = time.Minute

// Run drives the queue until ctx ends: the tick loop, the retention sweep
// and the second copies beside it, and completion and health delivery.
func (n *QueueNode) Run(ctx context.Context) error {
	m, ok := n.Queue.(*core.Member)
	if !ok {
		ctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := n.followQueue(ctx, nil); err != nil && !errors.Is(err, context.Canceled) {
				log.Printf("queue: online enrollment stopped: %v", err)
			}
		}()
		err := n.run(ctx, n.Queue)
		cancel()
		<-done
		return err
	}
	m.StartServing()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	failed := make(chan error, 1)
	if n.routes == nil {
		return n.run(ctx, m)
	}
	go func() { failed <- n.routes.serve(ctx); cancel() }()
	for {
		term, err := m.Leadership(m.LeaderTerm())
		if err == nil {
			scope, cancel := context.WithCancel(ctx)
			stop := context.AfterFunc(term, cancel)
			if n.Converge != nil {
				n.Converge(scope)
			}
			err = n.run(scope, m)
			stop()
			cancel()
			if err != nil && term.Err() == nil && ctx.Err() == nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return <-failed
		case <-m.Done():
			return m.Close()
		case <-m.LeadershipChanged():
		}
	}
}

func (n *QueueNode) run(ctx context.Context, delivery contract.Queue) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Shutdown joins delivery and logical retention. Physical cleanup,
	// legacy repair and the cold tier can block in the kernel on a hung mount.
	// Joined results have separate slots so cancellation cannot mix them up.
	failed := make(chan error, 2) // a loop that ended early; never blocks a sender
	var joined sync.WaitGroup
	var deliverErr, sweepErr error
	loop := func(dst *error, run func() error) {
		joined.Add(1)
		go func() {
			defer joined.Done()
			if *dst = run(); *dst != nil {
				failed <- *dst
			}
		}()
	}
	loop(&deliverErr, func() error {
		return wrapLoop("delivery", api.Deliver(ctx, delivery, n.cfg.Hook, n.cfg.NotifyAllow, n.cfg.Clock))
	})
	loop(&sweepErr, func() error { return wrapLoop("retention sweep", n.sweep(ctx)) })
	if member, ok := delivery.(*core.Member); ok {
		go n.reclaimFiles(ctx, member)
		if n.routes == nil {
			go n.reconcileLegacyReplacements(ctx, member)
		}
		joined.Add(1)
		go func() {
			defer joined.Done()
			member.RunFileRetention(ctx)
		}()
	}
	joined.Add(1)
	go func() {
		defer joined.Done()
		n.pruneRecords(ctx)
	}()
	if n.routes == nil || !n.routes.remoteStore() {
		n.store.KeepCopies(ctx, n.host, n.Queue.OldestFiles)
	}
	if n.secondCopies != nil {
		go n.secondCopies(ctx)
	}
	if n.backup != nil {
		go n.backup.run(ctx)
	}
	// Stop on a corrupt database. The restart checks it all again, and
	// refuses to open until it is restored.
	var damaged <-chan struct{}
	queue, plain := n.Queue.(*core.Queue)
	if plain {
		damaged = queue.Damaged()
	}
	clock := n.cfg.Clock
	for {
		select {
		case <-damaged:
			return queue.DamageErr()
		case <-ctx.Done():
			joined.Wait()
			return errors.Join(deliverErr, sweepErr)
		case err := <-failed:
			if ctx.Err() == nil {
				return err
			}
		case <-clock.After(tickEvery):
			// A tick is periodic and idempotent: a failed one is retried by
			// the next instead of taking the queue down.
			if err := n.Queue.Tick(ctx); err != nil && ctx.Err() == nil {
				log.Printf("queue: tick failed, retrying: %v", err)
			}
		}
	}
}

// sweep runs the retention sweep outside the queue lock.
func (n *QueueNode) sweep(ctx context.Context) error {
	// A member scans the file inventory in an ordered decision. Give
	// returning workers the first round before regular retention starts.
	first := time.Duration(0)
	if _, member := n.Queue.(*core.Member); member {
		first = sweepEvery
	}
	var dropped <-chan struct{}
	if q, ok := n.Queue.(*core.Queue); ok {
		dropped = q.FilesDropped()
	}
	var soon <-chan time.Time
	for next := n.cfg.Clock.After(first); ; {
		retention := n.cfg.Retention
		select {
		case <-ctx.Done():
			return nil
		case <-next:
			next = n.cfg.Clock.After(sweepEvery)
		case <-n.pressure:
		case <-dropped:
			if soon == nil { // more will follow while a copied job runs
				soon = n.cfg.Clock.After(droppedEvery)
			}
			continue
		case <-soon:
			soon, retention = nil, 0
		}
		if err := files.Sweep(ctx, n.Queue, n.Blobs, retention, n.cfg.Clock); err != nil {
			if ctx.Err() == nil {
				log.Printf("queue: file retention: %v", err)
			}
		}
	}
}

// Physical cleanup is independent of logical expiry and the leader's
// writer. The next pass retries durable obligations left by failed unlinks.
func (n *QueueNode) reclaimFiles(ctx context.Context, member *core.Member) {
	for ctx.Err() == nil {
		if err := member.ReclaimFiles(ctx, n.removeFenced); err != nil && ctx.Err() == nil {
			log.Printf("queue: file reclaim: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-member.FileReclaimWake():
		case <-n.cfg.Clock.After(sweepEvery):
		}
	}
}

func (n *QueueNode) reconcileLegacyReplacements(ctx context.Context, member *core.Member) {
	for ctx.Err() == nil {
		if err := member.ReconcileLegacyReplacements(ctx); err != nil && ctx.Err() == nil {
			log.Printf("queue: legacy file reconciliation deferred: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-n.cfg.Clock.After(sweepEvery):
		}
	}
}

// pruneRecords expires queue records past retention (core.RecordRetention),
// one bounded decision at a time. A failed pass is retried next period.
func (n *QueueNode) pruneRecords(ctx context.Context) {
	for {
		if err := n.Queue.PruneRecords(ctx); err != nil && ctx.Err() == nil {
			log.Printf("queue: record retention: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-n.cfg.Clock.After(core.PruneEvery):
		}
	}
}

// Hidden is what attempts never read: what every installed role keeps (its
// config, credentials, joining file and identity, a co-installed queue's
// database), the operator's fleet secrets (MY-23), and every credential file
// an installed role names, wherever it lives: this worker's, a co-installed
// role's, and those an earlier install of either used (r6.77's fleet
// environment file, credentials, joining file, secret root and shared
// authority password). This worker's own state root stays theirs.
func hiddenPaths(home string, n contract.NodeConfig) (roots, credentials []string) {
	root := filepath.Join(home, ".local", "share", "mycelium")
	roots = []string{root, filepath.Join(home, ".config", "myce")}
	credentials = append([]string{n.Credentials, n.JoiningFile}, n.Hidden...)
	configs, _ := filepath.Glob(filepath.Join(root, "*", "config.json"))
	for _, path := range configs {
		var c struct { // v7's keys and r6.77's
			Credentials string   `json:"credentials"`
			JoiningFile string   `json:"joining_file"`
			Environment string   `json:"environment_file"`
			SecretRoot  string   `json:"secret_root"`
			SharedPass  string   `json:"shared_authority_password_file"`
			Hidden      []string `json:"hidden_credentials"`
		}
		if data, err := os.ReadFile(path); err == nil && json.Unmarshal(data, &c) == nil {
			credentials = append(append(credentials, c.Credentials, c.JoiningFile, c.Environment, c.SecretRoot, c.SharedPass), c.Hidden...)
		}
	}
	return roots, slices.Compact(slices.Sorted(slices.Values(slices.DeleteFunc(credentials, func(p string) bool { return p == "" }))))
}

// Close closes the queue database.
func (n *QueueNode) Close() error {
	err := n.Queue.Close()
	if n.data != nil {
		err = errors.Join(err, n.data.Close())
	}
	return err
}

func (n *QueueNode) StartServing() {
	if q, ok := n.Queue.(interface{ StartServing() }); ok {
		q.StartServing()
	}
}

// Leaving hears that machine is about to leave the fleet (files.Store.Leaving).
func (n *QueueNode) Leaving(machine string) contract.LeavingReply { return n.store.Leaving(machine) }

// WorkerConfig is one machine's worker.
type WorkerConfig struct {
	Cluster        string
	SealKey        ed25519.PublicKey
	WorkerTransfer contract.WorkerTransfer
	Node           contract.NodeConfig
	API            contract.WorkerAPI
	Transfer       contract.Transfer
	Prober         contract.Prober // probe.Local, or probe.Fake in myce dev
	Runner         contract.Runner // optional platform assembly around the native runtime
	Clock          contract.Clock
	Version        string
	Installed      bool
	Bound          func()
	DiskTrim       <-chan os.Signal
	Off            <-chan os.Signal        // the owner's switch
	Storage        func() (float64, error) // the installed storage_gb, reread on each disk pass

	BinarySHA256  string
	WorkerService string
	Upgrade       func(ctx context.Context, t contract.ReleaseTarget) error
	Replaced      func() bool
	OnDisk        func(context.Context) (string, error)
	Restart       func() error
	Ends, Final   func() bool

	disposable bool // only the temporary workers created by myce dev
}

// RunWorker builds the runner, environments, file cache and sweep for one
// machine and runs its worker loop until ctx ends.
func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	n := cfg.Node
	home, _ := os.UserHomeDir()
	environments := filepath.Join(n.CacheRoot, "environments")
	projectWheels := env.ProjectWheelCache(environments)
	if err := startup.Wait(ctx, "the worker's folders", func() error {
		return errors.Join(os.MkdirAll(n.StateRoot, 0o700), os.MkdirAll(n.CacheRoot, 0o700), os.MkdirAll(projectWheels, 0o700))
	}); err != nil {
		return err
	}
	runner := cfg.Runner
	var native runtime.Config
	if runner == nil {
		hidden, credentials := hiddenPaths(home, n)
		native = runtime.Config{StateRoot: n.StateRoot, Installed: cfg.Installed && !n.Personal, Disposable: cfg.disposable,
			Slice: n.Slice, SetupPermits: n.SetupPermits, Hide: hidden, Credentials: credentials,
			PublicImages: env.PublicImageRoot(environments), PrivateWheelCache: projectWheels, EnvironmentCache: environments, BuildDataRoot: n.CacheRoot,
			EnvironmentEntryParents: env.EnvironmentEntryParents(environments)}
		runner = runtime.New(native)
		if cfg.Installed {
			runtime.LogDiskProfiles(n.StateRoot, n.CacheRoot, environments, projectWheels)
		}
	}
	sweeper := files.NewSweeper(files.LentBytes(n.StorageGB))
	if err := files.Learn(sweeper, filepath.Join(n.StateRoot, "cache-value.json")); err != nil {
		log.Printf("worker: cache value history unreadable, learning afresh: %v", err)
	}
	var getProjectWheel func(context.Context, string, contract.FileRef, string) error
	if transfer, ok := cfg.Transfer.(interface {
		GetProjectWheel(context.Context, string, contract.FileRef, string) error
	}); ok {
		getProjectWheel = transfer.GetProjectWheel
	}
	inputs := filepath.Join(n.CacheRoot, "inputs")
	stager := files.NewStager(inputs, n.NASRoot, cfg.Transfer, sweeper,
		files.WithHub("", filepath.Join(home, ".config", "myce", "secrets", "hf_token"), nil)) // r6.77's worker-local secret
	if sharer, ok := cfg.Transfer.(interface {
		Share(context.Context, files.Sharing)
	}); ok {
		// Machines that keep data serve it to peers and keep files for the
		// queue inside what they lend; personal machines and those that
		// keep none only report what they move.
		share := files.Sharing{Machine: n.Host, CacheRoot: inputs, Storage: n.StorageRole == contract.StorageMachine,
			Serve: n.StorageRole != contract.NoRetainedData && n.Role != "interactive" && !n.Personal}
		if share.Serve && !n.Here { // here only for now: it lends its cache, and keeps nothing for later
			share.Keeper = stager.Keep(files.LentBytes(n.StorageGB))
		}
		sharer.Share(ctx, share)
	}
	if lender, ok := cfg.Transfer.(interface {
		LendDisk(context.Context, string, string, uint64) error
	}); ok && n.StorageDisk != "" {
		go func() { // the disk can be mounted late
			_ = startup.WaitAny(ctx, "the storage disk it lends", func() error {
				return lender.LendDisk(ctx, n.Host, n.StorageDisk, files.LentBytes(n.StorageDiskGB))
			})
		}()
	}
	var images env.ImageShare
	if records, ok := cfg.Transfer.(env.ImageRecords); ok {
		images = imageShare{records, stager, n.Host}
	}
	cache := env.NewWithProjectWheels(environments, sweeper, runner, getProjectWheel, images)
	if native.Disposable {
		cache.(*env.Cache).DevVolumeProbe = func(ctx context.Context, uv string) error {
			return probeVolume(ctx, volumeProbe{Runner: native, UV: uv})
		}
		if goruntime.GOOS == "linux" {
			cache.(*env.Cache).DevViewProbe = func(ctx context.Context, view env.ViewProbe) error {
				return probeVolume(ctx, volumeProbe{Runner: native, View: &view})
			}
		}
	}
	runner, environ, prober := lend(ctx, cfg, runner, cache, cfg.Prober, sweeper)
	wc := worker.Config{
		Node: n, API: cfg.API, Runner: runner, Prober: prober, Disposable: cfg.disposable,
		FastCores: runtime.FastCores(),
		Envs:      environ,
		Stager:    stager,
		Transfer:  cfg.Transfer, Sweeper: sweeper, Collect: files.Collect,
		Publish: func(ref contract.AttemptRef, dir, session string) worker.Publisher {
			return files.NewPublisher(stager.WithCache(), cfg.API, n.Host, session, dir, ref)
		},
		BinarySHA256: cfg.BinarySHA256, WorkerService: cfg.WorkerService,
		Clock: cfg.Clock, Version: cfg.Version, Upgrade: cfg.Upgrade, Replaced: cfg.Replaced, OnDisk: cfg.OnDisk, Restart: cfg.Restart, Ends: cfg.Ends, Final: cfg.Final, Bound: cfg.Bound, DiskTrim: cfg.DiskTrim, Off: cfg.Off, Storage: cfg.Storage,
	}
	if cfg.Installed {
		if goruntime.GOOS == "darwin" {
			sum := sha256.Sum256([]byte(n.StateRoot))
			wc.TempLink = "/tmp/myce-" + hex.EncodeToString(sum[:4])
		}
		var profile *contract.QueueCluster
		if err := startup.Wait(ctx, "the record of this worker's queue", func() (err error) {
			profile, err = worker.PinnedCluster(n.StateRoot)
			return err
		}); err != nil {
			return err
		}
		if profile != nil {
			cfg.Cluster, cfg.SealKey = profile.Cluster, profile.SealKey
		}
	}
	if cfg.Cluster != "" {
		t := cfg.WorkerTransfer
		if t == nil {
			return errors.New("missing replicated worker transport")
		}
		wc.Cluster, wc.SealKey = cfg.Cluster, cfg.SealKey
		wc.FetchLaunch, wc.FetchDetails, wc.PublishEvidence = t.FetchLaunch, t.FetchDetails, t.PublishEvidence
		wc.FetchDemand, wc.ConfirmDemand = t.FetchDemand, t.ConfirmDemand
	}
	return worker.Run(ctx, wc)
}

// wrapLoop names the queue loop that ended the process.
func wrapLoop(name string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", name, err)
}

// imageShare publishes built environment images through the queue and
// keeps each uploaded archive in this machine's file cache for peers.
type imageShare struct {
	env.ImageRecords
	cache   *files.Stager
	machine string
}

func (i imageShare) Machine() string { return i.machine }

func (i imageShare) Adopt(ctx context.Context, f *os.File) { i.cache.Adopt(ctx, f, false) }
