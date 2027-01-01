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
	"maps"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/feedback/state"
	"mycelium/v7/files"
	"mycelium/v7/internal/startup"
	"mycelium/v7/learn"
	"mycelium/v7/planrecord"
	"mycelium/v7/pour"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/standby"
	"mycelium/v7/worker"
)

// The queue and worker assemblies. `myce queue`, `myce join` and `myce dev`
// all build from these, so a dev session runs exactly the pieces the fleet
// runs, with its own clock, inventory, listener and shutdown policy.

// QueueConfig is one queue node.
type QueueConfig struct {
	DB               string         // the queue database
	Standby          *StandbyConfig // send every commit through a log that other machines can hold; nil keeps the queue to itself
	Leaves           *StandbyConfig // how those machines are reached when Standby is turned off
	FileStore        FileStoreConfig
	Clock            contract.Clock
	Retention        time.Duration // file retention, 72 h by default; 0 keeps everything
	NASRoot          string        // shared inputs, when set
	Hook             string        // health hook executable
	Planner          string        // ignored legacy setting
	Shadow           string        // ignored legacy setting
	PlanRecordingDir string        // optional private directory for replay inputs
	NotifyAllow      []string      // receivers besides public HTTPS
	API              api.Options
}

// QueueNode is a running queue authority and its HTTP surface.
type QueueNode struct {
	Queue        *core.Queue
	Blobs        contract.Blobs
	Handler      http.Handler
	cfg          QueueConfig
	backup       *queueBackup
	standing     *Standing
	standby      *standby.Node // nil for a queue that keeps to itself
	members      *members      // nil too
	pressure     <-chan struct{}
	cold         *files.ColdTier
	secondCopies func(context.Context) // drives cold; nil without a NAS
	hookStatus   api.HookStatus
	pictures     *api.Watch // what the web page draws
	store        *files.Store
	host         string // this machine, as its worker reports its holdings
}

// NewQueue opens the queue database and its configured file store, once this
// machine may run the queue.
func NewQueue(cfg QueueConfig) (*QueueNode, error) {
	s, err := StandBy(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	return s.Open(cfg)
}

// Open opens the queue where this machine runs it. It takes s over.
func (s *Standing) Open(cfg QueueConfig) (*QueueNode, error) {
	n := &QueueNode{cfg: cfg, pictures: &api.Watch{}, standing: s, standby: s.node}
	if cfg.PlanRecordingDir != "" {
		n.pictures.Recorder = planrecord.Open(cfg.PlanRecordingDir)
	}
	if err := n.open(); err != nil {
		n.closePlanRecorder()
		return nil, errors.Join(err, s.Release())
	}
	return n, nil
}

func (n *QueueNode) open() error {
	cfg := n.cfg
	if cfg.Planner != "" {
		log.Printf("queue: planner %q is ignored, using pour", cfg.Planner)
	}
	if cfg.Shadow != "" {
		log.Printf("queue: shadow planner %q is ignored", cfg.Shadow)
	}

	local := filepath.Dir(cfg.DB)

	if err := cfg.FileStore.validate(local); err != nil {
		return err
	}
	root, floor := local, uint64(0)
	if cfg.FileStore.Mount == "" {
		floor = cfg.FileStore.MinFreeBytes
		if cfg.FileStore.Root != "" {
			root = cfg.FileStore.Root
		}
	}
	host := "queue"
	if cfg.API.Local != nil && cfg.API.Local.Host != "" {
		host = cfg.API.Local.Host
	}
	ctx := context.Background()
	// Placed bytes are indexed so an upload no job names is condemned too.
	// Reused bytes are named again, so retention keeps them for their sender.
	blobs, err := files.OpenStore(root, floor, files.WithPeerToken(cfg.API.Token), files.OnCapacityRefused(func(stage, remedy string, bytes uint64) {
		if err := n.Queue.RecordStoreRefusal(host, stage, remedy, bytes); err != nil {
			log.Printf("queue: could not record storage refusal: %v", err)
		}
	}), files.KeepLiveFiles(func(sha string) bool {
		return n.Queue.NeedsLocalFile(sha)
	}), files.RequireLocalUpload(func(sha string) bool {
		return n.Queue.CheckpointNeedsUpload(sha)
	}), files.OnStored(func(ref contract.FileRef) error {
		return n.Queue.FileStored(ctx, ref)
	}), files.OnReused(func(ctx context.Context, ref contract.FileRef) (bool, error) {
		return n.Queue.FileReused(ctx, ref)
	}), files.OnReuseFiles(func(ctx context.Context, refs []contract.FileRef, present func(context.Context, contract.FileRef) (bool, error)) ([]contract.FileRef, error) {
		return n.Queue.ReuseFiles(ctx, refs, present)
	}))
	if err != nil {
		return err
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
		DB: cfg.DB, Claim: n.standing.claim, Clock: cfg.Clock, Blobs: blobs,
		CheckInputs: func(ctx context.Context, s contract.Spec) []error {
			findings := checkInputs(ctx, s)
			refs, err := env.ProjectWheelFiles(s.Environment.LockFile, s.Environment.Files)
			if err != nil {
				return findings // the variant compiler reports malformed wheel plans
			}
			checked, missing := make(map[contract.FileRef]bool, len(refs)), len(findings)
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
			if len(refs) != 0 {
				if err := blobs.Takes(s.FileOwners()); err != nil {
					return append(findings, err)
				}
			}
			if len(findings) == missing {
				if err := blobs.ProtectProjectWheels(ctx, s.Project, s.FileOwners(), slices.Collect(maps.Keys(checked))); err != nil {
					findings = append(findings, err)
				}
			}
			return findings
		},
		Planner: pour.New(), Show: n.pictures.See, Learn: learn.Build, Variants: env.Variants, Register: env.Register, Portability: env.JobPortability,
		FileRetention: cfg.Retention,
		StoreHost:     storeHost, StoreVolume: storeVolume, StoreDemand: blobs.Demand,
	}
	if n.standby != nil {
		config.Shipping, config.Confirm = n.standing.shipping, n.standby.Confirm
		config.TimeIsRight = func() bool { return n.members.group.TimeIsRight() }
	}
	q, err := core.Open(config)
	if err != nil {
		return err
	}
	n.Queue, n.Blobs, n.store, n.host = q, blobs, blobs, host
	if n.standby != nil {
		blobs.RequireSecondCopies()
		if !n.standing.home {
			blobs.Visits(func(owners map[string]int) bool { return q.MayStore(owners, cfg.Standby.Machine) },
				func(sha, scope string) (map[string]int, error) {
					if scope != "" {
						return q.ProjectOwners(func(project string) bool { return files.WheelScope(project) == scope }), nil
					}
					return q.FileOwners(sha)
				})
		}
	}
	budget := files.NewNASCopyBudget(cfg.FileStore.NASCopyBytesPerSecond, cfg.Clock)
	n.backup = &queueBackup{queue: q, stage: filepath.Join(local, "queue-backup.staging"), clock: cfg.Clock, budget: budget, dir: local}
	if cfg.FileStore.Mount != "" {
		n.cold = blobs.WithColdTier(cfg.FileStore.Root, cfg.FileStore.Mount, cfg.FileStore.MinFreeBytes, q, cfg.Clock, budget)
	}
	if n.cold != nil {
		n.cold.WorkerTarget = q.ColdTarget
		if n.standby != nil && !n.standing.home {
			n.cold.Visited(func() (map[string]bool, error) { return q.FilesBarredFrom(cfg.Standby.Machine) })
		}
		pause := filepath.Join(local, "file-store.pause")
		n.secondCopies = func(ctx context.Context) {
			n.cold.Run(ctx, func() bool {
				_, err := os.Stat(pause)
				return !errors.Is(err, os.ErrNotExist)
			})
		}
	}
	if n.standby != nil {
		if n.members, err = newMembers(n); err != nil {
			return errors.Join(err, q.Close())
		}
	}
	n.Handler = n.HandlerWith(cfg.API)
	return nil
}

// noMember refuses to start beside a queue of the replicated kind that never
// moved to a plain database: a start would begin an empty queue instead.
func noMember(dir string) error {
	member := filepath.Join(dir, "member")
	if _, err := os.Lstat(member); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return fmt.Errorf("%s holds a replicated queue, which this release cannot open: move it to a plain database with the release that wrote it", member)
}

// HandlerWith is the queue's HTTP surface with o's options, the advice
// functions and the notify allow-list filled in. The queue role uses it to
// add the install handlers, which need the open queue.
func (n *QueueNode) HandlerWith(o api.Options) http.Handler {
	o.Resolve, o.Portability, o.NotifyAllow = env.Resolve, env.Portability, n.cfg.NotifyAllow
	o.Watch = n.pictures
	o.HookRetrying = n.hookStatus.Retrying
	o.QueueBackup = n.backup.health
	if n.cold != nil {
		o.FileCopies = n.cold.Health
	} else if n.standby != nil {
		o.FileCopies = n.store.CopiesHealth
	}
	o.Queue = contract.QueueID(n.Queue.ID())
	o.FeedbackDir = state.InboxDir(n.cfg.DB)
	o.RecordRetention = n.Queue.RecordRetentionHealth
	o.Pipeline, o.CheckinHints = n.Queue, n.Queue
	o.Standbys = seatRoutes(n.members)
	if n.members != nil {
		o.Seats, o.Holders = n.members.Seats, n.members.group.Holders
	}
	h := api.Handler(n.Queue, n.Blobs, o)
	if n.standby != nil {
		return n.standby.Door(h)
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
func (n *QueueNode) Run(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	// Shutdown joins delivery and logical retention. Physical cleanup,
	// legacy repair and the cold tier can block in the kernel on a hung mount.
	// Joined results have separate slots so cancellation cannot mix them up.
	failed := make(chan error, 3) // a loop that ended early; never blocks a sender
	var joined sync.WaitGroup
	var deliverErr, sweepErr error
	defer func() {
		cancel()
		joined.Wait()
		if err == nil {
			err = errors.Join(deliverErr, sweepErr)
		}
	}()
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
		return wrapLoop("delivery", n.hookStatus.Deliver(ctx, n.Queue, n.cfg.Hook, n.cfg.NotifyAllow, n.cfg.Clock))
	})
	loop(&sweepErr, func() error { return wrapLoop("retention sweep", n.sweep(ctx)) })
	joined.Add(1)
	go func() {
		defer joined.Done()
		n.pruneRecords(ctx)
	}()
	n.store.KeepCopies(ctx, n.host, n.Queue.OwnedFiles)
	if n.secondCopies != nil {
		go n.secondCopies(ctx)
	}
	joined.Go(func() { api.RunAlerts(ctx, n.Queue, n.cfg.DB, n.cfg.Clock, n.Queue.AlertMachines) })
	go n.backup.run(ctx)
	if n.members != nil {
		go n.members.run(ctx)
	}
	// Stop on a corrupt database. The restart checks it all again, and
	// refuses to open until it is restored.
	damaged := n.Queue.Damaged()
	var lost <-chan struct{}
	if n.standby != nil {
		lost = n.standby.Failed()
	}
	clock := n.cfg.Clock
	for {
		select {
		case <-damaged:
			return n.Queue.DamageErr()
		case <-lost:
			return n.standby.Err()
		case <-ctx.Done():
			return nil
		case err := <-failed:
			if ctx.Err() == nil {
				return err
			}
		case scheduled := <-clock.After(tickEvery):
			// A tick is periodic and idempotent: a failed one is retried by
			// the next instead of taking the queue down.
			if _, real := clock.(contract.SystemClock); !real {
				scheduled = clock.Now() // deliberate clock advances are not server delays
			}
			if err := n.Queue.TickAt(ctx, scheduled); err != nil && ctx.Err() == nil {
				log.Printf("queue: tick failed, retrying: %v", err)
			}
		}
	}
}

// sweep runs the retention sweep outside the queue lock.
func (n *QueueNode) sweep(ctx context.Context) error {
	dropped := n.Queue.FilesDropped()
	var soon <-chan time.Time
	for next := n.cfg.Clock.After(0); ; {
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
		var now time.Time
		var err error
		if retention > 0 {
			now, err = n.Queue.DeletionTime()
		}
		if err == nil {
			err = files.Sweep(ctx, n.Queue, n.Blobs, retention, now)
		}
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("queue: file retention: %v", err)
			}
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
// database), the operator's fleet secrets, and every credential file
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

// enclosingJob is the folder of the Mycelium job this process runs in, when a
// hidden root holds it: myce dev in a job, whose project and temporary files
// its own jobs use.
func enclosingJob(hidden []string) string {
	scratch := os.Getenv(contract.EnvScratch)
	if scratch == "" {
		return ""
	}
	job := filepath.Dir(scratch)
	for _, root := range hidden {
		if rel, err := filepath.Rel(root, job); err == nil && rel != "." && filepath.IsLocal(rel) {
			return job
		}
	}
	return ""
}

// Close closes the queue database.
// Serving says that the queue answers at its addresses now.
func (n *QueueNode) Serving() {
	if n.standby != nil {
		n.standby.Serving()
	}
}

func (n *QueueNode) Close() error {
	err := n.Queue.Close()
	n.closePlanRecorder()
	return errors.Join(err, n.standing.Release())
}

func (n *QueueNode) closePlanRecorder() {
	if r := n.pictures.Recorder; r != nil {
		r.Close()
	}
}

// HandOver lets another machine run the queue at once, where one can, instead
// of once it notices that this one stopped.
func (n *QueueNode) HandOver() {
	if n.standby == nil || n.standby.Alone() || n.standby.Raft.State() != raft.Leader {
		return
	}
	moved := make(chan error, 1)
	go func() { moved <- n.standby.Move("") }()
	select {
	case err := <-moved:
		if err != nil {
			log.Printf("queue: no other computer took the queue: %v", err)
		}
	case <-time.After(5 * time.Second):
	}
}

func (n *QueueNode) StartServing() { n.Queue.StartServing() }

// Leaving hears that machine is about to leave the fleet (files.Store.Leaving).
func (n *QueueNode) Leaving(machine string) contract.LeavingReply { return n.store.Leaving(machine) }

// WorkerConfig is one machine's worker.
type WorkerConfig struct {
	Cluster   string
	SealKey   ed25519.PublicKey
	Node      contract.NodeConfig
	API       contract.WorkerAPI
	Transfer  contract.Transfer
	Prober    contract.Prober // probe.Local, or probe.Fake in myce dev
	Runner    contract.Runner // optional platform assembly around the native runtime
	Clock     contract.Clock
	Version   string
	Installed bool
	Bound     func()
	DiskTrim  <-chan os.Signal
	Off       <-chan os.Signal                             // the owner's switch
	Storage   func() (float64, error)                      // the installed storage_gb, reread on each disk pass
	Disk      func(string) (free, total uint64, err error) // files.SetDisk, for tests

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
	// Create the mount point before launching even the first plain job.
	archives := env.PublicArchiveRoot(environments)
	if err := startup.Wait(ctx, "the worker's folders", func() error {
		return errors.Join(os.MkdirAll(n.StateRoot, 0o700), os.MkdirAll(n.CacheRoot, 0o700), os.MkdirAll(projectWheels, 0o700), os.MkdirAll(archives, 0o700))
	}); err != nil {
		return err
	}
	runner := cfg.Runner
	var native runtime.Config
	var checkLaunch func(context.Context) error
	if runner == nil {
		hidden, credentials := hiddenPaths(home, n)
		credentials = append(credentials, archives) // no exception for jobs inside the worker state root
		native = runtime.Config{StateRoot: n.StateRoot, Enclosing: enclosingJob(hidden), Installed: cfg.Installed && !n.Personal, Disposable: cfg.disposable,
			Slice: n.Slice, Hide: hidden, Credentials: credentials, WorkerDir: filepath.Join(hidden[0], "worker"),
			PublicImages: env.PublicImageRoot(environments), PrivateWheelCache: projectWheels, EnvironmentCache: environments, BuildDataRoot: n.CacheRoot,
			EnvironmentEntryParents: env.EnvironmentEntryParents(environments)}
		runner = runtime.New(native)
		if cfg.Installed {
			if checker, ok := runner.(interface{ CheckLaunch(context.Context) error }); ok {
				checkLaunch = checker.CheckLaunch
			}
			runtime.LogDiskProfiles(n.StateRoot, n.CacheRoot, environments, projectWheels)
		} else {
			runtime.AwaitSandbox()
		}
	}
	sweeper := files.NewSweeper(files.LentBytes(n.StorageGB))
	if cfg.Disk != nil {
		files.SetDisk(sweeper, cfg.Disk)
	}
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
		// Serving the cache and offering to keep files are separate.
		share := files.Sharing{Machine: n.Host, CacheRoot: inputs, Storage: n.StorageRole == contract.StorageMachine,
			Serve: n.StorageRole != contract.NoRetainedData && n.Role != "interactive" && !n.Personal}
		if share.Serve && !n.Here { // here only for now: it lends its cache, and keeps nothing for later
			// Report and apply releases for kept files from older workers too.
			share.Keeper = stager.Keep(share.Storage)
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
		CheckLaunch: checkLaunch,
		FastCores:   runtime.FastCores(),
		Envs:        environ,
		Stager:      stager,
		Transfer:    cfg.Transfer, Sweeper: sweeper, Collect: files.Collect,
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
	wc.Cluster, wc.SealKey = cfg.Cluster, cfg.SealKey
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
