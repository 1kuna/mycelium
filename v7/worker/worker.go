// Package worker is the one worker loop per machine and the move path
// (docs/v7/spec.md §2.5, design-proposal.md "Moving work").
//
// The loop checks in every Period and on any change, and carries out each
// directive exactly once per AttemptRef. A sampler beside it probes the
// machine; each check-in carries the newest finished sample, so a slow probe
// never delays the check-in that proves the machine is alive. Each attempt has
// one goroutine that owns its life: stage, prepare, run, finish, clean. The
// loop only asks it to stop, freeze, thaw or let go.
package worker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/startup"
	"mycelium/v7/localfs"
	"mycelium/v7/machine"
)

// Publisher matches files.Publisher, declared here so worker imports no other piece.
type Publisher interface {
	Restore(ctx context.Context, l contract.Launch) error // before launch: the newest accepted generation
	Run(ctx context.Context) error
	Final(ctx context.Context) error // after exit: publish the newest generation
}

type Config struct {
	SealKey ed25519.PublicKey // pinned cluster key for a terminal export
	Cluster string            // expected replicated queue identity, empty for standalone
	Node    contract.NodeConfig
	API     contract.WorkerAPI
	Runner  contract.Runner
	// CheckLaunch checks whether a new job could start, after recovering custody.
	CheckLaunch func(context.Context) error
	Prober      contract.Prober
	Envs        contract.Environments
	Stager      contract.Stager
	Transfer    contract.Transfer
	Sweeper     contract.Sweeper
	DiskTrim    <-chan os.Signal // local operator request to reclaim all idle cache
	// Off is the owner's switch. The first value ends this machine's work at
	// once, letting saving jobs save; a later one stops those too. It needs
	// no answer from the queue.
	Off <-chan os.Signal
	// TempLink, if set, is a short path the worker links to its attempts
	// folder. Jobs get their temp folder through it, because a Unix socket's
	// path can't exceed 103 bytes on macOS.
	TempLink string
	Storage  func() (float64, error)                                    // the installed storage reservation in GB, reread each disk pass
	Collect  func(dir string, launch contract.Launch) ([]string, error) // the output names, read with confine
	// Publish makes the checkpoint publisher for attempt ref's folder dir,
	// publishing to API as this machine and session.
	Publish func(ref contract.AttemptRef, dir, session string) Publisher
	Clock   contract.Clock
	Version string
	Bound   func() // optional notification after the queue accepts the session

	BinarySHA256  string
	WorkerService string

	// Upgrade replaces this binary with the release a check-in names. When it
	// returns nil, Run calls Restart, or returns ErrUpgraded if Restart is nil.
	// nil: no upgrades.
	Upgrade func(ctx context.Context, t contract.ReleaseTarget) error
	// Replaced reports that another role or the CLI put a different binary at
	// this worker's path. Launches stop and Run restarts into it. When the
	// queue shares that file, Run first waits for it to answer from OnDisk's
	// version: a release that can't run the queue must not take this worker
	// down too.
	Replaced func() bool
	OnDisk   func(context.Context) (version string, err error)
	// Restart replaces this process while it still owns the custody lock.
	Restart func() error
	// Ends reports, once this process is told to stop, that attempts here
	// won't outlive it: the machine is switching off.
	Ends func() bool
	// Final reports that no worker follows this process here at all: the
	// computer was lent only while the command runs, or it is being taken
	// out. Its attempts end even when the queue can't be told.
	Final func() bool
	// FastCores is how many cores of a Mac outranked jobs leave to the jobs
	// ahead of them, see backgroundRule; 0 where each job has its share.
	FastCores float64
	// Disposable workers have no successor to adopt their attempts.
	Disposable bool
}

// ErrUpgraded: the binary was replaced; restart into it.
var ErrUpgraded = errors.New("worker: upgraded; restart to adopt running work")

// ErrReleaseRefused marks an incompatible or unverifiable manifest.
// Retry other failures when the next check-in confirms the desired release.
var ErrReleaseRefused = errors.New("release refused")

// localNetworkHint explains "no route to host" from a Mac worker that SSH
// can reach: macOS Local Network privacy blocks the launch agent. An
// in-place upgrade keeps the approval only while no Local Network alert for
// the binary's signing identifier is waiting unanswered on the Mac's screen
// (docs/operations.md#network-and-discovery, #2904).
const localNetworkHint = "worker: macOS is blocking this worker's local network access. If a Local Network alert is waiting on this Mac's screen, answer it, or on a headless Mac run killall UserNotificationCenter; otherwise allow Mycelium in System Settings > Privacy & Security > Local Network. The worker keeps retrying."

// firstPeriod is the check-in period before the queue names one: the
// protocol's "about 1 s while anything changes".
const firstPeriod = time.Second

// Run is the worker role. It returns when ctx ends, normally leaving running
// attempts alive for the next worker process to adopt, and with nil
// once the machine has left the fleet (myce leave) and holds nothing: the
// service stays down until it is started again, which rejoins.
func Run(ctx context.Context, cfg Config) error {
	if err := localfs.CheckRemoveTree(); err != nil {
		return err
	}
	w, err := newWorker(cfg)
	if err != nil {
		return err
	}
	return w.run(ctx)
}

type worker struct {
	stopLogs          context.CancelFunc // ends sendLogs
	dropping          sync.Mutex         // held while file cache is dropped for a launch
	noDropsUntil      time.Time          // set when a drop didn't let its launch start
	stopProbes        func()             // cancels and joins the storage probes
	cfg               Config
	clock             contract.Clock
	session           string
	ledger            string
	rounds            workerRounds
	checkinTimes      []time.Duration // owned by the check-in loop
	lastCheckin       time.Time       // last confirmed response, owned by the check-in loop
	answered          atomic.Int64    // lastCheckin, for those that hold no lock
	heard             bool            // the latest check-in was confirmed, owned by the check-in loop
	checkinFailures   int
	demand            demandState
	rebinding         chan bool            // owned by the check-in loop
	syncFile          func(*os.File) error // custody journals
	environ           []string             // the worker's own environment, read once; jobs get the filtered part
	shieldsWheelCache bool                 // this runner protects project wheels from its new attempts
	wheelViewProbe    func(context.Context, string, func()) error

	ctx context.Context // attempt goroutines live under it; it ends only at shutdown
	wg  sync.WaitGroup

	wake       chan struct{}
	sampleWake chan struct{} // a host signal: sample now
	diskWake   chan struct{} // an accepted check-in found disk pressure
	repairWake chan struct{} // account inspection found withheld capacity
	logWake    chan struct{} // a check-in got through: send the next log chunks
	// bound closes when a check-in from this session has got through, so the
	// queue holds this machine's attempts under it: the first one rebinds
	// what a previous worker process left. Nothing reports an attempt under
	// this session before then; the queue would refuse it as stale.
	bound chan struct{}
	// launchReady is closed after an accepted complete check-in. A lost
	// ledger replaces it with an open channel until contact verifies it.
	launchReady     chan struct{} // guarded by mu
	launcherPending bool          // guarded by mu
	// contact is when the newest answered check-in was sent, on the clock that
	// counts sleep, set once its directives are applied. A sleep notice ends
	// it. contacted closes at the next one. Guarded by mu.
	contact   time.Duration
	contacted chan struct{}

	mu                sync.Mutex
	attempts          map[contract.AttemptRef]*attempt
	reclaiming        map[contract.AttemptRef]bool // prevents a delayed offer from opening a tree being removed
	preservedCleanup  sync.WaitGroup
	inventory         contract.Inventory
	tools             env.ToolProbe
	toolMu            sync.Mutex
	toolCheck         chan struct{}
	toolNames         []string
	nextTools         time.Time
	noRetainedData    bool   // installed role or queue profile from the latest bound reply
	neededVersion     string // the cache keys the sweeper protects, as the queue named them
	sentInv           bool
	setupOffered      int           // the setup limit the last check-in told the queue
	readInv           bool          // inventory refresh requested by the probe
	invRead           chan struct{} // closed by the next refresh that starts after it is set
	wheelViewsProven  bool          // the cache and attempt volumes support copy-on-write views
	isolatesBuilds    bool
	wheelViewsChecked bool
	sample            contract.Sample
	hostAt            time.Time  // when the last host reading was taken
	diskBytes         uint64     // moved by then
	gone              []coreSpan // commands that ended since sample.CPUFrom
	diskReady         []string
	diskBuilds        map[string]contract.EnvironmentPreparation
	diskCached        []string
	diskAsked         time.Time         // last sweep for diskNeed
	sharedAsked       time.Time         // when kept environments last woke the cleaner
	diskNeed          map[string]uint64 // accepted check-in: volume -> room needed in the storage reservation
	productionDisk    map[string]uint64 // the same for waiting production
	prefetchFailed    string
	prefetchFailure   string
	modelProgress     *files.ModelProgress
	prefetchEvictions uint64
	prefetchHint      string             // coalesce an uninterrupted series of successful hints
	prefetchActive    string             // may still be finishing after a hint was withdrawn
	prefetchStop      context.CancelFunc // for another job's
	prefetching       context.Context    // of every fetch, replaced ones too
	prefetchEnd       context.CancelFunc
	darwinRepair      contract.DarwinRepair
	repairFault       string // last account repair result; only the repair loop uses it
	repairAccounts    []contract.AttemptRef
	// memoryRead is held from a memory reading to its application. Reading
	// consumes the pressure event, so readings apply once and in order.
	memoryRead        sync.Mutex
	memoryProbes      int           // a read in progress can supersede the last sample
	retryMemory       chan struct{} // missing RAM at check-in, no probe in progress
	ramFalling        chan struct{} // the next reading has to come before its period
	ramFree           uint64        // free RAM in the last reading, at ramAt
	ramAt             time.Time
	ramEarlier        ramMark // the readings that ramFalls is taken from, a period or more apart
	ramLater          ramMark
	ramFalls          float64       // bytes of it lost per second, 0 while it isn't falling
	memoryWait        time.Duration // how long the next reading can wait
	memoryFailed      bool          // the last read did not produce paired evidence
	memoryGeneration  uint64        // custody paired with the published memory sample
	diskFailed        bool          // the last full sample failed, so the disk reading predates it
	hostProbes        int           // full samples in progress, past or before their memory reading
	awaitingHost      bool          // no full sample has published since this process started
	reportFreshMemory bool          // the last check-in needs a newer memory reading
	exitCPUChecks     uint8         // zero, one in progress, or one more queued
	reportFreshHost   bool          // the last check-in went out during a full sample
	probeGeneration   uint64        // changes invalidate a probe in flight
	unpaired          int           // launches awaiting a measurable supervisor
	ownerHere         bool          // at the last host reading
	refreshRAM        bool          // send the first reading taken after a reservation refusal
	period            time.Duration
	custodyProofs     bool                                      // learned from a successful queue check-in
	counts            map[contract.AttemptRef]map[string]uint64 // what the queue last counted attempts for, where less than their grant
	prevSession       string                                    // the session the queue last bound; reported until a check-in carrying it succeeds
	saved             bool                                      // this session is on disk for the next worker process
	refusedRelease    contract.ReleaseTarget
	fetching          *releaseFetch
	upgraded          bool
	// startMu is held across Runner.Start; reexec, set under it once the
	// binary is replaced, keeps any further start from beginning.
	startMu     sync.Mutex
	reexec      bool
	removed     bool // the queue refuses this machine: its owner took its access away. Owned by the check-in loop
	left        bool // the queue says this machine is leaving, and it holds no attempt
	off         bool // the owner switched Off here: nothing starts again in this process
	asleep      bool // a sleep notice went out: no check-in until the machine wakes
	blockedSaid bool // the macOS Local Network hint was logged for this outage

	preparations map[string]*preparation // environments being built, by recipe key
	buildStopped time.Time               // when one last gave its room back
	ramYield     time.Time               // when a build last had to stop for RAM, until there is enough
	hostMemory   hostMemoryBaseline
	jobsSpared   time.Time // since when a job over its estimate has waited for builds to give RAM back
	buildCleanup []preparationCleanup
	prepLogs     []contract.PreparationLog // build failures until a successful check-in
	prepReports  map[string]contract.EnvironmentPreparation
	buildLeft    *preparation // the last build to run short of RAM, until a reading shows what it left
}

func newWorker(cfg Config) (*worker, error) {
	if cfg.Node.SetupPermits < 0 {
		return nil, errors.New("worker: setup_permits must be positive")
	}
	if cfg.Node.Host == "" || cfg.Node.StateRoot == "" {
		return nil, errors.New("worker: node config needs host and state_root")
	}
	if cfg.API == nil || cfg.Runner == nil || cfg.Prober == nil || cfg.Envs == nil || cfg.Stager == nil ||
		cfg.Transfer == nil || cfg.Sweeper == nil || cfg.Collect == nil || cfg.Publish == nil || cfg.Clock == nil {
		return nil, errors.New("worker: every config port is required")
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	w := &worker{
		cfg:         cfg,
		clock:       cfg.Clock,
		session:     hex.EncodeToString(id[:]),
		environ:     os.Environ(),
		tools:       env.NativeToolProbe(),
		wake:        make(chan struct{}, 1),
		sampleWake:  make(chan struct{}, 1),
		retryMemory: make(chan struct{}, 1),
		ramFalling:  make(chan struct{}, 1),
		memoryWait:  contract.MemoryPeriod,
		diskWake:    make(chan struct{}, 1),
		repairWake:  make(chan struct{}, 1),
		logWake:     make(chan struct{}, 1),
		bound:       make(chan struct{}),
		launchReady: make(chan struct{}),
		syncFile:    (*os.File).Sync,
		contact:     noContact,
		contacted:   make(chan struct{}),
		attempts:    map[contract.AttemptRef]*attempt{},
		reclaiming:  map[contract.AttemptRef]bool{},
		period:      firstPeriod,
	}
	return w, nil
}

func (w *worker) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var lock *localfs.HeldLock
	err := startup.Wait(ctx, "the worker's folder, or another worker using it", func() (err error) {
		lock, err = lockCustody(w.cfg.Node.StateRoot)
		return err
	})
	if err != nil {
		return startError(ctx, err)
	}
	defer lock.Close()
	// Attempts outlive the signal to stop until the queue has heard goodbye.
	attempts, endAttempts := context.WithCancel(context.WithoutCancel(ctx))
	defer endAttempts()
	w.ctx = attempts
	if err := w.start(ctx); err != nil {
		return startError(ctx, err)
	}
	sampling, stopSampling := context.WithCancel(ctx)
	defer stopSampling()
	defer w.stopPreparations()
	maintenance, stopMaintenance := context.WithCancel(ctx)
	maintained := make(chan struct{})
	go func() {
		defer close(maintained)
		w.maintainDisk(maintenance)
	}()
	defer func() {
		stopMaintenance()
		<-maintained
	}()
	// Send recovered custody even if the first full sample blocks. The queue
	// withholds new placements until it sees RAM and disk evidence.
	w.awaitingHost = true
	go w.sampleLoop(sampling)
	if watcher, ok := w.cfg.API.(interface {
		WatchCheckins(context.Context, contract.WorkerSession, func())
	}); ok {
		go func() {
			if w.awaitBound(sampling) {
				watcher.WatchCheckins(sampling, contract.WorkerSession{Machine: w.cfg.Node.Host, Session: w.session}, w.poke)
			}
		}()
	}
	if w.cfg.Off != nil {
		go w.watchOff(ctx)
	}
	signals := w.cfg.Prober.Signals()
	for {
		idle := w.offIdle()
		w.heard = false
		w.cycle(ctx)
		if w.restarting() {
			if f := w.fetching; f != nil { // another file came first
				f.cancel()
				<-f.done
			}
			w.stopPreparations()
			// Re-exec skips defers. Give the probes time to finish their mounts
			// and remove their folders before replacing the worker.
			w.stopProbes()
			if w.cfg.Restart != nil {
				return w.cfg.Restart()
			}
			return ErrUpgraded
		}
		if w.left {
			w.exit()
			log.Printf("worker: %s left the fleet", w.cfg.Node.Host)
			return nil
		}
		if w.removed {
			log.Printf("worker: the owner removed %s; its work goes on elsewhere", w.cfg.Node.Host)
			w.endTrees(true)
			endAttempts()
			w.exit()
			return nil
		}
		if idle && !w.heard {
			// Off, nothing running, and the queue doesn't answer. Custody and
			// results stay on disk for the next On, as after any restart.
			log.Printf("worker: %s is off; the queue will hear the rest when it is next on", w.cfg.Node.Host)
			cancel()
			endAttempts()
			w.wg.Wait()
			return nil
		}
		select {
		case <-ctx.Done():
			w.goodbye()
			endAttempts()
			w.wg.Wait()
			return nil
		case <-w.wake:
		case <-w.clock.After(w.currentPeriod()):
		case s := <-signals:
			w.signal(ctx, s)
			w.requestSample()
		}
	}
}

func (w *worker) repairDarwinAccounts() time.Duration {
	started := w.clock.Now()
	accounts, ok := w.cfg.Runner.(interface {
		RepairDarwinJobSlots() error
		DarwinJobSlots() (int, []contract.AttemptRef)
	})
	if !ok {
		return 0
	}
	var operation string
	err := accounts.RepairDarwinJobSlots()
	// The queue's health report shows a fault that lasts. Retries are often a
	// second apart, so the log names each fault once.
	if fault := fmt.Sprint(err); fault != w.repairFault {
		w.repairFault = fault
		if err != nil {
			log.Printf("worker: repair plain macOS job accounts: %v", err)
		}
	}
	if err != nil {
		operation = "repair"
		if strings.Contains(err.Error(), "retire macOS job account:") {
			operation = "delete"
		}
	}
	_, withheld := accounts.DarwinJobSlots()
	// The startup pass must confirm the fault again. Keep just the operation
	// and affected attempt references locally across a worker upgrade.
	path := filepath.Join(w.cfg.Node.StateRoot, "darwin-repair.json")
	var repeated bool
	if operation != "" && len(withheld) > 0 {
		evidence, err := json.Marshal(struct {
			Operation string
			Accounts  []contract.AttemptRef
		}{operation, withheld})
		previous, readErr := os.ReadFile(path)
		repeated = err == nil && readErr == nil && bytes.Equal(previous, evidence)
		if err == nil && !repeated {
			err = writeAtomic(path, evidence)
		}
		if err != nil {
			log.Printf("worker: record account repair failure: %v", err)
		}
	} else if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("worker: clear account repair failure: %v", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.darwinRepair = contract.DarwinRepair{Operation: operation, Repeated: repeated}
	w.repairAccounts = slices.Clone(withheld)
	if len(withheld) == 0 {
		if retired, ok := accounts.(interface {
			DarwinJobRetirement() contract.DarwinJobRetirement
		}); ok && retired.DarwinJobRetirement().PendingCleanup > 0 {
			return time.Minute
		}
		return 0
	}
	// Directory Service offers no recovery notification for a failed
	// deletion. Retry the same repair at the cost of the last pass, at
	// most once per check-in for fast failures.
	pace := max(w.period, w.clock.Now().Sub(started))
	w.darwinRepair.RetryAt = w.clock.Now().Add(pace)
	return pace
}

// A full reservation and new demand wake the same sweep used by staging.
// The startup and hourly passes prune abandoned data and bring the store
// back inside its reservation. A local operator can request an immediate trim of all idle cache.
func (w *worker) maintainDisk(ctx context.Context) {
	defer w.preservedCleanup.Wait()
	if !w.awaitBound(ctx) {
		return
	}
	next := w.clock.After(0)
	var repair <-chan time.Time
	for ctx.Err() == nil {
		var all, asked bool
		select {
		case <-ctx.Done():
			return
		case <-w.repairWake:
			if repair == nil {
				repair = w.clock.After(0)
			}
			continue
		case <-repair:
			repair = nil
			if pace := w.repairDarwinAccounts(); pace > 0 {
				repair = w.clock.After(pace)
			}
			w.poke()
			continue
		case <-next:
			if repair == nil {
				repair = w.clock.After(0)
			}
			if err := w.cfg.Stager.PruneStaging(); err != nil && ctx.Err() == nil {
				log.Printf("worker: abandoned staging: %v", err)
			}
			if err := w.cfg.Envs.PruneRetired(ctx); err != nil && ctx.Err() == nil {
				log.Printf("worker: retired environments: %v", err)
			}
			w.reclaimPreserved(ctx)
			if w.cfg.Node.CacheRoot != "" {
				copies := w.releasedImageCopies()
				for _, e := range copies.Entries() {
					if err := copies.Remove(ctx, e.Key); err != nil && ctx.Err() == nil {
						log.Printf("worker: released environment copy: %v", err)
					}
				}
			}
			next = w.clock.After(time.Hour)
		case <-w.cfg.DiskTrim:
			w.reclaimPreserved(ctx)
			all, asked = true, true
		case <-w.diskWake:
			if w.keptReportsForbidden() {
				w.reclaimKeptReports(ctx)
			}
		}
		w.lend()
		w.mu.Lock()
		disk, need, production := w.sample.Disk, w.diskNeed, w.productionDisk
		idlePackages := w.noRetainedData && len(w.attempts) == 0 && len(w.preparations) == 0 && len(w.buildCleanup) == 0
		if w.noRetainedData {
			all = true
		}
		shared := w.noRetainedData && w.inventory.KeepsEnvironments() && !asked
		w.mu.Unlock()
		sweep := func(ctx context.Context, path string, bytes uint64) {
			if err := files.CheckHeadroom(ctx, w.cfg.Sweeper, path, bytes); err != nil && ctx.Err() == nil {
				log.Printf("worker: storage reservation: %v", err)
			}
		}
		for _, vol := range disk {
			if len(vol.Roots) > 0 {
				// The floor comes first: a request that can't be met evicts nothing.
				sweep(ctx, vol.Roots[0], 0)
				if bytes := production[vol.ID]; bytes > 0 {
					sweep(ctx, vol.Roots[0], bytes)
				}
				if bytes := need[vol.ID]; bytes > 0 {
					sweep(files.WithSpare(ctx), vol.Roots[0], bytes)
				}
			}
		}
		// The sampler may be late or miss one root. Restore room at
		// either root even when its volume is absent from the last sample.
		for _, root := range []string{w.cfg.Node.StateRoot, w.cfg.Node.CacheRoot} {
			if root != "" && !slices.ContainsFunc(disk, func(vol contract.DiskVolume) bool {
				return slices.Contains(vol.Roots, root)
			}) {
				sweep(ctx, root, 0)
			}
		}
		var err error
		if shared {
			err = files.TrimShared(ctx, w.cfg.Sweeper, w.cfg.Node.CacheRoot)
		} else {
			err = w.cfg.Sweeper.Trim(ctx, w.cfg.Node.CacheRoot, all)
		}
		if cache, ok := w.cfg.Envs.(interface{ TrimIdlePackages(context.Context) error }); ok && idlePackages && err == nil {
			err = cache.TrimIdlePackages(ctx)
		}
		if ctx.Err() == nil {
			if err != nil {
				log.Printf("worker: cache trim: %v", err)
			} else if all {
				log.Printf("worker: idle cache trim complete")
			}
		}
		w.requestSample()
	}
}

func (w *worker) requestSample() {
	select {
	case w.sampleWake <- struct{}{}:
	default:
	}
}

// sampleLoop takes a sample every check-in period and on each host signal,
// apart from the check-ins. A probe can block for as long as its own
// timeout: nvidia-smi waits on the driver while a large unified-memory
// model load holds it (#2928), and inventory and disk readings wait on a
// busy volume. Check-ins meanwhile carry the last finished sample, and the
// machine stays alive to the queue.
//
// Full samples run beside the loop, one at a time, so memory readings go on
// while one is blocked. While a tree runs, a memory-only sample every
// MemoryPeriod, or sooner while RAM is going fast, supplies the high-water
// marks and the readings for the immediate RAM stop.
func (w *worker) sampleLoop(ctx context.Context) {
	full, tick := true, false
	var running chan struct{} // closes when the full sample in progress ends
	var sampled time.Time     // when the last full sample finished
	for {
		w.mu.Lock()
		asleep := w.asleep
		w.mu.Unlock()
		switch period := w.currentPeriod(); {
		case asleep:
		case running == nil && (full || w.clock.Now().Sub(sampled) >= period):
			full = false
			done := make(chan struct{})
			running = done
			go func() {
				defer close(done)
				w.sampleHost(ctx)
			}()
		case full || tick:
			w.observe(ctx, false) // a signal during a full sample still needs fresh memory now
		}
		tick = false
		wait := w.currentPeriod()
		if running == nil && !asleep {
			wait -= w.clock.Now().Sub(sampled)
		}
		if until, watching := w.nextMemory(); watching {
			wait = min(wait, until)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.sampleWake:
			full = true
		case <-w.retryMemory:
			tick = true
		case <-w.ramFalling: // seen by a full sample while the loop waited
		case <-running:
			running, sampled = nil, w.clock.Now()
		case <-w.clock.After(wait):
			tick = true
		}
	}
}

// sampleHost takes one full sample, after any inventory refresh it needs.
func (w *worker) sampleHost(ctx context.Context) {
	began := w.clock.Now()
	w.mu.Lock()
	readInv, done := w.readInv, w.invRead
	w.readInv = false
	w.mu.Unlock()
	if readInv && w.refreshInventory(ctx) && done != nil {
		w.mu.Lock()
		w.invRead = nil
		w.mu.Unlock()
		close(done)
	}
	w.observe(ctx, true)
	if took, period := w.clock.Now().Sub(began), w.currentPeriod(); took > period {
		log.Printf("worker: sample took %s, longer than the %s check-in period; check-ins carried the previous host reading", took.Round(time.Millisecond), period)
	}
}

// nextMemory is how long the next memory reading can wait, and whether one is
// due at all, which is while any attempt still has a live tree or a build runs.
func (w *worker) nextMemory() (time.Duration, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.preparations) > 0 {
		return w.memoryWait, true
	}
	for _, a := range w.attempts {
		if a.live() {
			return w.memoryWait, true
		}
	}
	return 0, false
}

type ramMark struct {
	free uint64
	at   time.Time
}

// watchFreeRAM brings the next memory reading forward while RAM is going fast.
// At the rate since the last reading it comes when half of what is free is
// gone. The kernel kills whom it likes once all of it is, and one core can
// fill several GiB within a MemoryPeriod. The caller holds w.mu.
func (w *worker) watchFreeRAM(s contract.Sample) {
	i := slices.IndexFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
	if i < 0 {
		return
	}
	free, took := s.Pools[i].FreeBytes, s.At.Sub(w.ramAt)
	// Free RAM wanders by some MiB between any two readings. A moment apart
	// that looks like a fast fall, so the rate is taken over a whole period.
	if s.At.Sub(w.ramLater.at) >= contract.MemoryPeriod {
		w.ramEarlier, w.ramLater = w.ramLater, ramMark{free, s.At}
	}
	w.ramFalls = 0
	if was := w.ramEarlier; free < was.free {
		w.ramFalls = float64(was.free-free) / s.At.Sub(was.at).Seconds()
	}
	if free < w.ramFree && took > 0 {
		w.memoryWait = min(contract.MemoryPeriod, time.Duration(float64(took)*float64(free)/float64(w.ramFree-free)/2))
	}
	w.ramFree, w.ramAt = free, s.At
	if w.memoryWait < contract.MemoryPeriod {
		select {
		case w.ramFalling <- struct{}{}:
		default:
		}
	}
}

// startError is nil for a worker told to stop before it had started.
func startError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// start reads the inventory and recovers attempts a previous worker process
// left in custody. It runs before the first check-in.
func (w *worker) start(ctx context.Context) error {
	if w.ctx == nil {
		w.ctx = ctx
	}
	if w.cfg.Cluster != "" {
		w.startDemand()
		if sweep, ok := w.cfg.Sweeper.(contract.GuardedSweeper); ok {
			sweep.SetEvictionGuard(w.guardEviction)
		}
	}
	if w.cfg.Node.CacheRoot != "" {
		w.cfg.Sweeper.Register(w.releasedImageCopies())
	}
	w.cfg.Sweeper.Register(preservedAttempts{w.cfg.Node.StateRoot})
	dir := custodyDir(w.cfg.Node.StateRoot)
	var prior, predecessor string
	err := startup.Wait(ctx, "the worker's folder", func() (err error) {
		if err = os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
		if prior, err = readLedger(dir); err != nil {
			return err
		}
		w.ledger = prior
		if predecessor, err = w.initLedger(dir); err != nil {
			return fmt.Errorf("worker: initialize custody ledger: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Adopt existing job trees before probing anything used for new jobs.
	// Their worker-side reporting needs the inventory, but adoption does not.
	inventoryReady := make(chan struct{})
	if err := w.recover(ctx, inventoryReady); err != nil {
		return err
	}
	var inv contract.Inventory
	if err := startup.WaitAny(ctx, "a reading of this computer's hardware", func() (err error) {
		inv, err = w.cfg.Prober.Inventory(ctx)
		return err
	}); err != nil {
		return err
	}
	inv.BinarySHA256, inv.WorkerService, inv.MovesJobs = w.cfg.BinarySHA256, w.cfg.WorkerService, w.cfg.Node.MovesJobs
	w.ramProbeInventory(&inv)
	inv.WheelImages, inv.SourceParts = false, true
	inv.IsolatedEnvironmentBuilds = "worker has no isolated build runtime"
	buildProbe, probesBuilds := w.cfg.Envs.(interface {
		IsolatedBuildStatus(context.Context) *contract.Cause
	})
	inv.TargetedIsolatedStaging, inv.UnhashedImages = probesBuilds, probesBuilds
	if probesBuilds {
		inv.IsolatedEnvironmentBuilds = contract.IsolatedBuildProbePending
	}
	w.inventory = inv
	w.noRetainedData = !inv.RetainsData(0)
	w.cfg.Envs.RecoverBuilds(ctx)
	// The last session the queue accepted wins over the one custody
	// records: a second restart before custody was rebound names it.
	if predecessor != "" {
		w.prevSession = predecessor
	} else if b, err := os.ReadFile(sessionPath(w.cfg.Node.StateRoot)); err == nil && len(b) > 0 {
		w.prevSession = string(b)
	} else if errors.Is(err, os.ErrNotExist) && w.prevSession == "" {
		// The ledger records the first session before it contacts the
		// queue. Its registration may have committed without a reply.
		w.prevSession = prior
	}
	logs, stop := context.WithCancel(ctx)
	w.stopLogs = stop
	w.wg.Add(1)
	go w.sendLogs(logs)
	probeCtx, cancel := context.WithCancel(logs)
	viewsDone, buildsDone := make(chan struct{}), make(chan struct{})
	launcher := make(chan struct{})
	w.launcherPending = w.cfg.CheckLaunch != nil
	if !w.launcherPending {
		w.initWheelSupport()
		close(launcher)
	}
	close(inventoryReady)
	w.stopProbes = func() {
		cancel()
		w.leaveAfter("the storage checks", viewsDone, buildsDone)
	}
	w.wg.Go(func() {
		defer close(viewsDone)
		if w.cfg.CheckLaunch != nil {
			// The launcher is only needed for new work. Recovery and its
			// check-ins, saves and results proceed while this retries.
			if err := startup.WaitAny(probeCtx, "the job launcher", func() error {
				return w.cfg.CheckLaunch(probeCtx)
			}); err != nil {
				return
			}
			// If the sandbox check answered after the first inventory, the
			// queue must learn the answer no later than that this machine is
			// ready, or it turns such work away.
			var read chan struct{}
			w.mu.Lock()
			if len(w.inventory.Sandbox) == 0 {
				read = make(chan struct{})
				w.readInv, w.invRead = true, read
			}
			w.mu.Unlock()
			if read != nil {
				w.requestSample()
				select {
				case <-probeCtx.Done():
					return
				case <-read:
				}
			}
			w.initWheelSupport()
			w.mu.Lock()
			w.launcherPending = false
			w.mu.Unlock()
			close(launcher)
			w.requestSample()
			w.poke()
		}
		if w.wheelViewProbe != nil {
			w.wheelViewLoop(probeCtx)
		}
	})
	if runner, ok := w.cfg.Runner.(gpuServerRunner); ok && slices.ContainsFunc(inv.Devices, contract.Device.UnifiedCUDA) {
		w.wg.Go(func() {
			select {
			case <-logs.Done():
				return
			case <-launcher:
			}
			runner.KeepGPUServer(logs, func() { // the queue hears at once, not with the next sample
				w.mu.Lock()
				w.sample.Pools = slices.Clone(w.sample.Pools)
				w.markGPUServer(w.sample.Pools)
				w.mu.Unlock()
				w.poke()
			})
		})
	}
	if probesBuilds {
		w.wg.Go(func() {
			defer close(buildsDone)
			select {
			case <-probeCtx.Done():
				return
			case <-launcher:
			}
			for probeCtx.Err() == nil {
				failure := buildProbe.IsolatedBuildStatus(probeCtx)
				var retry <-chan time.Time
				if failure != nil && failure.Headroom(nil) != nil {
					retry = w.clock.After(w.currentPeriod())
				}
				reason := contract.IsolatedViewsPending
				if failure != nil {
					reason = failure.Reason
				}
				w.mu.Lock()
				w.isolatesBuilds = failure == nil
				if w.inventory.IsolatedEnvironmentBuilds != reason {
					w.inventory.IsolatedEnvironmentBuilds, w.sentInv = reason, false
					w.poke()
				}
				w.mu.Unlock()
				if retry == nil {
					return
				}
				select {
				case <-probeCtx.Done():
					return
				case <-retry:
				}
			}
		})
	} else {
		close(buildsDone)
	}
	return nil
}

func (w *worker) initWheelSupport() {
	if support, ok := w.cfg.Envs.(interface {
		SupportsWheelImages() bool
		ProbeWheelViews(context.Context, string, func()) error
	}); ok && support.SupportsWheelImages() {
		w.mu.Lock()
		w.shieldsWheelCache = true
		w.wheelViewProbe = support.ProbeWheelViews
		w.inventory.WheelImageProbePending, w.sentInv = true, false
		w.mu.Unlock()
	}
}

// exit stops the log sender and waits for the worker's goroutines. The
// sender runs until its context ends, so waiting without stopping it hung
// a leaving worker, which then fell silent instead of exiting.
func (w *worker) exit() {
	w.stopLogs()
	w.wg.Wait()
}

// awaitBound waits until the queue holds this machine's attempts under this
// session. It returns false when ctx ends first.
func (w *worker) awaitBound(ctx context.Context) bool {
	select {
	case <-w.bound:
		return true
	case <-ctx.Done():
		return false
	}
}

func (w *worker) ledgerComplete() bool {
	ledger, err := readLedger(custodyDir(w.cfg.Node.StateRoot))
	return err == nil && ledger != "" && ledger == w.ledger
}

func (w *worker) awaitLaunch(ctx context.Context) bool {
	for ctx.Err() == nil {
		w.mu.Lock()
		ready := w.launchReady
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-ready:
		}
		if w.ledgerComplete() {
			return true
		}
		w.setLaunchReady(false)
		w.poke()
	}
	return false
}

const noContact = -contract.MachineLossGrace // out of contact even at boot

// inContact reports whether the queue must still hold this machine's grants.
// It counts from when it received a check-in, so counting from when that was
// sent is safe.
func (w *worker) inContact() (bool, <-chan struct{}) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return contract.SinceBoot(w.clock)-w.contact < contract.MachineLossGrace, w.contacted
}

// awaitContact holds a command that is ready to begin until the queue can't
// have given its job to another machine. The check-in that restores contact
// cancels ctx if it has.
func (w *worker) awaitContact(ctx context.Context, ref contract.AttemptRef) error {
	for waiting := false; ; waiting = true {
		ok, next := w.inContact()
		if ok {
			return nil
		}
		if !waiting {
			log.Printf("worker: %v: out of contact with the queue; the command waits for the next answered check-in", ref)
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-next:
		}
	}
}

// contactEnds is when inContact turns false without another answered check-in.
func (w *worker) contactEnds() *time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	ends := w.contact + contract.MachineLossGrace
	return &ends
}

// stillInContact is the worker's last check before a command begins.
func (w *worker) stillInContact() error {
	if ok, _ := w.inContact(); ok {
		return nil
	}
	return &contract.CauseError{Cause: contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseContactLost,
		Reason: "the worker lost contact with the queue while recording the start, so the command did not begin"}}
}

func (w *worker) setLaunchReady(complete bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.launchReady:
		if !complete {
			w.launchReady = make(chan struct{})
		}
	default:
		if complete {
			close(w.launchReady)
		}
	}
}

// sendLogs delivers log chunks after each check-in that got through. It runs
// beside the check-in loop, never in it: a slow link or an attempt draining
// its backlog before its result must not delay the machine's check-ins.
func (w *worker) sendLogs(ctx context.Context) {
	defer w.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.logWake:
			w.flushLogs(ctx)
		}
	}
}

func (w *worker) poke() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *worker) currentPeriod() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.period
}

// cycle is one check-in with the newest sample. Offline, it keeps every attempt
// running, starts nothing (there are no directives), and leaves logs and
// results buffered for the next check-in that gets through.
func (w *worker) cycle(ctx context.Context) {
	fresh := false
	defer func() {
		if !fresh && w.cfg.Cluster != "" {
			w.invalidateDemand()
		}
	}()
	w.mu.Lock()
	asleep := w.asleep
	w.mu.Unlock()
	if asleep {
		return
	}
	c, err := w.nextCheckin(ctx)
	if err != nil {
		log.Printf("worker: prepare check-in: %v", err)
		return
	}
	// Each call is one exchange. The worker owns pacing and any durable
	// round retry so a failed exchange is reported before the next one.
	if seal := w.rounds.seal; seal != nil {
		c.TerminalGeneration = seal.Generation
	}
	w.rounds.delivery++
	c.DeliverySession, c.DeliveryNumber = w.session, w.rounds.delivery
	started, sent := w.clock.Now(), contract.SinceBoot(w.clock)
	// Read first: a queue sharing this file then knows of the change too.
	replaced := w.replaced()
	reply, err := w.cfg.API.Checkin(ctx, c)
	w.checkinTimes = append(w.checkinTimes, w.clock.Now().Sub(started))
	if err != nil {
		w.checkinFailures++
	}
	if len(w.checkinTimes) == 100 {
		slices.Sort(w.checkinTimes)
		slow, _ := slices.BinarySearch(w.checkinTimes, time.Second)
		log.Printf("worker: 100 check-ins p99=%v max=%v >=1s=%d errors=%d",
			w.checkinTimes[98], w.checkinTimes[99], 100-slow, w.checkinFailures)
		w.checkinTimes = w.checkinTimes[:0]
		w.checkinFailures = 0
	}
	if err != nil {
		var api *contract.APIError
		if errors.As(err, &api) && api.Code == contract.CodeClusterRequired && w.cfg.Cluster == "" && w.cfg.Restart != nil {
			if err := w.pinCluster(ctx); err != nil {
				log.Printf("worker: queue discovery: %v", err)
				return
			}
			w.restartInto()
			return
		}
		if errors.As(err, &api) && api.Code == contract.CodeMachineRemoved {
			w.removed = true
			return
		}
		if errors.As(err, &api) && api.Code == contract.CodeMachineUnknown {
			if c.Inventory == nil {
				w.rounds.pending = nil // refused before reconciliation
			}
			w.mu.Lock()
			w.sentInv = false // the queue forgot this machine: introduce it again
			w.mu.Unlock()
		}
		if ctx.Err() == nil {
			last := "none"
			if !w.lastCheckin.IsZero() {
				last = w.lastCheckin.UTC().Format(time.RFC3339)
			}
			log.Printf("worker: check-in round=%d retry=%t elapsed=%s last_confirmed=%s: %v", c.Round, c.Retry, w.clock.Now().Sub(started), last, err)
			if !w.blockedSaid && runtime.GOOS == "darwin" && errors.Is(err, syscall.EHOSTUNREACH) {
				w.blockedSaid = true
				log.Print(localNetworkHint)
			}
		}
		return
	}
	if w.cfg.Cluster != "" {
		if !reply.FitsControl() {
			log.Print("worker: oversized control reply")
			return
		}
		if reply.Moved != nil {
			if err := w.acceptMove(*reply.Moved); err != nil {
				log.Printf("worker: queue move: %v", err)
				return
			}
			w.restartInto()
			return
		}
		if reply.Seal != nil {
			if err := w.acceptSeal(*reply.Seal); err != nil {
				log.Printf("worker: terminal seal: %v", err)
			} else {
				w.poke()
			}
			return
		}
		if err := w.confirmRound(c, reply); err != nil {
			log.Printf("worker: confirm check-in: %v", err)
			return
		}
		w.lastCheckin, w.heard = w.clock.Now(), true
		w.answered.Store(w.lastCheckin.UnixNano())
		if c.Session != w.session {
			w.poke()
			return
		}
		if c.Incomplete {
			w.mu.Lock()
			w.period = firstPeriod
			w.mu.Unlock()
			return
		}
	} else {
		w.lastCheckin, w.heard = w.clock.Now(), true
		w.answered.Store(w.lastCheckin.UnixNano())
	}
	w.blockedSaid = false
	w.mu.Lock()
	w.custodyProofs = reply.CustodyProofs
	w.counts = map[contract.AttemptRef]map[string]uint64{}
	for _, c := range reply.Counts {
		w.counts[c.Ref] = c.Need
	}
	if sent := c.PreparationLog; sent != nil {
		w.prepLogs = slices.DeleteFunc(w.prepLogs, func(l contract.PreparationLog) bool { return l == *sent })
		if len(w.prepLogs) > 0 {
			w.poke()
		}
	}
	for key, r := range c.Environments {
		if pending := w.prepReports[key]; r.State == contract.EnvironmentReady && pending.State == r.State && pending.PrepareID == r.PrepareID {
			delete(w.prepReports, key)
		}
	}
	w.diskBuilds = nil
	// Inventory can change while the queue acknowledges an earlier report.
	if c.Inventory != nil {
		current := w.inventory
		_, current.ResidentStages = w.cfg.API.(contract.PipelineControl)
		w.sentInv = sameInventory(*c.Inventory, current)
	}
	if !w.saved {
		w.saved = writeAtomic(sessionPath(w.cfg.Node.StateRoot), []byte(w.session)) == nil
	}
	// Checking in without a predecessor tells the queue to forget it.
	// Keep naming it until both the session and custody records are current.
	// Directives wait for the write. If it fails, a plain queue's worker still
	// takes them: a release may be what frees a full disk.
	if c.PreviousSession != "" {
		if w.rebindLocked() && w.saved {
			w.prevSession = ""
		} else if w.rebinding != nil || w.cfg.Cluster != "" {
			w.mu.Unlock()
			return
		}
	}
	if reply.Period > 0 {
		w.period = reply.Period
	}
	// Released attempts this check-in reported are acknowledged: forget them.
	for _, r := range c.Attempts {
		if r.Phase != contract.PhaseReleased {
			continue
		}
		if r.Deletion != nil {
			if !slices.Contains(reply.DeletionAcks, r.Ref) {
				continue
			}
			if err := w.removeRecordLocked(r.Ref); err != nil {
				log.Printf("worker: %v: remove acknowledged deletion record: %v", r.Ref, err)
				continue
			}
		} else if reply.CustodyProofs && !slices.Contains(reply.ReleaseAcks, r.Ref) {
			continue
		}
		if a := w.attempts[r.Ref]; r.Deletion == nil && a != nil && (a.rec.Released || a.recoveredHold == nil && a.rec.Custody != nil && a.rec.Result == nil) {
			if err := w.removeRecordLocked(r.Ref); err != nil {
				log.Printf("worker: %v: remove released custody: %v", r.Ref, err)
				continue
			}
		}
		delete(w.attempts, r.Ref)
	}
	if w.cfg.Cluster != "" && reply.Binding.Replayed {
		// A receipt proves reconciliation only. Wait for current directives
		// before releasing recovered launches or changing cache protection.
		w.mu.Unlock()
		w.poke()
		return
	}
	previous := w.noRetainedData
	w.noRetainedData = reply.NoRetainedData || !w.inventory.RetainsData(0)
	private := w.noRetainedData
	canPrefetch := !private && reply.Off == "" && !reply.Leaving
	if !canPrefetch {
		if w.prefetching != nil {
			w.prefetchEnd()
		}
		w.prefetchFailed, w.prefetchFailure, w.modelProgress = "", "", nil
		w.prefetchHint, w.prefetchActive, w.prefetchStop, w.prefetching = "", "", nil, nil
	}
	trim := private && (!previous || len(reply.ReleaseAcks)+len(reply.DeletionAcks) > 0)
	w.mu.Unlock()
	if w.cfg.Cluster != "" && !c.Retry && !c.Sample.MemoryStale {
		w.noteEvictionBinding(reply, private)
		fresh = true
	}
	if private {
		w.setNeeded(nil, "")
	} else if reply.NeededVersion == "" || reply.NeededVersion != c.NeededVersion {
		w.setNeeded(reply.Needed, reply.NeededVersion)
	}
	if trim {
		select {
		case w.diskWake <- struct{}{}:
		default:
		}
	}
	keep := map[string]uint64{}
	for _, vol := range c.Sample.Disk {
		if bytes := reply.ProductionDisk[vol.ID]; bytes > 0 && len(vol.Roots) > 0 {
			keep[vol.Roots[0]] = bytes
		}
	}
	files.Keep(w.cfg.Sweeper, keep)
	w.requestDisk(c.Sample.Disk, reply.DiskNeed, reply.ProductionDisk)
	w.answerTools(reply.Tools)
	if canPrefetch {
		w.prefetch(ctx, reply.Prefetch)
	}
	ready := c.LedgerComplete
	if c.Retry || c.Sample.MemoryStale || c.Sample.LauncherPending {
		reply.Directives = slices.DeleteFunc(reply.Directives, func(d contract.Directive) bool {
			return d.Action == contract.ActStart
		})
		ready = false
		if c.Retry && !c.Sample.MemoryStale {
			w.poke()
		}
	}
	if c.Sample.LauncherPending {
		reply.Recipe, reply.PrepareKey, reply.PrepareInstead = nil, "", ""
	}
	w.apply(reply)
	w.applyPreparation(reply)
	w.setLaunchReady(ready)
	if w.cfg.Cluster == "" || !c.Retry { // the queue may have counted a retried round when it first arrived
		w.mu.Lock()
		w.contact = sent
		close(w.contacted)
		w.contacted = make(chan struct{})
		w.mu.Unlock()
	}
	select {
	case <-w.bound:
	default:
		close(w.bound) // only this loop closes it
		if w.cfg.Bound != nil {
			w.cfg.Bound()
		}
	}
	select {
	case w.logWake <- struct{}{}:
	default:
	}
	w.upgrade(ctx, reply, replaced)
	w.mu.Lock()
	w.left = reply.Leaving && len(w.attempts) == 0
	w.mu.Unlock()
}

// prefetch stages the inputs of the waiting job the queue expects here
// next, so it starts with nothing to fetch (#3378). A different job replaces
// it, though an input on its way from the NAS still arrives, and a job that
// leaves the plan finishes its fetch, since it may be starting here.
func (w *worker) prefetch(ctx context.Context, job string) {
	stager, ok := w.cfg.Stager.(interface {
		Prefetch(ctx, next context.Context, l contract.Launch) error
		Idle(context.Context)
		Evictions() uint64
	})
	jobs, known := w.cfg.API.(contract.PrefetchSource)
	if !ok || !known {
		return
	}
	w.wg.Go(func() { stager.Idle(ctx) })
	w.mu.Lock()
	defer w.mu.Unlock()
	if job == "" {
		w.prefetchHint = ""
		return
	}
	if job == w.prefetchActive || sameJob(job, w.prefetchActive) { // a newer copy shares most of the one being fetched
		return
	}
	evictions := stager.Evictions()
	if job == w.prefetchHint && evictions == w.prefetchEvictions {
		return
	}
	if w.prefetchStop != nil {
		w.prefetchStop()
	}
	if w.prefetching == nil {
		w.prefetching, w.prefetchEnd = context.WithCancel(ctx)
	}
	all := w.prefetching
	progress := new(files.ModelProgress)
	w.modelProgress = progress
	run, stop := context.WithCancel(progress.Track(all))
	w.prefetchHint, w.prefetchEvictions = job, evictions
	w.prefetchActive, w.prefetchStop = job, stop
	req := contract.PrefetchRequest{Machine: w.cfg.Node.Host, Session: w.session, Ledger: w.ledger, Job: job}
	w.wg.Go(func() {
		defer stop()
		inputs, err := jobs.FetchPrefetch(run, req)
		if err == nil {
			fetch := run
			if len(inputs.Models) > 0 && !inputs.AllowGatedModels {
				fetch = files.PublicModelsOnly(fetch)
			}
			err = stager.Prefetch(all, fetch, contract.Launch{Inputs: inputs.Inputs, Source: inputs.Source, SharedInputs: inputs.SharedInputs, Models: inputs.Models})
		}
		w.mu.Lock()
		// Replacement cancels run under this lock, even if the queue
		// has since selected the same job again.
		current := run.Err() == nil
		if current {
			w.prefetchActive, w.prefetchStop = "", nil
			if err == nil && w.prefetchFailed == job {
				w.prefetchFailed, w.prefetchFailure = "", ""
			} else if err != nil && !requestStale(err) && !strings.Contains(job, "@") {
				w.prefetchFailed = job
				w.prefetchFailure = prefetchFailure(err)
			}
			if err != nil {
				w.prefetchHint = ""
			}
		}
		w.mu.Unlock()
		if current && err == nil {
			w.requestSample()
		}
		if current && err != nil && !requestStale(err) {
			log.Printf("worker: prefetch %s: %v", job, err)
		}
	})
}

func prefetchFailure(err error) string {
	if cause, ok := files.CauseOf(err); ok {
		switch cause.Code {
		case "model_requires_launch":
			return "model access requires launch"
		case "model_snapshot_access":
			return "the model hub denied access"
		case "model_snapshot_revision":
			return "model revision unavailable"
		case "model_snapshot_mismatch":
			return "model verification failed"
		}
		return strings.ReplaceAll(cause.Class, "_", " ")
	}
	return "transfer failed"
}

func sameJob(a, b string) bool {
	a, _, copied := strings.Cut(a, "@")
	b, _, _ = strings.Cut(b, "@")
	return copied && a == b
}

// lend applies a changed storage reservation from the installed config
// and reports whether it changed.
func (w *worker) lend() bool {
	lender, ok := w.cfg.Sweeper.(interface{ Lend(uint64) })
	if w.cfg.Storage == nil || !ok {
		return false
	}
	gb, err := w.cfg.Storage()
	if err != nil {
		log.Printf("worker: storage reservation unreadable, keeping %g GB: %v", w.cfg.Node.StorageGB, err)
		return false
	}
	if gb == w.cfg.Node.StorageGB {
		return false
	}
	log.Printf("worker: storage reservation %g GB -> %g GB", w.cfg.Node.StorageGB, gb)
	w.cfg.Node.StorageGB = gb
	lender.Lend(files.LentBytes(gb))
	return true
}

// requestDisk runs after the queue has supplied current cache custody. A
// stable shortage does not rescan the caches on every check-in.
func (w *worker) requestDisk(volumes []contract.DiskVolume, need, production map[string]uint64) {
	for _, vol := range volumes {
		if vol.RoomBytes == 0 {
			if need == nil {
				need = map[string]uint64{}
			}
			if _, ok := need[vol.ID]; !ok {
				need[vol.ID] = 0
			}
		}
	}
	w.mu.Lock()
	// Files that were in use at the last sweep may be idle by now.
	now := w.clock.Now()
	due := !maps.Equal(w.diskNeed, need) || !maps.Equal(w.productionDisk, production) || !now.Before(w.diskAsked.Add(time.Minute))
	if due {
		w.diskAsked = now
	}
	w.diskNeed, w.productionDisk = need, production
	w.mu.Unlock()
	if due && len(need)+len(production) > 0 {
		select {
		case w.diskWake <- struct{}{}:
		default:
		}
	}
}

// rebindLocked records that the queue now holds every attempt under this
// session, so a restart before the next check-in reports this session as
// the previous one. It reports whether every record now names it. Caller
// holds w.mu.
func (w *worker) rebindLocked() bool {
	if w.rebinding != nil {
		select {
		case ok := <-w.rebinding:
			w.rebinding = nil
			return ok
		default:
			return false
		}
	}
	// Keep sending custody heartbeats if the disk stalls. Only this loop
	// consumes the result, and no launch is released until it succeeds.
	done := make(chan bool, 1)
	w.rebinding = done
	timeout := w.clock.After(w.period)
	w.wg.Go(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		done <- w.rebindRecordsLocked()
	})
	w.mu.Unlock()
	defer w.mu.Lock()
	select {
	case ok := <-done:
		w.rebinding = nil
		return ok
	case <-timeout:
		w.poke()
		return false
	case <-w.ctx.Done():
		return false
	}
}

func (w *worker) rebindRecordsLocked() bool {
	ok := true
	// A write drops w.mu, so don't carry a map iterator across it.
	for _, a := range slices.Collect(maps.Values(w.attempts)) {
		if a.cleaning || a.rec.Dirs.Root == "" || a.rec.Session == w.session {
			continue
		}
		if a.writing != nil || w.attempts[a.ref] != a {
			ok = false
			continue
		}
		rec := a.rec
		rec.Session = w.session
		if err := w.writeRecordLocked(a, rec); err != nil {
			log.Printf("worker: %v: custody record: %v", a.ref, err)
			ok = false
			continue
		}
		a.rec.Session = w.session
	}
	return ok
}

// upgrade fetches a release the queue names and restarts into it, or into the
// binary another role or an install put here. Running work keeps running: the
// restarted worker adopts it. replaced was read before the check-in reply answers.
func (w *worker) upgrade(ctx context.Context, reply contract.CheckinReply, replaced bool) {
	t := reply.Release
	if t == nil {
		w.refusedRelease = contract.ReleaseTarget{}
	}
	if f := w.fetching; f != nil {
		select {
		case err := <-f.done:
			w.fetching = nil
			if err == nil {
				w.restartInto()
				return
			}
			log.Printf("worker: upgrade to %s: %v", f.target.Version, err)
			if !errors.Is(err, ErrReleaseRefused) {
				return // the next check-in tries again
			}
			w.refusedRelease = f.target
		default:
			if t == nil || *t != f.target || w.isOff() {
				f.cancel()
			}
		}
	}
	if w.upgraded || w.isOff() {
		return
	}
	var disk string
	var unusable error
	if replaced {
		if disk, unusable = w.cfg.OnDisk(ctx); unusable == nil && disk == reply.QueueRelease {
			w.restartInto()
			return
		}
	}
	if t != nil && w.cfg.Upgrade != nil && w.fetching == nil && (t.Version != w.cfg.Version || replaced) && *t != w.refusedRelease {
		w.refusedRelease = contract.ReleaseTarget{}
		w.fetch(ctx, *t)
	}
	if !replaced {
		return
	}
	// A queue whose own file is unchanged does not share this one: somebody
	// installed it for this machine. Otherwise the queue must run it first.
	if unusable == nil && !reply.QueueReplaced {
		w.restartInto()
		return
	}
	state := fmt.Sprintf("not starting jobs: the installed myce is %s and the queue runs %s; run myce install queue again on the queue's machine", disk, reply.QueueRelease)
	if unusable != nil {
		state = "not starting jobs: the installed myce does not run; install it again"
	}
	w.mu.Lock()
	if w.inventory.WorkerService != state {
		w.inventory.WorkerService, w.sentInv = state, false
	}
	w.mu.Unlock()
}

// releaseFetch is one release on its way to this machine.
type releaseFetch struct {
	target contract.ReleaseTarget
	cancel context.CancelFunc
	done   chan error
}

// fetch installs a release beside the check-in loop, never in it: while the
// download server is down this worker keeps its contact and its jobs.
func (w *worker) fetch(ctx context.Context, t contract.ReleaseTarget) {
	ctx, cancel := context.WithCancel(ctx)
	f := &releaseFetch{target: t, cancel: cancel, done: make(chan error, 1)}
	w.fetching = f
	w.wg.Go(func() {
		defer cancel()
		err := w.cfg.Upgrade(ctx, t)
		f.done <- err
		if err == nil {
			w.poke()
		}
	})
}

// restartInto ends launches, and the loop once restarting allows it, so that a
// fresh process takes over. Every reason to restart goes through it.
func (w *worker) restartInto() {
	w.startMu.Lock()
	w.reexec = true
	w.startMu.Unlock()
	w.upgraded = true
}

// restarting reports that this process should hand over now. The next one would
// start On again, so while the owner has it Off this one stays until Off ends it.
func (w *worker) restarting() bool { return w.upgraded && !w.isOff() }

func (w *worker) isOff() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.off
}

func (w *worker) replaced() bool { return w.cfg.Replaced != nil && w.cfg.Replaced() }

// leavingLocked reports that no launch may start in this process. A launch runs the
// installed binary as its supervisor, so it must not follow a replacement
// this process has not taken over from yet. Callers hold startMu.
func (w *worker) leavingLocked() bool {
	return w.reexec || w.replaced()
}

// observe takes one sample, or with full false only the memory reading, and
// applies the worker's own rules to it: memory v2 R4's immediate stop as soon
// as memory is read, and on a full sample what gives way to the owner
// once the slower host readings finish.
func (w *worker) observe(ctx context.Context, full bool) {
	if full {
		w.checkRecoveredExits()
	}
	w.memoryRead.Lock()
	unlock := sync.OnceFunc(w.memoryRead.Unlock)
	defer unlock()
	w.mu.Lock()
	inv, retain := w.inventory, !w.noRetainedData
	recoverBuilds := !w.saved && w.prevSession != ""
	probeGeneration, paired := w.probeGeneration, w.unpaired == 0
	w.memoryProbes++
	w.memoryWait = contract.MemoryPeriod // sooner only if this reading says so, not if it fails
	if full {
		w.hostProbes++
	}
	var procs []contract.Process
	var steps map[contract.AttemptRef]contract.AttemptRef
	var live []*attempt
	for _, a := range w.attempts {
		tree := a.tree()
		if tree == nil {
			continue
		}
		procs = append(procs, tree)
		if a.live() {
			live = append(live, a)
		} else {
			if steps == nil {
				steps = make(map[contract.AttemptRef]contract.AttemptRef)
			}
			steps[a.supervisor.Ref()] = a.ref
		}
	}
	w.mu.Unlock()
	// A reading that straddled a launch cannot pair the host with its
	// attempts. The caller holds w.mu.
	pairedLocked := func() bool {
		if paired && probeGeneration == w.probeGeneration {
			return true
		}
		if w.unpaired == 0 {
			w.requestSample()
		}
		return false
	}
	applied := false
	apply := func(s contract.Sample) {
		defer unlock()
		w.mu.Lock()
		defer w.mu.Unlock()
		applied = true
		w.memoryProbes--
		if steps != nil {
			s.Attempts = slices.Clone(s.Attempts)
			for i, r := range s.Attempts {
				if ref, ok := steps[r.Ref]; ok {
					s.Attempts[i].Ref = ref
				}
			}
		}
		// Keep local pressure and memory rules active even when this probe
		// straddled a launch and cannot establish room for another grant.
		if !pairedLocked() {
			s.MemoryStale = true
		}
		// What ended meanwhile has given its memory back, and this reading
		// can't show that yet.
		back := uint64(0)
		for _, a := range live {
			if a.live() {
				continue
			}
			if i := slices.IndexFunc(s.Attempts, func(r contract.AttemptReading) bool { return r.Ref == a.ref && !r.Incomplete }); i >= 0 {
				back = contract.AddBytes(back, s.Attempts[i].Releasable("ram"))
			} else {
				back = math.MaxUint64 // nobody knows how much
			}
		}
		w.applyLocked(s, back)
	}
	buildCPUs := w.readBuilds(w.clock.Now())
	var s contract.Sample
	var err error
	if full {
		s, err = w.cfg.Prober.Sample(ctx, procs, apply)
	} else if s, err = w.cfg.Prober.Memory(ctx, procs); err == nil {
		apply(s)
	}
	if err != nil {
		w.mu.Lock()
		if !applied {
			w.memoryProbes--
			w.memoryFailed = true
		}
		if full {
			w.hostProbes--
			w.diskFailed = true
		}
		w.mu.Unlock()
		log.Printf("worker: sample (full %t): %v", full, err)
		return
	}
	if !full {
		return
	}
	s.BuildCPUs = min(buildCPUs, max(0, float64(inv.LogicalCPUs)-s.FreeCPUs))
	s.FreeCPUs += s.BuildCPUs
	var ready, cached []string
	var builds map[string]contract.EnvironmentPreparation
	if s.HasVolumeLedger() {
		// Only credit content published before this free-space reading.
		// Inventory and receipts advance together on a full sample.
		if retain {
			ready, builds = w.readyInventory(inv, recoverBuilds)
			cached = w.cfg.Stager.Cached()
		} else if inv.KeepsEnvironments() {
			ready = w.keptEnvironments(inv)
		}
		s.Disk = files.SampleWrites(w.cfg.Sweeper, s.Disk)
		s.DiskAt = w.clock.Now()
		s.DiskStale = s.DiskStale || slices.ContainsFunc(s.Disk, func(v contract.DiskVolume) bool { return v.WritesUnpaired })
	}
	if !retain && files.SharedOver(w.cfg.Sweeper, w.cfg.Node.CacheRoot) {
		// The cleaner asks for a reading when it is done, and without contact
		// with the queue it may remove nothing.
		w.mu.Lock()
		now := w.clock.Now()
		due := !now.Before(w.sharedAsked.Add(w.period))
		if due {
			w.sharedAsked = now
		}
		w.mu.Unlock()
		if due {
			select {
			case w.diskWake <- struct{}{}:
			default:
			}
		}
	}
	if s.Owner.Personal {
		path := filepath.Join(w.cfg.Node.StateRoot, contract.LocalProcessSampleFile)
		data, err := json.Marshal(contract.LocalProcessSample{At: s.At, Processes: s.LocalProcesses})
		if err == nil {
			if err := writeAtomic(path, data); err != nil {
				_ = os.Remove(path) // never present a superseded sample as current
			}
		}
	}
	s.LocalProcesses = nil
	// Small local files the job writes, read outside the lock. A file that
	// vanished because the attempt just ended reads as unknown.
	type attemptFiles struct {
		progress   *contract.ProgressReport
		checkpoint *contract.FileCheckpoint
	}
	read := make([]attemptFiles, len(live))
	for i, a := range live {
		read[i].progress = readProgress(a.dirs, w.clock.Now())
		if a.savesSomething() {
			read[i].checkpoint = localCheckpoint(a.dirs.Checkpoint)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hostProbes--
	for i, a := range live {
		if read[i].progress != nil { // a missing or invalid file keeps the last good report
			a.progress = read[i].progress
		}
		a.checkpoint = read[i].checkpoint
	}
	matched := pairedLocked()
	if matched {
		if w.prefetchHint != "" && !slices.Equal(w.diskCached, cached) {
			w.poke()
		}
		w.diskReady, w.diskCached = ready, cached
		w.diskBuilds = builds
	}
	w.applyHostLocked(s, matched)
}

type gpuServerRunner interface {
	KeepGPUServer(ctx context.Context, changed func())
	GPUServerMissing() time.Time // since when, zero while there is one
}

func (w *worker) markGPUServer(pools []contract.Pool) {
	runner, ok := w.cfg.Runner.(gpuServerRunner)
	for i := range pools {
		if ok && pools[i].Name == "ram" {
			pools[i].NoGPUServerSince = runner.GPUServerMissing()
		}
		pools[i].NoGPUServer = !pools[i].NoGPUServerSince.IsZero()
	}
}

// applyLocked takes a memory reading's pools and attempts and applies the
// memory rule. It leaves the last host reading in place. back is what jobs that
// ended since the reading began held in it.
func (w *worker) applyLocked(s contract.Sample, back uint64) {
	paired := !s.MemoryStale
	w.memoryFailed = !paired
	s.Pools, s.Attempts = w.withoutDropsLocked(slices.Clone(s.Pools)), slices.Clone(s.Attempts)
	if !s.DeviceAt.IsZero() && s.At.Sub(s.DeviceAt) > contract.DeviceMemoryFreshFor {
		for i := range s.Attempts {
			if a := w.attempts[s.Attempts[i].Ref]; a != nil && a.launch.Variant.Target.Platform == "cuda" {
				s.Attempts[i].Incomplete, s.Attempts[i].DeviceMissing = true, true
			}
		}
	}
	w.watchFreeRAM(s)
	w.markGPUServer(s.Pools)
	w.checkPreparations(s)
	if w.memoryRule(s, back) {
		w.poke()
	}
	// A relay can still be draining after its supervisor has exited.
	w.retireDeviceUses()
	for i, r := range s.Attempts {
		if a := w.attempts[r.Ref]; a != nil {
			incomplete := r.Incomplete
			if incomplete {
				r = a.reading
				from := a.deviceMemoryAt
				if started := a.mainStarted(); started != nil && started.After(from) {
					from = *started
				}
				if !s.Attempts[i].DeviceMissing || !from.IsZero() && s.At.Sub(from) > contract.DeviceMemoryFreshFor {
					r.Ref, r.Clean = a.ref, false
				}
				r.Containers = s.Attempts[i].Containers
			} else if a.reading.Ref == a.ref {
				r.Clean = r.Clean && a.reading.Clean
				for pool, peak := range a.reading.HighWater {
					if r.HighWater == nil {
						r.HighWater = map[string]uint64{}
					}
					r.HighWater[pool] = max(r.HighWater[pool], peak)
				}
			}
			if a.deviceUse.observed && !a.deviceUse.uncertain {
				r.DeviceOverlap = a.deviceUse.overlap
				if a.deviceUse.peers > 0 {
					r.DeviceOverlap += max(0, s.At.Sub(a.deviceUse.since))
				}
			}
			if !incomplete {
				a.deviceMemoryAt = s.DeviceAt
				r.Waited += a.waitedBefore
				if now := s.At.Sub(a.rec.StartedAt); r.Waited-a.waitedKept > now/50 { // a crash forgets that much at most
					a.waitedKept = r.Waited
					go keepWaited(a.dirs, r.Waited)
				}
				r.Quiet = a.observeQuiet(s.At, r)
				if a.checking {
					r.SetupQuiet = a.observeCheck(s.At, r)
				}
				a.observeCores(s.At, r.CPUSeconds)
				if now := a.coreLog.now(a.rec.StartedAt, s.At, r); now != nil {
					r.Cores, r.Wants = now.cores, &now.wants
				}
			}
			a.reading = r
			if incomplete {
				// The last good footprint is not paired with today's free
				// reading. Keep its peak, but give no credit against the hold.
				r.Ref, r.Footprint = a.ref, nil
			}
			s.Attempts[i] = r
		}
	}
	w.backgroundRule()
	if paired {
		w.memoryGeneration = w.probeGeneration
		w.sample.Sequence++
		w.sample.At, w.sample.Pools, w.sample.Attempts = s.At, s.Pools, s.Attempts
		w.sample.MemoryStale = s.MemoryStale
		if w.refreshRAM || w.reportFreshMemory && !w.awaitingHost && hasRAM(s) {
			// A heartbeat can miss each fresh sample when the two loops
			// run at the same cadence. Send the paired reading promptly.
			w.refreshRAM, w.reportFreshMemory = false, false
			w.poke()
		}
	}
}

// applyHostLocked takes the rest of a full sample. Its memory part was
// applied when it was read, and newer readings may have followed.
func (w *worker) applyHostLocked(s contract.Sample, publish bool) {
	for _, r := range s.Attempts {
		if a := w.attempts[r.Ref]; a != nil && a.phase == contract.PhaseRunning && !r.Incomplete {
			a.beside.observe(s, r, w.inventory.LogicalCPUs)
		}
	}
	if dt := s.At.Sub(w.hostAt).Seconds(); dt > 0 && s.DiskBytes >= w.diskBytes && !w.hostAt.IsZero() {
		s.DiskRate = float64(s.DiskBytes-w.diskBytes) / dt
	}
	w.freeGoneLocked(&s)
	w.hostAt, w.diskBytes = s.At, s.DiskBytes
	if p := w.firstToYield(func(p *preparation) bool { return !p.boundedDisk }); p != nil && slices.ContainsFunc(s.Disk, func(v contract.DiskVolume) bool {
		return v.CacheRoot && !v.WritesUnpaired && v.TotalBytes > 0 && v.FreeBytes < files.Floor(v.TotalBytes)
	}) {
		// Ordinary installers can outgrow their estimate. An isolated one can't
		// write past what was reserved above the floor, nor reserve more below
		// it, so something else took this space.
		w.interruptPreparation(p, w.sample, "disk", "", errPreparationPressure)
	}
	if publish {
		last := w.sample
		s.Sequence, s.At, s.MemoryStale, s.Pools, s.Attempts = last.Sequence, last.At, last.MemoryStale, last.Pools, last.Attempts
		if last.CPU != nil && last.CPU.AfterExit != nil && s.CPU != nil && last.CPU.AfterExit.At.After(s.CPU.At) {
			reading := *s.CPU
			reading.AfterExit = last.CPU.AfterExit
			s.CPU = &reading
		}
		w.sample = s
		w.diskFailed = false
		cores := w.inventory.LogicalCPUs
		exitRoomChanged := (s.CPU != nil && s.CPU.ExitCredit > 0 || last.CPU != nil && last.CPU.ExitCredit > 0) &&
			s.MeasuredCPUs(cores) != last.MeasuredCPUs(cores)
		if w.awaitingHost || w.reportFreshHost || exitRoomChanged {
			w.awaitingHost, w.reportFreshHost = false, false
			w.poke()
		}
	}
	before := w.phasesLocked()
	w.ownerHere = s.Owner.Personal && s.Owner.OwnerHere
	w.backgroundRule()
	if !maps.Equal(before, w.phasesLocked()) {
		w.poke() // report a stop now, not at the next period
	}
}

func (w *worker) phasesLocked() map[contract.AttemptRef]contract.AttemptPhase {
	out := make(map[contract.AttemptRef]contract.AttemptPhase, len(w.attempts))
	for ref, a := range w.attempts {
		out[ref] = a.phase
	}
	return out
}

// Mount proofs and cleanup can block on storage. Keep them off both the
// check-in loop and the sampler that supplies RAM admission evidence.
func (w *worker) wheelViewLoop(ctx context.Context) {
	for ctx.Err() == nil {
		w.refreshWheelViews(ctx)
		select {
		case <-ctx.Done():
			return
		case <-w.clock.After(w.currentPeriod()):
		}
	}
}

func (w *worker) refreshWheelViews(ctx context.Context) {
	if w.wheelViewProbe == nil {
		return
	}
	w.mu.Lock()
	if w.inventory.WheelImageViewFailure != "" {
		w.mu.Unlock()
		return
	}
	logFailure := !w.wheelViewsChecked || w.wheelViewsProven
	w.mu.Unlock()
	err := w.wheelViewProbe(ctx, filepath.Join(attemptsDir(w.cfg.Node.StateRoot), "environment-view"), func() {
		w.mu.Lock()
		w.wheelViewsChecked, w.wheelViewsProven = false, false
		w.mu.Unlock()
		w.poke()
	})
	w.setWheelViewsProven(err == nil)
	if err != nil && logFailure {
		log.Printf("worker: verified wheel image view unavailable: %v", err)
	}
}

func (w *worker) setWheelViewsProven(proven bool) {
	w.mu.Lock()
	changed := !w.wheelViewsChecked || w.wheelViewsProven != proven
	w.wheelViewsChecked, w.wheelViewsProven = true, proven
	w.mu.Unlock()
	if changed {
		w.poke()
	}
}

func (w *worker) withdrawWheelViews(launchCtx context.Context, reason string) {
	w.mu.Lock()
	if launchCtx.Err() != nil {
		w.mu.Unlock()
		return
	}
	first := w.inventory.WheelImageViewFailure == ""
	w.inventory.WheelImageViewFailure = reason
	w.inventory.WheelImages, w.sentInv = false, false
	w.mu.Unlock()
	if first {
		log.Printf("worker: verified wheel image view unavailable: %s", reason)
	}
	w.poke()
}

// Wait for inherited commands with older filesystem policies to leave
// before the worker downloads its first project wheel or advertises an image.
func (w *worker) wheelImagesReadyLocked() bool {
	if !w.wheelViewsProven || w.inventory.WheelImageViewFailure != "" {
		return false
	}
	for _, a := range w.attempts {
		if !a.rec.ShieldsWheelCache && a.rec.Result == nil &&
			a.phase != contract.PhaseExited && a.phase != contract.PhaseReleased && a.phase != contract.PhaseRefused {
			return false
		}
	}
	return true
}

func (w *worker) setNeeded(keys map[string]string, version string) {
	w.cfg.Sweeper.SetNeeded(keys)
	w.mu.Lock()
	w.neededVersion = version
	w.mu.Unlock()
}

func (w *worker) checkin() contract.Checkin {
	w.mu.Lock()
	inv, retain, pairedDisk := w.inventory, !w.noRetainedData, w.sample.HasVolumeLedger()
	launcherPending := w.launcherPending
	recoverBuilds := !w.saved && w.prevSession != ""
	w.mu.Unlock()
	var ready, cached []string
	var builds map[string]contract.EnvironmentPreparation
	if retain && !pairedDisk {
		ready, builds = w.readyInventory(inv, recoverBuilds)
		cached = w.cfg.Stager.Cached()
	} else if !pairedDisk && inv.KeepsEnvironments() {
		ready = w.keptEnvironments(inv)
	}
	var buildStaging map[string]uint64
	// An ended cluster only needs a check-in to send the signed move.
	// Do not make that round wait for a staging-size file read.
	if w.cfg.Cluster == "" {
		if cache, ok := w.cfg.Envs.(interface{ IsolatedStaging() map[string]uint64 }); ok {
			buildStaging = cache.IsolatedStaging()
		}
	}
	var unavailable []contract.AttemptRef
	if runner, ok := w.cfg.Runner.(interface {
		DarwinJobSlots() (int, []contract.AttemptRef)
	}); ok {
		inv.DarwinJobSlots, unavailable = runner.DarwinJobSlots()
	}
	if runner, ok := w.cfg.Runner.(interface{ DarwinPlainJobFailure() string }); ok && !launcherPending {
		inv.DarwinPlainJobFailure = runner.DarwinPlainJobFailure()
	}
	var leased []contract.AttemptRef
	if runner, ok := w.cfg.Runner.(interface{ DarwinJobLeases() []contract.AttemptRef }); ok {
		leased = runner.DarwinJobLeases()
	}
	if runner, ok := w.cfg.Runner.(interface {
		DarwinJobRetirement() contract.DarwinJobRetirement
	}); ok {
		inv.DarwinJobRetirement = runner.DarwinJobRetirement()
	}
	care := machine.Care()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inventory.MachineCare != care {
		w.inventory.MachineCare, w.sentInv = care, false
	}
	if !retain {
		if w.sample.HasVolumeLedger() && inv.KeepsEnvironments() {
			ready = w.diskReady
		}
		ready = append(w.cfg.Envs.AttemptFailures(w.inventory), ready...)
	} else if w.sample.HasVolumeLedger() {
		ready, cached, builds = w.diskReady, w.diskCached, w.diskBuilds
	}
	if w.inventory.DarwinJobSlots != inv.DarwinJobSlots {
		w.inventory.DarwinJobSlots, w.sentInv = inv.DarwinJobSlots, false
	}
	if w.inventory.DarwinPlainJobFailure != inv.DarwinPlainJobFailure {
		w.inventory.DarwinPlainJobFailure, w.sentInv = inv.DarwinPlainJobFailure, false
	}
	if w.inventory.DarwinJobRetirement != inv.DarwinJobRetirement {
		previous := w.inventory.DarwinJobRetirement
		if inv.DarwinJobRetirement.PendingCleanup > 0 &&
			(previous.PendingCleanup == 0 || previous.Retired != inv.DarwinJobRetirement.Retired) {
			select {
			case w.repairWake <- struct{}{}:
			default:
			}
		}
		w.inventory.DarwinJobRetirement, w.sentInv = inv.DarwinJobRetirement, false
	}
	viewsReady := w.wheelImagesReadyLocked()
	proofPending := w.wheelViewProbe != nil && w.inventory.WheelImageViewFailure == "" &&
		(!w.wheelViewsChecked || w.wheelViewsProven && !viewsReady)
	if w.inventory.WheelImages != viewsReady || w.inventory.WheelImageProbePending != proofPending {
		w.inventory.WheelImages, w.inventory.WheelImageProbePending, w.sentInv = viewsReady, proofPending, false
	}
	if w.isolatesBuilds {
		state := contract.IsolatedViewsPending
		if w.inventory.WheelImageViewFailure != "" {
			state = w.inventory.WheelImageViewFailure
		} else if w.inventory.WheelImages {
			state = "ready"
		}
		if w.inventory.IsolatedEnvironmentBuilds != state {
			w.inventory.IsolatedEnvironmentBuilds, w.sentInv = state, false
		}
	}
	w.setupOffered = w.setupLimitLocked()
	c := contract.Checkin{
		Machine:            w.cfg.Node.Host,
		Session:            w.session,
		PreviousSession:    w.prevSession,
		Ledger:             w.ledger,
		Version:            w.cfg.Version,
		Sample:             w.sample,
		Ready:              ready,
		SetupPermits:       w.setupOffered,
		Prewarm:            retain,
		ParallelBuilds:     true,
		PrewarmReceipts:    true,
		SupportsSharedHost: true,
		PublicEnvironments: retain,
		BuildStaging:       buildStaging,
		Cached:             cached,
		Attempts:           []contract.AttemptReport{},
		NeededVersion:      w.neededVersion,
	}
	if _, ok := w.cfg.API.(contract.PrefetchSource); ok && retain && w.ledger != "" {
		c.Sample.InputFetch = &contract.InputFetch{Job: w.prefetchActive, Failed: w.prefetchFailed, Failure: w.prefetchFailure}
		w.modelProgress.Report(c.Sample.InputFetch)
	}
	c.Sample.Relieves = true
	c.BuildRAM = w.cleanupRAMLocked()
	c.BuildCleanup = w.stoppingLocked() > 0
	c.Environments = maps.Clone(w.prepReports)
	maps.DeleteFunc(c.Environments, func(key string, r contract.EnvironmentPreparation) bool {
		return r.State == contract.EnvironmentReady && (!retain || !slices.Contains(ready, key))
	})
	if retain && recoverBuilds && len(builds) != 0 {
		if c.Environments == nil {
			c.Environments = make(map[string]contract.EnvironmentPreparation)
		}
		maps.Copy(c.Environments, builds)
	}
	for _, cleanup := range w.buildCleanup {
		c.Environments = putCleanupReport(c.Environments, "preparation/"+cleanup.id,
			cleanup.pending, w.clock.Now().Sub(cleanup.since), 0)
	}
	if cache, ok := w.cfg.Envs.(interface{ Leftovers() []env.Leftover }); ok {
		for _, l := range cache.Leftovers() {
			c.Environments = putLeftoverReport(c.Environments, l, w.clock.Now())
		}
	}
	// A check-in carries one build's log. The queue settles a failure on its
	// first report, so another failure waits for the round with its own log.
	for i, l := range w.prepLogs {
		if i == 0 {
			c.PreparationLog = &l
			continue
		}
		for key, r := range c.Environments {
			if r.PrepareID == l.PrepareID {
				c.Environments[key] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: r.PrepareID}
			}
		}
	}
	for _, prep := range w.preparations {
		// An installer publishes the cache marker before returning to
		// this lock. Keep its final receipt and readiness in one round.
		if i := slices.Index(c.Ready, prep.key); i >= 0 {
			c.Ready = slices.Delete(slices.Clone(c.Ready), i, i+1)
		}
		if c.Environments == nil {
			c.Environments = map[string]contract.EnvironmentPreparation{}
		}
		report := contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, PrepareID: prep.id, Share: prep.share, HeldRAM: prep.usedRAM, ShortRAM: max(prep.shortRAM, prep.lastShort.Once, prep.lastShort.Most)}
		report.RegistryWait = prep.registryWait
		if report.RegistryWait {
			report.Detail = "waiting for the package registry to recover. Last completed step: started the installer"
		}
		if elapsed := w.clock.Now().Sub(prep.started); prep.running && !report.RegistryWait && prep.ctx.Err() == nil {
			report.BuildElapsed = &elapsed
		}
		c.Environments[prep.key] = report
	}
	c.Sample.DarwinJobsUnavailable, c.Sample.DarwinJobsTaken = unavailable, 0
	for _, ref := range leased {
		if w.attempts[ref] == nil {
			c.Sample.DarwinJobsTaken++
		}
	}
	if len(unavailable) > 0 {
		c.Sample.DarwinRepair.RetryAt = w.darwinRepair.RetryAt
		if slices.Equal(unavailable, w.repairAccounts) {
			c.Sample.DarwinRepair = w.darwinRepair
		} else {
			select {
			case w.repairWake <- struct{}{}:
			default:
			}
		}
	}
	// Only a paired full sample renews disk evidence. It can take time
	// for a device probe to finish. Local admission still checks volume
	// room before staging or reserving bytes for a build.
	c.Sample.DiskStale = c.Sample.DiskStale || w.diskFailed
	c.Sample.MemoryStale = w.memoryStaleLocked()
	c.Sample.LauncherPending = launcherPending
	w.reportFreshMemory = c.Sample.MemoryStale || !hasRAM(c.Sample)
	// An idle worker has no memory ticks. Repair a failed or absent
	// reading alongside this check-in. A launch and a probe in progress
	// already arrange their own replacement. Only recovery wakes a report.
	if w.reportFreshMemory && !w.awaitingHost && w.unpaired == 0 && w.memoryProbes == 0 {
		select {
		case w.retryMemory <- struct{}{}:
		default:
		}
	}
	w.reportFreshHost = w.hostProbes != 0
	if !w.sentInv {
		inv := w.inventory
		_, inv.ResidentStages = w.cfg.API.(contract.PipelineControl)
		c.Inventory = &inv
	}
	for _, a := range w.attempts {
		report := a.report()
		if report.StartedAt != nil && report.Phase == contract.PhaseRunning {
			// The queue uses only the first report. Advancing the clock here
			// would invalidate a large evidence upload on every heartbeat.
			if a.firstRunReport == nil {
				elapsed := max(0, w.clock.Now().Sub(*report.StartedAt))
				a.firstRunReport = &elapsed
			}
			report.RunBeforeReport = *a.firstRunReport
		}
		c.Attempts = append(c.Attempts, report)
		if !a.cleanupSince.IsZero() {
			c.BuildCleanup = c.BuildCleanup || !a.stuck()
			key := fmt.Sprintf("attempt/%s/%d", a.ref.Job, a.ref.Attempt)
			c.Environments = putCleanupReport(c.Environments, key, a.cleanupPending,
				w.clock.Now().Sub(a.cleanupSince), a.launch.Expected["ram"])
		}
	}
	// An exit can race the sampler. Report the next paired reading
	// promptly so the planner can refill the released room.
	for _, r := range c.Sample.Attempts {
		if a := w.attempts[r.Ref]; a != nil && a.phase == contract.PhaseExited {
			w.reportFreshMemory = true
			break
		}
	}
	slices.SortFunc(c.Attempts, func(x, y contract.AttemptReport) int { return compareRef(x.Ref, y.Ref) })
	return c
}

func hasRAM(s contract.Sample) bool {
	return slices.ContainsFunc(s.Pools, func(p contract.Pool) bool { return p.Name == "ram" })
}

func (w *worker) memoryStaleLocked() bool {
	return w.awaitingHost || w.refreshRAM || w.memoryFailed || w.memoryProbes != 0 || w.memoryGeneration != w.probeGeneration || w.unpaired != 0
}

// Probe only tools named by jobs. Keep watching those names after a trial
// ends so a subsequent resolution sees installations and replacements. The
// initial executable reads and any guest RPC run outside the heartbeat.
func (w *worker) answerTools(names []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, name := range names {
		if !slices.Contains(w.toolNames, name) {
			w.toolNames = append(w.toolNames, name)
		}
	}
	if len(w.toolNames) == 0 || w.toolCheck != nil {
		return
	}
	now := w.clock.Now()
	if len(names) == 0 && now.Before(w.nextTools) {
		return
	}
	w.nextTools = now.Add(w.period)
	req := env.ToolCheck{Names: slices.Clone(w.toolNames)}
	w.toolCheck = make(chan struct{})
	w.wg.Go(func() {
		w.probeTools(w.ctx, req)
		w.mu.Lock()
		close(w.toolCheck)
		w.toolCheck = nil
		w.mu.Unlock()
	})
}

type laneToolProbe interface {
	// Keys are "os/arch". A lane may be absent if the guest did not answer.
	LaneTools(context.Context, env.ToolCheck) map[string]map[string]string
}

// Serialize answers with the last check immediately before a process start.
// Only the inventory swap needs the worker lock.
func (w *worker) probeTools(ctx context.Context, req env.ToolCheck) contract.Inventory {
	w.toolMu.Lock()
	defer w.toolMu.Unlock()
	if probe, ok := w.cfg.Prober.(laneToolProbe); ok {
		return w.answerLaneTools(ctx, probe, req)
	}
	found := w.tools.Versions(ctx, req)
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() == nil && recordToolChecks(&w.inventory.ToolsAsked, &w.inventory.Tools, &w.inventory.ToolVersions, req.Names, found) {
		w.sentInv = false
		w.poke()
	}
	return w.inventory
}

func (w *worker) answerLaneTools(ctx context.Context, probe laneToolProbe, req env.ToolCheck) contract.Inventory {
	limited, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	found := probe.LaneTools(limited, req)
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() != nil {
		return w.inventory
	}
	lanes := slices.Clone(w.inventory.Lanes)
	changed := false
	for i := range lanes {
		l := &lanes[i]
		tools, checked := found[l.Kind.OS+"/"+l.Kind.Arch]
		if l.ToolProbeFailed == checked {
			l.ToolProbeFailed = !checked
			changed = true
		}
		if checked && recordToolChecks(&l.ToolsAsked, &l.Tools, &l.ToolVersions, req.Names, tools) {
			changed = true
		}
	}
	if changed {
		w.inventory.Lanes, w.sentInv = lanes, false
		w.poke()
	}
	return w.inventory
}

// Published slices and maps belong to earlier, possibly frozen check-ins.
// A partial launch check can replace just the tools that launch uses.
func recordToolChecks(asked, found *[]string, versions *map[string]string, checked []string, present map[string]string) bool {
	next := slices.Clone(*asked)
	revisions := make(map[string]string, len(*versions))
	maps.Copy(revisions, *versions)
	for _, name := range checked {
		next = append(next, name)
		delete(revisions, name)
	}
	maps.Copy(revisions, present)
	slices.Sort(next)
	next = slices.Compact(next)
	if slices.Equal(*asked, next) && maps.Equal(*versions, revisions) {
		return false
	}
	*asked, *found, *versions = next, slices.Sorted(maps.Keys(revisions)), revisions
	return true
}

func sameInventory(sent, current contract.Inventory) bool {
	// A durable check-in can round-trip through JSON, where omitted fields
	// can make nil and empty slices indistinguishable.
	a, aErr := json.Marshal(sent)
	b, bErr := json.Marshal(current)
	return aErr == nil && bErr == nil && bytes.Equal(a, b)
}

// apply carries out a reply. Every directive is idempotent by Ref.
func (w *worker) apply(reply contract.CheckinReply) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, ref := range reply.Stale {
		if a := w.attempts[ref]; a != nil {
			w.abandonLocked(a, reply.CustodyProofs)
		}
	}
	for _, d := range reply.Directives {
		a := w.attempts[d.Ref]
		switch d.Action {
		case contract.ActStart:
			if a == nil && !w.off && !w.reclaiming[d.Ref] && d.Permit == nil && d.Launch != nil && d.Launch.Ref == d.Ref {
				w.startLocked(*d.Launch)
			}
		case contract.ActStop:
			if a != nil {
				w.haltLocked(a, stopReq{cause: d.Cause, save: d.Save, grace: d.Grace})
			}
		case contract.ActKill:
			if a == nil {
				continue
			}
			// An older queue can escalate an existing save order on its
			// own clock. Once this worker has accepted the save, its timer
			// owns that escalation. A separate cancellation still wins.
			if a.stop != nil && a.stop.save && a.stop.cause == d.Cause && d.Cause != contract.StopCancel {
				continue
			}
			w.haltLocked(a, stopReq{cause: d.Cause, kill: true})
		case contract.ActRank:
			if a != nil && a.live() && a.stop == nil { // one asked to leave already comes first
				a.rankLocked(d.Priority)
			}
		case contract.ActRelease:
			if a != nil {
				a.discard = a.phase == contract.PhaseRefused || d.ResultAbandoned
				// Check-in can confirm the exact transfer before Complete's
				// response reaches the worker, including after a restart.
				terminal := a.phase == contract.PhaseExited || a.phase == contract.PhaseRefused
				if d.ResultAccepted && terminal && a.dirs.Root != "" && (a.rec.PrivateData || a.rec.Result != nil) {
					a.settled = true
				}
				w.releaseLocked(a)
			}
		default:
			log.Printf("worker: %v: unsupported directive action %q", d.Ref, d.Action)
		}
	}
}

// signal handles one host signal between check-ins. Owner return and wake
// are seen by the next sample, which the sampler takes at once.
func (w *worker) signal(ctx context.Context, s contract.HostSignal) {
	switch s {
	case contract.SignalInventory:
		w.mu.Lock()
		w.readInv = true
		w.mu.Unlock()
	case contract.SignalSleepSoon:
		w.stopPreparations()
		w.sleep(ctx)
	case contract.SignalWoke:
		w.mu.Lock()
		w.asleep = false
		w.mu.Unlock()
	}
}

// refreshInventory reports whether it read the inventory. If not, the next
// sample tries again.
func (w *worker) refreshInventory(ctx context.Context) bool {
	inv, err := w.cfg.Prober.Inventory(ctx)
	if err != nil {
		log.Printf("worker: inventory: %v", err)
		w.mu.Lock()
		w.readInv = true
		w.mu.Unlock()
		return false
	}
	w.ramProbeInventory(&inv)
	w.mu.Lock()
	// PATH checks refresh independently of hardware.
	inv.ToolVersions = w.inventory.ToolVersions
	inv.BinarySHA256, inv.WorkerService, inv.MovesJobs = w.inventory.BinarySHA256, w.inventory.WorkerService, w.inventory.MovesJobs
	inv.Tools, inv.ToolsAsked = w.inventory.Tools, w.inventory.ToolsAsked
	inv.DarwinJobSlots = w.inventory.DarwinJobSlots
	inv.DarwinPlainJobFailure = w.inventory.DarwinPlainJobFailure
	inv.DarwinJobRetirement = w.inventory.DarwinJobRetirement
	inv.WheelImages, inv.SourceParts = w.inventory.WheelImages, w.inventory.SourceParts
	inv.WheelImageProbePending = w.inventory.WheelImageProbePending
	inv.WheelImageViewFailure = w.inventory.WheelImageViewFailure
	inv.IsolatedEnvironmentBuilds = w.inventory.IsolatedEnvironmentBuilds
	inv.TargetedIsolatedStaging, inv.UnhashedImages = w.inventory.TargetedIsolatedStaging, w.inventory.UnhashedImages
	for i := range inv.Lanes {
		for _, old := range w.inventory.Lanes {
			if old.Kind.OS == inv.Lanes[i].Kind.OS && old.Kind.Arch == inv.Lanes[i].Kind.Arch {
				inv.Lanes[i].Tools, inv.Lanes[i].ToolsAsked = old.Tools, old.ToolsAsked
				inv.Lanes[i].ToolVersions, inv.Lanes[i].ToolProbeFailed = old.ToolVersions, old.ToolProbeFailed
			}
		}
	}
	w.inventory, w.sentInv = inv, false
	w.mu.Unlock()
	w.poke()
	return true
}

func (w *worker) ramProbeInventory(inv *contract.Inventory) {
	r, ok := w.cfg.Runner.(interface{ SupportsRAMProbe() bool })
	inv.RAMProbes = ok && inv.Containment == "cgroup-v2" && r.SupportsRAMProbe()
}

// sleep announces sleep. Once the queue has the notice it resumes this
// machine's attempts elsewhere from their last accepted save, so the local
// copies are let go now rather than racing them after wake. If the notice
// can't be sent, the attempts stay: the queue decides on wake, and lists any
// it moved in Stale. Either way no command begins here until a later check-in
// is answered, because the queue may move the job before its reply arrives.
func (w *worker) sleep(ctx context.Context) {
	w.mu.Lock()
	w.contact = noContact
	w.mu.Unlock()
	w.rounds.delivery++
	err := w.cfg.API.Sleep(ctx, contract.SleepNotice{Machine: w.cfg.Node.Host, Session: w.session,
		Delivery: w.rounds.delivery, Round: w.rounds.number})
	defer w.cfg.Prober.AllowSleep()
	if err != nil {
		log.Printf("worker: sleep notice: %v", err)
		return
	}
	w.letAllGo()
}

// letAllGo ends what runs here, because no result from it can count now.
func (w *worker) letAllGo() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.asleep = true // the queue moved this machine's work; it sleeps now
	for _, a := range w.attempts {
		if a.launch.NoRetainedData {
			// Sleep only ends executable grants. Reconcile any outstanding
			// result with the queue on wake before releasing its files.
			w.haltLocked(a, stopReq{})
			continue
		}
		w.abandonLocked(a, false)
	}
}

// goodbye tells the queue this machine is going, with the notice a machine
// sends before it sleeps, so the queue gives it nothing more and moves its
// work at once. A plain stop or restart with attempts here says nothing:
// they keep running for the next worker process, and moving them
// would run them twice.
func (w *worker) goodbye() {
	final := w.cfg.Final != nil && w.cfg.Final()
	if w.lastCheckin.IsZero() {
		if final {
			// The recovered attempts still belong to the prior session.
			// Stop their processes and keep custody until the queue can reconcile them.
			w.mu.Lock()
			for _, a := range w.attempts {
				if proc, ok := a.proc.(treeTiming); ok && !proc.TreeExitAt().IsZero() {
					continue // the result may still be draining its logs
				}
				// A recovered save has already received TERM. Do not leave its
				// escalation to a timer that ends with this worker.
				w.haltLocked(a, stopReq{cause: contract.StopLeave, kill: a.stop != nil && !a.xpu})
			}
			w.mu.Unlock()
			w.waitForTrees(true)
		}
		return
	}
	ends := final || w.cfg.Ends != nil && w.cfg.Ends()
	w.mu.Lock()
	if w.asleep {
		w.mu.Unlock()
		return // it has already said so
	}
	for _, a := range w.attempts {
		if !ends && a.phase != contract.PhaseReleased && a.phase != contract.PhaseRefused {
			w.mu.Unlock()
			return
		}
	}
	w.mu.Unlock()
	ctx, cancel := context.WithTimeout(w.ctx, goodbyeFor)
	defer cancel()
	w.sleep(ctx)
	w.endTrees(final)
}

const goodbyeFor = 5 * time.Second // most of what a service manager allows before it kills

// endTrees waits for the processes of attempts let go to end.
func (w *worker) endTrees(all bool) {
	if all {
		w.letAllGo()
	}
	w.waitForTrees(false)
}

func (w *worker) waitForTrees(held bool) {
	for deadline := time.Now().Add(goodbyeFor); time.Now().Before(deadline); {
		w.mu.Lock()
		busy := false
		for _, a := range w.attempts {
			busy = busy || (held || a.letGo) && a.holdsResources()
		}
		w.mu.Unlock()
		if !busy {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func compareRef(x, y contract.AttemptRef) int {
	if x.Job != y.Job {
		if x.Job < y.Job {
			return -1
		}
		return 1
	}
	return x.Attempt - y.Attempt
}
