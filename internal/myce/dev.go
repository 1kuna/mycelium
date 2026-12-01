package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type DevConfig struct {
	configureWorker                 func(*Worker)               // Test fixture for local worker inputs.
	WorkerTrace                     *DevWorkerTrace             // Optional in-memory fixture diagnostics.
	EnvironmentCacheLimit           int64                       // Optional explicit limit for isolated dev workers.
	environmentSizeLimit            func(string) (int64, error) // Test seam for worker cache headroom.
	SharedPressureSource            func(context.Context) (SharedHostPressure, error)
	OutputDeliveryRoot              string
	Devices                         int
	FakeUnifiedMemory               bool
	ProductionInfrastructureRetries *int
	FileStore                       string
	FileStoreLimit                  int64
	FileStoreProductionReserve      int64
	FileRetention                   time.Duration // Zero retains until release; the CLI passes its flag.
	CompletionWebhooksPath          string
	NASCheckpoints                  bool
	ExtensionRoot, JobFileRoot      string
	ModelRoot                       string // Optional shared model root; its hub/ folder serves model_snapshots.
	ModelHub                        string // Model hub endpoint for snapshots missing locally; empty uses HF_ENDPOINT, else the public hub.

	HostPolicies                          map[string]HostPolicy
	HostID                                string
	ProjectPolicies                       map[string]ProjectPolicy
	EnvironmentConfig                     EnvironmentCatalog
	ModelConfig                           ModelConfig
	Address, Database, Checkpoints, Token string
	GPU                                   string
	Environments, Models                  []string
	CPUReserveCores, CPUBudgetCores       int
	Workers                               int
	MemoryGB                              float64
	Interval                              time.Duration
}

// Dev runs the real API and command-executing workers with fake GPU inventory
// and an advance-only queue clock.
type Dev struct {
	workerWG  sync.WaitGroup
	stopQueue context.CancelFunc
	Queue     *Queue
	URL       string
	client    Client
	server    *http.Server
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	errors    chan error
	workers   map[string]time.Time // Last accepted check-ins before these workers start.
	stopped   <-chan struct{}
}

// Serve runs the foreground dev queue until its owner cancels or runtime fails.
func (c DevConfig) Serve(ctx context.Context, out io.Writer) error {
	d, err := StartDev(c)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Mycelium dev: %s · %d fake workers · token dev-token unless overridden\n", d.URL, c.Workers)
	select {
	case <-ctx.Done():
		return d.Close()
	case err := <-d.Errors():
		return errors.Join(err, d.Close())
	}
}

func StartDev(c DevConfig) (*Dev, error) {
	return startDev(c, nil)
}

// Configure test clocks and storage probes before queue/worker goroutines start.
func startDev(c DevConfig, configureQueue func(*Queue)) (*Dev, error) {
	if c.GPU == "" {
		c.GPU = "fake"
	}
	if !validGPU(c.GPU) {
		return nil, errors.New("invalid simulated GPU platform")
	}
	if c.Workers < 1 || (c.MemoryGB <= 0 && c.GPU != "cpu") || c.Token == "" || c.CPUReserveCores < 0 || c.CPUBudgetCores < 0 {
		return nil, errors.New("dev requires workers, positive memory, and a token")
	}
	if c.GPU == "cpu" {
		c.MemoryGB = 0
	}
	if c.Devices == 0 {
		c.Devices = 1
	}
	if c.Devices < 1 || c.Devices > 1 && (c.Workers != 1 || c.GPU != "fake") {
		return nil, errors.New("multiple fake GPUs require one fake machine worker")
	}
	if c.FakeUnifiedMemory && (c.Workers != 1 || c.GPU != "fake") {
		return nil, errors.New("fake unified memory requires one fake machine worker")
	}
	clock := &devClock{}
	if c.HostID == "" {
		c.HostID = "dev-host"
	}
	// Dev owns isolated fake worker spools and uses the ordinary state-root gate.
	roots := []string{filepath.Dir(c.Database), c.FileStore, c.Database + ".uploads"}
	for i := 0; i < c.Workers; i++ {
		dir := filepath.Join(filepath.Dir(c.Database), "workers", fmt.Sprintf("fake-%d", i+1))
		roots = append(roots, dir, filepath.Join(dir, "environment-cache"), filepath.Join(dir, "model-cache"), filepath.Join(dir, "file-cache"))
	}
	if err := PrepareStateRoots(roots...); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(c.Checkpoints, 0700); err != nil {
		return nil, err
	}
	limit := c.FileStoreLimit
	if limit == 0 {
		limit = 100 << 30
	}
	q, err := Open(c.Database, c.Checkpoints, clock, WithCheckpointShards(), WithFileStoreProductionReserve(c.FileStoreProductionReserve), WithOutputDeliveryRoot(c.OutputDeliveryRoot), WithFileStore(c.FileStore, limit, c.FileStore != "" && !c.NASCheckpoints))
	if err != nil {
		return nil, err
	}
	if configureQueue != nil {
		configureQueue(q)
	}
	if err = q.ConfigureCompletionWebhooks(c.CompletionWebhooksPath); err != nil {
		q.Close()
		return nil, err
	}
	if c.ProductionInfrastructureRetries != nil {
		if err = q.SetProductionInfrastructureRetries(*c.ProductionInfrastructureRetries); err != nil {
			q.Close()
			return nil, err
		}
	}
	if err = q.ConfigureFileRetention(c.FileRetention); err != nil {
		q.Close()
		return nil, err
	}
	if len(c.ModelConfig.Models) == 0 {
		c.ModelConfig.Models = []Model{{Name: "dev-model", Engine: "fake", Path: "fake", MemoryGB: 1, Platforms: []string{c.GPU}}}
	}
	for _, m := range c.ModelConfig.Models {
		if m.Engine != "fake" {
			q.Close()
			return nil, errors.New("dev requires fake model engines")
		}
	}
	if err = q.ConfigureEnvironments(c.EnvironmentConfig); err != nil {
		q.Close()
		return nil, err
	}
	if c.HostPolicies != nil {
		if err = q.ConfigureHosts(c.HostPolicies); err != nil {
			q.Close()
			return nil, err
		}
	}
	if c.ProjectPolicies != nil {
		if err = q.SeedProjects(c.ProjectPolicies); err != nil {
			q.Close()
			return nil, err
		}
	}
	if err = q.ConfigureModels(c.ModelConfig); err != nil {
		q.Close()
		return nil, err
	}
	// Mark the whole runtime before any worker can start a payload, including
	// jobs submitted to an isolated queue from a different process.
	memoryGuard, err := lockDevMemory(devMemoryGuardPath, unix.LOCK_SH)
	if err != nil {
		q.Close()
		return nil, err
	}
	listener, err := net.Listen("tcp", c.Address)
	if err != nil {
		memoryGuard.Close()
		q.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &Dev{Queue: q, URL: "http://" + listener.Addr().String(), cancel: cancel, errors: make(chan error, c.Workers+2), workers: make(map[string]time.Time), stopped: ctx.Done()}
	d.client = Client{URL: d.URL, Token: c.Token}
	targets := []ExtensionCheckTarget{}
	for i := 0; i < c.Workers; i++ {
		cache, err := filepath.Abs(filepath.Join(filepath.Dir(c.Database), "workers", fmt.Sprintf("fake-%d", i+1), "environment-cache"))
		if err != nil {
			listener.Close()
			memoryGuard.Close()
			q.Close()
			cancel()
			return nil, err
		}
		for device := 0; device < c.Devices; device++ {
			targets = append(targets, ExtensionCheckTarget{Host: c.HostID, Platform: c.GPU, Device: fmt.Sprint(device), EnvironmentCache: cache, OS: runtime.GOOS, Arch: runtime.GOARCH})
		}
	}
	clock.targets = targets
	handler := API{Queue: q, Token: c.Token}.Handler()
	if c.WorkerTrace != nil {
		handler = c.WorkerTrace.wrap(handler)
	}
	d.server = &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	queueCtx, stopQueue := context.WithCancel(context.Background())
	d.stopQueue = func() {
		// Close calls this only after the dev workers have released their
		// payloads. Keep the marker through the whole workload lifetime.
		stopQueue()
		memoryGuard.Close()
	}
	d.wg.Add(2)
	go func() {
		defer d.wg.Done()
		if err := d.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			d.errors <- err
		}
	}()
	go func() {
		defer d.wg.Done()
		if err := q.Run(queueCtx); err != nil {
			d.errors <- err
		}
	}()
	for i := 0; i < c.Workers; i++ {
		w := Worker{EnvironmentLimit: c.EnvironmentCacheLimit, environmentSizeLimit: c.environmentSizeLimit, sharedCPUDev: true, devEnvironmentSizing: true, SharedPressureSource: c.SharedPressureSource, CPUIsolationProbe: func(context.Context) error { return nil }, ExtensionRoot: c.ExtensionRoot, JobFileRoot: c.JobFileRoot, ModelRoot: c.ModelRoot, ModelHubURL: c.ModelHub, ModelConfig: c.ModelConfig, StateDir: filepath.Join(filepath.Dir(c.Database), "workers", fmt.Sprintf("fake-%d", i+1)), Client: d.client, Machine: Machine{CPUReserveCores: c.CPUReserveCores, CPUBudgetCores: c.CPUBudgetCores, HostMemoryMeasured: true, HostID: c.HostID, Device: "0", ID: fmt.Sprintf("fake-%d", i+1), GPU: c.GPU, FreeMemoryGB: c.MemoryGB, Environments: c.Environments, Models: c.Models}, Interval: c.Interval}
		w.Client.devWorkerTrace = c.WorkerTrace
		// Foreground Linux dev has no delegated cgroup. Reuse the sampled
		// owned-session guard rather than admitting unknown work unguarded.
		// Installed Linux workers still require their native kernel ceiling.
		if workerDevProcessMemory != nil {
			w.processMemory = workerDevProcessMemory()
		}
		if c.NASCheckpoints {
			w.CheckpointRoot = c.Checkpoints
		}
		if c.Devices > 1 || c.FakeUnifiedMemory {
			w.Machine.ID, w.Machine.Device = c.HostID, ""
			devices := []MachineDevice{}
			for index := 0; index < c.Devices; index++ {
				id := fmt.Sprint(index)
				device := MachineDevice{ID: id, Platform: "fake", Identity: "fake-" + id, Fingerprint: "fake", Selector: id, MemoryMode: "fixed", TotalMemoryGB: c.MemoryGB, BudgetGB: c.MemoryGB, FreeMemoryGB: c.MemoryGB}
				if c.FakeUnifiedMemory {
					device.MemoryMode, device.UnifiedMemory = "unified", true
				}
				devices = append(devices, device)
			}
			w.Machine.Devices = devices
			w.InventoryProbe = func(context.Context) ([]MachineDevice, error) { return append([]MachineDevice(nil), devices...), nil }
		}
		if c.configureWorker != nil {
			c.configureWorker(&w)
		}
		q.mu.Lock()
		var previous time.Time
		if m := q.s.Machines[w.Machine.ID]; m != nil {
			previous = m.LastSeen
		}
		q.mu.Unlock()
		d.workers[w.Machine.ID] = previous
		d.workerWG.Add(1)
		go func() {
			defer d.workerWG.Done()
			if err := w.Run(ctx); err != nil {
				d.errors <- err
			}

		}()
	}
	return d, nil
}

// WaitReady waits until every worker from this dev runtime has advertised its
// inventory in a committed check-in. Persisted inventory alone is not readiness.
// Queue commits wake the wait; caller cancellation and runtime errors bound it.
func (d *Dev) WaitReady(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		d.Queue.mu.Lock()
		ready := true
		for id, previous := range d.workers {
			m := d.Queue.s.Machines[id]
			if m == nil || m.Gone || m.Session == "" || m.LastSeen.Equal(previous) {
				ready = false
				break
			}
		}
		wake := d.Queue.wake
		d.Queue.mu.Unlock()
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-d.errors:
			return err
		case <-d.stopped:
			return context.Canceled
		case <-wake:
		}
	}
}

func (d *Dev) Client() Client       { return d.client }
func (d *Dev) Errors() <-chan error { return d.errors }
func (d *Dev) Close() error {
	// Keep the HTTP service alive while workers leave and finish uploading.
	d.cancel()
	d.workerWG.Wait()
	d.Queue.BeginShutdown()
	d.stopQueue()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := d.server.Shutdown(ctx)
	d.wg.Wait()
	return errors.Join(err, d.Queue.Close())
}
