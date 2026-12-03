package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// WorkerStartup resolves local hardware and joining credentials before running
// a foreground or installed worker.
type WorkerStartup struct {
	Worker               Worker
	Probe                MachineProbe
	Discovery            Discovery
	Invitation           *Invitation
	JoiningFile          string
	QueueAddressExplicit bool
	MemoryMode           string
	ExplicitGPUOptions   map[string]bool
	DeviceSettings       string
}

func (s WorkerStartup) Run(ctx context.Context, out, errOut io.Writer) error {
	w := s.Worker
	machine := &w.Machine
	if machine.CPUReserveCores < 0 || machine.CPUBudgetCores < 0 {
		return errors.New("CPU reserve and allowance must be nonnegative")
	}
	if machine.MaxJobs < 0 {
		return errors.New("max-jobs must be nonnegative")
	}
	gpu, err := detectJoinGPU(ctx, s.Probe, joinGPUOptions{machine.GPU, machine.Device, s.MemoryMode, machine.FreeMemoryGB, machine.ReservedMemoryGB}, s.ExplicitGPUOptions, errOut)
	if err != nil {
		return err
	}
	machine.GPU, machine.Device, machine.FreeMemoryGB = gpu.platform, gpu.device, gpu.memory
	w.DeviceBinding = strings.TrimSpace(strings.Split(gpu.device, ",")[0])
	// Inventory reports probe failures. A failure must not prevent CPU startup.
	machine.UnifiedMemory, _ = s.Probe.DetectUnifiedMemory(ctx, gpu.platform, w.DeviceBinding, gpu.mode)
	if value := strings.TrimSpace(s.DeviceSettings); value != "" && value != "{}" {
		if err := json.Unmarshal([]byte(value), &w.DeviceSettings); err != nil {
			return err
		}
	} else if w.ServiceConfig != nil {
		w.DeviceSettings = w.ServiceConfig.MachineDevices
	}
	if err := ValidateDeviceSettings(w.DeviceSettings); err != nil {
		return err
	}
	reserves := ServiceConfig{
		Role: "worker", MachineDevices: w.DeviceSettings, ReserveHostMemoryGB: w.HostMemoryReserveGB,
		Detection: Detection{Platform: gpu.platform, MemoryMode: gpu.mode, ReserveGB: gpu.reserve},
	}
	if machine.UnifiedMemory {
		reserves.Detection.MemoryMode = "unified"
	}
	reserves = reserves.MigrateUnifiedMemoryReserve()
	if w.ServiceConfig == nil && reserves.ReserveHostMemoryGB != w.HostMemoryReserveGB {
		return ErrUnifiedMemoryReserve
	}
	machine.ReservedMemoryGB = reserves.Detection.ReserveGB
	w.HostMemoryReserveGB = reserves.ReserveHostMemoryGB
	w.DeviceSettings = reserves.MachineDevices
	sourceReserve := machine.ReservedMemoryGB
	if machine.UnifiedMemory {
		sourceReserve = w.HostMemoryReserveGB
	}
	w.MemorySource, err = NewDeviceMemorySource(gpu.platform, w.DeviceBinding, gpu.memory, sourceReserve, gpu.mode)
	if err != nil {
		return err
	}
	w.FixedAcceleratorMemory = gpu.mode == "fixed"
	w.MemoryMeasured = AcceleratorMemoryMeasured(gpu.platform, gpu.mode)
	machine.HostMemoryMeasured = true
	if _, err := MemoryCeilingConfig(machine.HostMemoryBudgetGB, machine.MemoryCeilingSlackGB, w.MemorySwapMaxBytes); err != nil {
		return err
	}
	if w.Interval <= 0 {
		return errors.New("heartbeat must be positive")
	}
	if w.CopyParallel < 1 {
		return errors.New("model-copy-parallel must be positive")
	}
	if s.Invitation != nil {
		explicit := ""
		if s.QueueAddressExplicit {
			explicit = w.Client.URL
		}
		resolve := func(ctx context.Context) (Client, error) {
			ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			client, err := ResolveJoiningWorker(ctx, *s.Invitation, s.JoiningFile, explicit, s.Discovery)
			w.JoiningNetwork.Observe(err)
			return client, err
		}
		if runtime.GOOS == "darwin" {
			if w.Custodian == "" {
				w.JoiningNetwork = NewJoiningNetworkStatus(s.JoiningFile)
				defer w.JoiningNetwork.Observe(nil)
			}
			w.Client, err = resolveWorkerJoining(ctx, resolve, startupPause)
		} else {
			w.Client, err = resolve(ctx)
		}
		if err != nil {
			return err
		}
	}
	nasFree := w.JobFileRoot == ""
	if w.ServiceConfig == nil {
		kindCtx, cancel := SetupTimeout(ctx)
		w.Laptop = s.Probe.IsLaptop(kindCtx)
		cancel()
		w.DailyUse, w.Desktop = w.Laptop, !w.Laptop
	} else {
		nasFree = w.ServiceConfig.NAS == ""
	}
	if nasFree && w.CheckpointRoot == "" {
		w.ReportNASFree()
	}
	fmt.Fprintf(out, "Joining as %s\n", w)
	if w.ServiceConfig != nil || w.Custodian != "" {
		return w.Run(ctx)
	}
	// Ctrl-C requests planned leave. SIGTERM preserves unpublished custody for restart.
	leave, stopLeave := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stopLeave()
	restart, stopRestart := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stopRestart()
	if ctx.Err() != nil {
		return nil // Nothing has joined yet.
	}
	w.Restart = restart
	return w.Run(leave)
}

type joinGPUOptions struct {
	platform, device, mode string
	memory, reserve        float64
}

func detectJoinGPU(ctx context.Context, probe MachineProbe, options joinGPUOptions, explicit map[string]bool, notice io.Writer) (joinGPUOptions, error) {
	if options.platform == "xpu" && !explicit["memory-mode"] && !explicit["memory-gb"] {
		ctx, cancel := SetupTimeout(ctx)
		defer cancel()
		detected, err := PreflightHardware(ctx, ServiceConfig{
			Device: options.device, Detection: Detection{Platform: "xpu", MemoryMode: "auto"},
		}, probe)
		if err != nil {
			return options, err
		}
		options.mode, options.memory, options.reserve = detected.MemoryMode, detected.MemoryGB, detected.ReserveGB
	}
	if options.platform != "" {
		return options, nil
	}
	ctx, cancel := SetupTimeout(ctx)
	defer cancel()
	checked := []string{"OS/architecture compatibility"}
	if command := probe.Command; command != nil {
		probe.Command = func(ctx context.Context, name string, args ...string) ([]byte, error) {
			checked = append(checked, name)
			return command(ctx, name, args...)
		}
	}
	if command := probe.CommandEnv; command != nil {
		probe.CommandEnv = func(ctx context.Context, env map[string]string, name string, args ...string) ([]byte, error) {
			checked = append(checked, name)
			return command(ctx, env, name, args...)
		}
	}
	selector := strings.TrimSpace(strings.Split(options.device, ",")[0])
	d, err := probe.DetectDevice(ctx, selector)
	if err != nil && err.Error() == "automatic setup requires exactly one GPU" {
		// Detect a representative card without narrowing the offered inventory.
		var devices []MachineDevice
		devices, err = probe.Accelerators(ctx)
		if err == nil && len(devices) > 0 {
			d, err = probe.DetectDevice(ctx, devices[0].Selector)
		}
	}
	if errors.Is(err, ErrNoGPU) {
		fmt.Fprintln(notice, cpuFallbackNotice)
		options.platform, options.mode, options.memory, options.reserve = "cpu", "fixed", 0, 0
		return options, nil
	}
	if err != nil {
		return options, fmt.Errorf("GPU auto-detection on %s/%s checked %s: %w; specify --gpu (and --device on multi-GPU hosts)", probe.OS, probe.Arch, strings.Join(checked, ", "), err)
	}
	options.platform = d.Platform
	// Like install worker, an omitted selector uses the sole detected CUDA
	// device or the platform's default device. Explicit selectors stay intact.
	if !explicit["memory-mode"] {
		options.mode = d.MemoryMode
	}
	if !explicit["memory-gb"] {
		options.memory = d.MemoryGB
	}
	if !explicit["reserve-memory-gb"] {
		options.reserve = d.ReserveGB
	}
	return options, nil
}

const cpuFallbackNotice = "No supported GPU hardware is visible; this hypha joins with CPU and RAM components."
