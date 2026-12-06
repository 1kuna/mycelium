package myce

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// MachineDevice is one accelerator's capacity, never an additional host pool.
type MachineDevice struct {
	rawFreeGB                *float64             // Worker-local physical VRAM; the planner keeps the capped reading.
	InventoryProbeFailedScan *time.Time           `json:"inventory_probe_failed_scan,omitempty"`
	InventoryProbeAfter      *time.Time           `json:"inventory_probe_after,omitempty"` // Queue-owned launch failure fence.
	FaultEvidence            []*FaultEvidence     `json:"fault_evidence,omitempty"`
	RecoveryBlocked          *DeviceHealthFailure `json:"quarantine_recovery_blocked,omitempty"`
	UnsupportedOnDevice      []string             `json:"unsupported_on_device,omitempty"`

	Recovery              *DeviceRecovery    `json:"quarantine_recovery,omitempty"`
	Telemetry             *DeviceTelemetry   `json:"telemetry,omitempty"`
	pciFact               *pciAccelerator    // Physical facts from the shared probe.
	cudaOrdinal           string             // Verified launch ordinal in the host CUDA view.
	pciAddress            string             // Local probe fact; never part of the queue protocol.
	Attempts              []Execution        `json:"attempts,omitempty"`
	RetiredModels         json.RawMessage    `json:"models,omitempty"` // Previous-release catalog engines (MY-69); ignored.
	Releases              []HostRelease      `json:"releases,omitempty"`
	ExtensionFingerprint  string             `json:"extension_fingerprint,omitempty"`
	ExtensionReports      []ExtensionReport  `json:"extension_reports,omitempty"`
	ID                    string             `json:"id"`
	Platform              string             `json:"platform"`
	Identity              string             `json:"identity"`
	Fingerprint           string             `json:"fingerprint"`
	Selector              string             `json:"selector"`
	MemoryMode            string             `json:"memory_mode"`
	TotalMemoryGB         float64            `json:"total_memory_gb"`
	ReserveMemoryGB       float64            `json:"reserve_memory_gb,omitempty"`
	BudgetGB              float64            `json:"budget_gb"`
	FreeMemoryGB          float64            `json:"free_memory_gb"`
	MemoryMeasured        bool               `json:"memory_measured,omitempty"`
	UnifiedMemory         bool               `json:"unified_memory,omitempty"`
	Reason                string             `json:"reason,omitempty"`
	RepeatedTeardownFault bool               `json:"repeated_teardown_fault,omitempty"`
	CapabilityProfile     *CapabilityProfile `json:"capability_profile,omitempty"`
}

func singleDeviceMask(device string) error {
	if strings.ContainsAny(device, ",;") {
		return reject("gpu_count_unsupported", errors.New("multiple GPU devices are deferred to #105"))
	}
	return nil
}
func canonicalDeviceID(id string) bool {
	n, err := strconv.ParseUint(id, 10, 32)
	return err == nil && strconv.FormatUint(n, 10) == id
}
func validateInventory(devices []MachineDevice) error {
	ids, identities := map[string]bool{}, map[string]bool{}
	for _, d := range devices {
		if !canonicalDeviceID(d.ID) || ids[d.ID] || d.Platform == "cpu" || !validGPU(d.Platform) || d.Identity == "" || identities[d.Platform+":"+d.Identity] || d.Selector == "" {
			return currentProtocolError("invalid or ambiguous machine device inventory")
		}
		if err := singleDeviceMask(d.Selector); err != nil {
			return err
		}
		for _, value := range []float64{d.TotalMemoryGB, d.ReserveMemoryGB, d.BudgetGB, d.FreeMemoryGB} {
			if !validMemoryValue(value) {
				return currentProtocolError("invalid device memory evidence")
			}
		}
		if !validDeviceTelemetry(d.Telemetry) {
			return currentProtocolError("invalid device telemetry")
		}
		ids[d.ID], identities[d.Platform+":"+d.Identity] = true, true
	}
	return nil
}

func (d MachineDevice) pciBusAddress() string {
	if d.pciFact != nil {
		return normalizePCIAddress(d.pciFact.address)
	}
	return normalizePCIAddress(d.pciAddress)
}

func (d MachineDevice) machine(base Machine) Machine {
	base.GPU, base.Device = d.Platform, d.ID
	base.ExtensionFingerprint, base.ExtensionReports = d.ExtensionFingerprint, d.ExtensionReports
	// The old planner's total is its effective capacity. Physical totals stay in
	// the inventory; neither telemetry nor scalar compatibility adds allowance.
	base.FreeMemoryGB, base.TotalMemoryGB, base.ReservedMemoryGB = min(d.FreeMemoryGB, d.BudgetGB), d.BudgetGB, d.ReserveMemoryGB
	base.UnifiedMemory, base.MemoryMeasured, base.MemoryError = d.UnifiedMemory, d.MemoryMeasured, d.Reason
	if inventoryWaitingReason(&base) != "" {
		base.MemoryError, base.FreeMemoryGB = "device_probe_unavailable", 0
	}
	if d.CapabilityProfile != nil {
		profile := *d.CapabilityProfile
		if shared := base.CapabilityProfile; shared != nil {
			profile.LogicalCPUs = shared.LogicalCPUs
			profile.SystemMemoryBytes = shared.SystemMemoryBytes
			profile.OS, profile.Arch = shared.OS, shared.Arch
			profile.Availability = shared.Availability
		}
		base.CapabilityProfile = &profile
	}
	if d.UnifiedMemory {
		// Uncapped unified BudgetGB follows live free RAM. Keep that admission
		// telemetry out of the capacity shared by observation keys and curves.
		capacity := d.TotalMemoryGB
		if capacity == 0 && base.CapabilityProfile != nil {
			capacity = float64(base.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
		}
		base.TotalMemoryGB = max(0, capacity-d.ReserveMemoryGB)
	}
	return base
}

// A worker allowance can include several cards; each attempt still gets one.
func deviceAllowance(value string) ([]string, error) {
	if value == "" {
		return nil, nil
	}
	out := []string{}
	for _, selector := range strings.Split(value, ",") {
		selector = strings.TrimSpace(selector)
		if selector == "" || strings.ContainsAny(selector, ";\r\n") || slices.Contains(out, selector) {
			return nil, reject("gpu_selector_invalid", errors.New("device allowance requires distinct nonempty selectors"))
		}
		out = append(out, selector)
	}
	return out, nil
}

// Capture operator configuration before an attempt projects one selected card.
// Detached custodians need the same direct launch probe as the check-in worker,
// without refreshing or rewriting that worker's durable inventory.
func (w *Worker) initInventoryProbe() {
	if w.InventoryProbe == nil {
		if w.Machine.GPU == "fake" {
			devices := slices.Clone(w.Machine.Devices)
			if devices == nil {
				devices = []MachineDevice{{ID: "0", Platform: "fake", Identity: "fake-0", Fingerprint: "fake", Selector: "0", MemoryMode: "fixed", TotalMemoryGB: w.Machine.FreeMemoryGB, BudgetGB: w.Machine.FreeMemoryGB, FreeMemoryGB: w.Machine.FreeMemoryGB}}
			}
			w.InventoryProbe = func(context.Context) ([]MachineDevice, error) { return slices.Clone(devices), nil }
		} else {
			// Capture operator configuration before any scalar device projection.
			w.InventoryProbe = w.localInventory
		}
	}
}

func (w *Worker) initInventory(ctx context.Context, s *workerStore) error {
	var err error
	w.inventoryAllowance, err = deviceAllowance(w.Machine.Device)
	if err != nil {
		return err
	}
	w.initInventoryProbe()
	devices := slices.Clone(w.Machine.Devices)
	var probeErr error
	if devices == nil {
		probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		devices, probeErr = w.InventoryProbe(probeCtx)
		cancel()
	}
	var previous []MachineDevice
	data, err := os.ReadFile(filepath.Join(s.dir, "devices.json"))
	if err == nil {
		if err = decodeWorkerJSON(data, &previous); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := validateInventory(previous); err != nil {
		return err
	}
	w.Machine.Devices = previous
	if err := w.refreshInventory(ctx, devices, probeErr, s); err != nil {
		return err
	}
	if w.inventoryReason == "device_selector_unmatched" && len(w.Machine.Devices) == 0 {
		return reject(w.inventoryReason, errors.New(rejectionMessages[w.inventoryReason]))
	}
	for _, d := range w.Machine.Devices {
		if d.Reason == "" {
			w.Machine = d.machine(w.Machine)
			w.DeviceBinding = d.Selector
			break
		}
	}
	return nil
}

// Probe health is current evidence, never durable identity. Persist the saved
// mapping, but recompute all withholding on every observation (including reopen).
func (w *Worker) refreshInventory(ctx context.Context, observed []MachineDevice, probeErr error, s *workerStore) error {
	// A heartbeat's short I/O wait is not the probe's deadline. Keep the last
	// completed observation while it runs; apply its success or failure when
	// collected. Launch verification still probes the selected device directly.
	if errors.Is(probeErr, errCheckpointIOPending) {
		return nil
	}
	var partial *acceleratorProbeError
	familyFailure := errors.As(probeErr, &partial)
	if probeErr == nil || familyFailure {
		if err := validateInventory(observed); err != nil {
			probeErr, familyFailure = err, false
		}
	}
	w.inventoryReason = ""
	var devices []MachineDevice
	if !familyFailure && (probeErr != nil || len(observed) == 0 && w.Machine.GPU != "cpu") {
		w.inventoryReason = "device_probe_unavailable"
		devices = slices.Clone(w.Machine.Devices)
		for i := range devices {
			devices[i].Reason = w.inventoryReason
			devices[i].FreeMemoryGB = 0
		}
	} else {
		devices = reconcileDevices(w.Machine.Devices, observed)
		if familyFailure {
			w.inventoryReason = partial.Error()
			for i := range devices {
				if partial.failed(devices[i].Platform) {
					devices[i].Reason, devices[i].FreeMemoryGB = "device_probe_unavailable", 0
				}
			}
		}
	}
	matchedSelectors := map[string]bool{}
	devices = slices.DeleteFunc(devices, func(d MachineDevice) bool {
		if len(w.inventoryAllowance) == 0 {
			return false
		}
		allowed := false
		for _, selector := range w.inventoryAllowance {
			matches := selector == d.Identity || selector == d.Selector
			if canonicalDeviceID(selector) {
				matches = selector == d.ID
			}
			if matches {
				matchedSelectors[selector], allowed = true, true
			}
		}
		return !allowed
	})
	if devices == nil {
		devices = []MachineDevice{}
	}
	if probeErr == nil && w.Machine.GPU != "cpu" && len(matchedSelectors) < len(w.inventoryAllowance) {
		w.inventoryReason = "device_selector_unmatched"
	}
	// Saved per-device settings are an independent expectation even when
	// --device was omitted (whole-machine installation).
	for _, setting := range w.DeviceSettings {
		found := false
		for _, d := range observed {
			if setting.Selector == d.Selector || setting.Selector == d.Identity || setting.Selector == d.ID {
				found = true
				break
			}
		}
		if !found && w.inventoryReason == "" {
			w.inventoryReason = "device_selector_unmatched"
		}
	}
	for i := range devices {
		d := &devices[i]
		if d.UnifiedMemory && d.MemoryMeasured && d.BudgetGB == 0 && d.Reason == "" {
			d.BudgetGB = d.FreeMemoryGB
		}
		if d.BudgetGB <= 0 && d.Reason == "" {
			d.Reason = "device_budget_unavailable"
		}
		if d.CapabilityProfile == nil {
			m := d.machine(w.Machine)
			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			profile := workerProfileProbe().Detect(probeCtx, m, s.dir, w.Clock.Now())
			cancel()
			applyFixedAcceleratorMemory(&profile, m, d.MemoryMode == "fixed")
			d.CapabilityProfile = &profile
		}
	}
	if err := validateInventory(devices); err != nil {
		return err
	}
	if !slices.EqualFunc(w.Machine.Devices, devices, func(a, b MachineDevice) bool {
		return a.ID == b.ID && a.Identity == b.Identity && a.Selector == b.Selector && a.Reason == b.Reason && a.BudgetGB == b.BudgetGB && a.Fingerprint == b.Fingerprint
	}) {
		if err := saveWorkerJSON(s.dir, "devices.json", devices); err != nil {
			return err
		}
	}
	w.Machine.Devices = devices
	w.applyDeviceQuarantine()
	return nil
}

// Verify both the full physical mapping and the selected runtime view before
// each member exec. Probes run with private env; the worker env never changes.
func (w *Worker) verifyDevice() error {
	if w.cpuIsolation {
		if w.CPUIsolationProbe != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := w.CPUIsolationProbe(ctx); err != nil {
				return reject("cpu_accelerator_isolation_unavailable", errors.New("runtime select-none visibility is unqualified"))
			}
			return nil
		}
		return w.verifyCPUIsolation()
	}
	cards := w.boundCards()
	if len(cards) == 0 {
		return nil
	}
	// One snapshot supplies both identity and ordinal for the whole binding.
	// The exact attempt owns cancellation.
	ctx := w.launchCtx
	if ctx == nil {
		ctx = context.Background()
	}
	devices, err := w.InventoryProbe(ctx)
	if err != nil {
		var partial *acceleratorProbeError
		if !errors.As(err, &partial) || partial.failed(cards[0].Platform) {
			return reject("device_probe_unavailable", errors.New("device inventory probe unavailable before launch"))
		}
	}
	var ordinals map[string]string
	if cards[0].Platform == "cuda" {
		ordinals = cudaPCIOrdinals(devices)
	}
	var binding []MachineDevice
	for i, expected := range cards {
		current, err := verifyAssignedCard(expected, devices)
		if err != nil {
			return err
		}
		if expected.Platform != "cuda" {
			continue
		}
		ordinal := ordinals[expected.Selector]
		address := expected.pciBusAddress()
		if ordinal == "" || expected.cudaOrdinal != "" && ordinal != expected.cudaOrdinal || address != "" && address != current.pciBusAddress() {
			return reject("device_identity_mismatch", errors.New("CUDA PCI ordinal no longer matches the attempt binding"))
		}
		if expected.cudaOrdinal == "" {
			if binding == nil {
				binding = slices.Clone(cards)
			}
			binding[i].cudaOrdinal, binding[i].pciAddress = ordinal, current.pciBusAddress()
		}
	}
	if binding != nil {
		w.selectedDevice = &binding[0]
		if len(binding) > 1 {
			w.selectedDevices = binding
		}
	}
	return nil
}

func verifyAssignedCard(expected MachineDevice, devices []MachineDevice) (MachineDevice, error) {
	matches := 0
	var current MachineDevice
	for _, d := range devices {
		if d.Platform == expected.Platform && d.Selector == expected.Selector && d.Identity == expected.Identity {
			matches++
			current = d
		}
	}
	// A direct launch probe can establish recovery from an expired observation.
	// Saved policy and identity refusals still fence an assigned attempt.
	if expected.Reason != "" && expected.Reason != "device_probe_unavailable" {
		return current, reject(expected.Reason, errors.New(rejectionMessages[expected.Reason]))
	}
	if matches != 1 {
		return current, reject("device_identity_mismatch", errors.New("device runtime mapping no longer matches saved identity"))
	}
	if current.Reason != "" {
		return current, reject(current.Reason, errors.New(rejectionMessages[current.Reason]))
	}
	return current, nil
}

func (w Worker) forAttempt(j Job) (Worker, error) {
	if j.Spec.Needs.cpuOnly() {
		w.Machine.GPU, w.Machine.Device, w.DeviceBinding = "cpu", "", ""
		if w.Machine.CPUExtensionFingerprint != "" {
			w.Machine.ExtensionFingerprint = w.Machine.CPUExtensionFingerprint
		}
		w.extensionFingerprint = w.Machine.ExtensionFingerprint
		w.MemorySource = nil
		w.selectedDevice, w.selectedDevices = nil, nil
		w.cpuIsolation = true
		if w.CPUIsolationProbe != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := w.CPUIsolationProbe(ctx); err != nil {
				return w, reject("cpu_accelerator_isolation_unavailable", errors.New("runtime select-none visibility is unqualified"))
			}
		} else if err := w.verifyCPUIsolation(); err != nil {
			return w, err
		}
		return w, nil
	}
	ids := j.AllocatedDevices
	if len(ids) > 1 {
		return w.forCards(ids)
	}
	if len(ids) == 0 {
		// M2's unchanged one-attempt queue selects its compatibility target.
		ids = []string{w.Machine.Device}
		if ids[0] == "" && len(w.Machine.Devices) == 1 {
			ids[0] = w.Machine.Devices[0].ID
		}
	}
	for _, d := range w.Machine.Devices {
		if d.ID != ids[0] {
			continue
		}
		w.selectedDevice, w.selectedDevices = &d, nil
		w.Machine = d.machine(w.Machine)
		w.extensionFingerprint = w.Machine.ExtensionFingerprint
		w.DeviceBinding = d.Selector
		if err := w.verifyDevice(); err != nil {
			return w, err
		}
		budget, reserve := d.BudgetGB, 0.0
		if d.UnifiedMemory {
			reserve = max(w.HostMemoryReserveGB, d.ReserveMemoryGB)
			budget = d.BudgetGB + reserve
		}
		source, err := NewDeviceMemorySource(d.Platform, d.Selector, budget, reserve, d.MemoryMode)
		if err != nil {
			return w, err
		}
		if !backendFor(d.Platform).simulated || len(w.Machine.Devices) != 1 || w.MemorySource == nil {
			w.MemorySource, w.MemoryMeasured = source, d.MemoryMeasured
			if term := w.cardStopReserve(d); term > 0 {
				w.MemorySource = func(ctx context.Context) (float64, error) {
					free, err := source(ctx)
					return max(0, free-term), err
				}
			}
		}
		return w, nil
	}
	return w, reject("device_identity_mismatch", errors.New("assigned device is not in the machine inventory"))
}

// A multi-card attempt binds every assigned card: each present, discrete, on
// one backend and verified against its saved identity before launch.
func (w Worker) forCards(ids []string) (Worker, error) {
	cards := make([]MachineDevice, 0, len(ids))
	for _, id := range ids {
		i := slices.IndexFunc(w.Machine.Devices, func(d MachineDevice) bool { return d.ID == id })
		if i < 0 {
			return w, reject("device_identity_mismatch", errors.New("assigned device is not in the machine inventory"))
		}
		d := w.Machine.Devices[i]
		if d.UnifiedMemory || len(cards) > 0 && d.Platform != cards[0].Platform {
			return w, reject("gpu_count_unsupported", errors.New("a multi-card attempt needs discrete cards of one backend"))
		}
		cards = append(cards, d)
	}
	w.selectedDevice, w.selectedDevices = &cards[0], cards
	if err := w.verifyDevice(); err != nil {
		return w, err
	}
	cards = w.selectedDevices
	sources := make([]MemorySource, 0, len(cards))
	measured := true
	for _, d := range cards {
		source, err := NewDeviceMemorySource(d.Platform, d.Selector, d.BudgetGB, 0, d.MemoryMode)
		if err != nil {
			return w, err
		}
		sources, measured = append(sources, source), measured && d.MemoryMeasured
	}
	// Launch admission compares memory_gb with the smallest card's free times
	// the count: an equal share must fit on every card.
	w.MemorySource = func(ctx context.Context) (float64, error) {
		least := math.Inf(1)
		for i, source := range sources {
			free, err := source(ctx)
			if err != nil {
				return 0, err
			}
			least = min(least, max(0, free-w.cardStopReserve(cards[i])))
		}
		return least * float64(len(sources)), nil
	}
	w.MemoryMeasured = measured
	w.Machine = cards[0].machine(w.Machine)
	w.Machine.group = slices.Clone(ids)
	w.extensionFingerprint = w.Machine.ExtensionFingerprint
	w.DeviceBinding = cards[0].Selector
	return w, nil
}

func (w Worker) localInventory(ctx context.Context) ([]MachineDevice, error) {
	return w.localInventoryWithProbe(ctx, workerMachineProbe())
}

func (w Worker) localInventoryWithProbe(ctx context.Context, probe MachineProbe) ([]MachineDevice, error) {
	probe = probe.withFilesystem()
	if w.Machine.GPU == "cpu" {
		return []MachineDevice{}, nil
	}
	physical, err := probe.Accelerators(ctx)
	var partial *acceleratorProbeError
	if err != nil && !errors.As(err, &partial) {
		return nil, err
	}
	for i := range physical {
		d := &physical[i]
		if d.Reason != "" {
			continue
		}
		if backendFor(d.Platform).pciVendor != "" && (d.pciFact == nil || !d.pciFact.topologyKnown) {
			d.Reason = "device_memory_unavailable"
			continue
		}
		configured := w
		configuredMode := "auto"
		if len(w.DeviceSettings) > 0 {
			found := false
			for _, setting := range w.DeviceSettings {
				if setting.Selector == d.Selector || setting.Selector == d.Identity || setting.Selector == d.ID {
					if setting.Detection.Platform != d.Platform {
						return nil, migrationError("machine_migration_conflict", "device platform changed")
					}
					configured.Machine.FreeMemoryGB = setting.Detection.MemoryGB
					configured.Machine.ReservedMemoryGB = setting.Detection.ReserveGB
					configured.FixedAcceleratorMemory = setting.Detection.MemoryMode == "fixed"
					configuredMode = setting.Detection.MemoryMode
					found = true
					break
				}
			}
			if !found {
				d.Reason = "device_budget_unavailable"
				continue
			}
		}
		d.MemoryMode = "auto"
		// A discrete card whose runtime reports its allocatable memory (XPU via
		// Level Zero) is sized from that report. On these backends a fixed
		// --memory-gb is the budget for cards that cannot report a size, not a
		// cap: install wrote it when detection was unavailable, and a stale value
		// must neither undercut nor overstate what the driver hands out. An
		// auto-mode --memory-gb still caps, and --reserve-memory-gb still applies.
		selfSized := backendFor(d.Platform).fixedMemoryDefault && d.TotalMemoryGB > 0 && d.pciFact != nil && !d.pciFact.integrated
		fixed, staleFixed := configured.FixedAcceleratorMemory && !selfSized, configured.FixedAcceleratorMemory && selfSized
		if len(w.DeviceSettings) > 0 && fixed {
			d.MemoryMode = "fixed"
			d.TotalMemoryGB = configured.Machine.FreeMemoryGB
			d.ReserveMemoryGB = configured.Machine.ReservedMemoryGB
			d.BudgetGB = max(0, d.TotalMemoryGB-d.ReserveMemoryGB)
		} else if backendFor(d.Platform).fixedMemoryDefault && fixed {
			d.MemoryMode, d.BudgetGB = "fixed", configured.Machine.FreeMemoryGB
			d.TotalMemoryGB, d.ReserveMemoryGB = configured.Machine.FreeMemoryGB+configured.Machine.ReservedMemoryGB, configured.Machine.ReservedMemoryGB
		} else {
			detected, e := probe.detectAccelerator(ctx, *d)
			if e != nil {
				d.Reason = "device_memory_unavailable"
				continue
			}
			d.MemoryMode, d.TotalMemoryGB, d.ReserveMemoryGB = detected.MemoryMode, detected.MemoryGB, detected.ReserveGB
			if len(w.DeviceSettings) > 0 {
				d.ReserveMemoryGB = configured.Machine.ReservedMemoryGB
				if configuredMode != "auto" && detected.MemoryMode != "unified" {
					d.MemoryMode = configuredMode
				}
				capacity := detected.MemoryGB
				if configured.Machine.FreeMemoryGB > 0 && !staleFixed {
					capacity = min(capacity, configured.Machine.FreeMemoryGB)
				}
				d.BudgetGB = max(0, capacity-d.ReserveMemoryGB)
			} else {
				if staleFixed {
					d.ReserveMemoryGB = configured.Machine.ReservedMemoryGB
				}
				d.BudgetGB = max(0, detected.MemoryGB-d.ReserveMemoryGB)
				if configured.Machine.FreeMemoryGB > 0 && !staleFixed {
					d.BudgetGB = min(d.BudgetGB, configured.Machine.FreeMemoryGB)
				}
			}
		}
		if d.pciFact != nil {
			if d.pciFact.integrated {
				d.MemoryMode = "unified"
			} else if d.MemoryMode == "unified" {
				d.Reason = "device_memory_unavailable"
				continue
			}
		}
		d.UnifiedMemory = d.MemoryMode == "unified"
		budget, reserve := d.BudgetGB, 0.0
		if d.UnifiedMemory {
			// Zero is an uncapped measured allowance, as on GB10 and Metal.
			budget = configured.Machine.FreeMemoryGB
			reserve = max(w.HostMemoryReserveGB, d.ReserveMemoryGB)
			d.TotalMemoryGB, d.BudgetGB = budget, max(0, budget-reserve)
		}
		if d.MemoryMode == "fixed" && budget <= 0 || d.UnifiedMemory && budget > 0 && budget <= reserve {
			d.Reason = "device_budget_unavailable"
			continue
		}
		physicalFree := -1.0
		source, e := newDeviceMemorySource(d.Platform, d.Selector, budget, reserve, d.MemoryMode, probe.OS, probe.ReadFile, probe.Command, &physicalFree)
		if e != nil {
			d.Reason = "device_memory_unavailable"
			continue
		}
		d.FreeMemoryGB, e = source(ctx)
		if e != nil {
			d.Reason = "device_memory_unavailable"
			d.FreeMemoryGB = 0
		}
		if e == nil && validMemoryValue(physicalFree) {
			d.rawFreeGB = &physicalFree
		}
		d.MemoryMeasured = d.MemoryMode != "fixed" && !backendFor(d.Platform).simulated
		if d.UnifiedMemory && configured.Machine.FreeMemoryGB == 0 {
			d.BudgetGB = d.FreeMemoryGB
		}
		if backendFor(d.Platform).telemetry != nil && !d.UnifiedMemory {
			// Live telemetry is sampled separately from hardware discovery.
			clock := w.Clock
			if clock == nil {
				clock = RealClock{}
			}
			d.Telemetry = &DeviceTelemetry{At: clock.Now(), Source: backendFor(d.Platform).telemetryPendingSource}
		}
	}
	return physical, err
}

// M2 projects exactly one inventory component into the existing planner. M3
// enumerates targets; scalar diagnostics never add another allocation pool.
func inventoryTarget(m *Machine) error {
	if err := validateInventory(m.Devices); err != nil {
		return err
	}
	projectInventoryTarget(m)
	return nil
}

// Incoming inventory is validated before merging retained, unavailable device
// identities. Re-project after applying queue-owned fences without treating old
// ordinals retained for custody as an ambiguous worker report.
func projectInventoryTarget(m *Machine) {
	fingerprint, reports := m.ExtensionFingerprint, m.ExtensionReports
	defer func() { m.ExtensionFingerprint, m.ExtensionReports = fingerprint, reports }()
	if m.Devices == nil {
		return
	}
	for _, d := range m.Devices {
		if d.Reason == "" {
			*m = d.machine(*m)
			return
		}
	}
	// Preserve a CPU worker's diagnostic selector for qualification matching;
	// an empty inventory still contributes no accelerator capacity.
	if m.GPU != "cpu" {
		m.Device = ""
	}
	if len(m.Devices) > 0 {
		m.MemoryError = m.Devices[0].Reason
	}
	m.GPU, m.TotalMemoryGB, m.FreeMemoryGB = "cpu", 0, 0
}

func (w Worker) deviceEnvironment() (map[string]string, error) {
	if len(w.selectedDevices) > 1 {
		return cardsEnvironment(w.Machine.GPU, w.selectedDevices)
	}
	selector := w.Machine.Device
	if w.Machine.GPU == "cuda" {
		selector = ""
		if w.selectedDevice != nil {
			selector = w.selectedDevice.cudaOrdinal
		}
	} else if w.DeviceBinding != "" {
		selector = w.DeviceBinding
	}
	return deviceSelectionEnv(w.Machine.GPU, selector)
}

// Preserve IDs by identity. A changed XPU ordinal is withheld, never followed.
func reconcileDevices(previous, current []MachineDevice) []MachineDevice {
	out := []MachineDevice{}
	used := map[string]bool{}
	matched := map[int]bool{}
	for _, old := range previous {
		used[old.ID] = true
		found := false
		for i, d := range current {
			if d.Platform != old.Platform || d.Identity != old.Identity {
				continue
			}
			found = true
			matched[i] = true
			d.ID = old.ID
			if d.CapabilityProfile == nil && d.Fingerprint == old.Fingerprint {
				d.CapabilityProfile = old.CapabilityProfile
			}
			if d.Selector != old.Selector {
				old.Reason = "device_identity_mismatch"
				d = old
			}
			out = append(out, d)
			break
		}
		if !found {
			old.Reason = "device_identity_mismatch"
			out = append(out, old)
		}
	}
	for i, d := range current {
		if matched[i] {
			continue
		}
		// A replacement at an owned runtime selector cannot become a new target.
		if slices.ContainsFunc(previous, func(old MachineDevice) bool { return old.Platform == d.Platform && old.Selector == d.Selector }) {
			continue
		}
		if used[d.ID] {
			// Discovery IDs are ordinals; an addition must not steal a saved ID.
			for next := 0; ; next++ {
				id := strconv.Itoa(next)
				if !used[id] {
					d.ID = id
					break
				}
			}
		}
		used[d.ID] = true
		out = append(out, d)
	}
	slices.SortFunc(out, func(a, b MachineDevice) int { an, _ := strconv.Atoi(a.ID); bn, _ := strconv.Atoi(b.ID); return an - bn })
	return out
}
