package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/internal/planner"
)

type ModelFile struct {
	Path      string `yaml:"path" json:"path"`
	SizeBytes int64  `yaml:"size_bytes" json:"size_bytes"`
	SHA256    string `yaml:"sha256" json:"sha256"`
}
type VLLMPreset struct {
	ServedName           string  `yaml:"served_name" json:"served_name"`
	MaxContext           int     `yaml:"max_context" json:"max_context"`
	KVCacheDType         string  `yaml:"kv_cache_dtype" json:"kv_cache_dtype"`
	GPUMemoryUtilization float64 `yaml:"gpu_memory_utilization" json:"gpu_memory_utilization"`
}
type Model struct {
	Project         string            `yaml:"project,omitempty" json:"project,omitempty"`
	AllowedMachines []string          `yaml:"allowed_machines,omitempty" json:"allowed_machines,omitempty"`
	Env             map[string]string `yaml:"env,omitempty" json:"env,omitempty"`
	SecretEnv       map[string]string `yaml:"secret_env,omitempty" json:"secret_env,omitempty"`
	LocalSource     string            `yaml:"local_source,omitempty" json:"local_source,omitempty"`
	secretRoot      string
	fleetToken      string

	FileStore       bool              `yaml:"file_store,omitempty" json:"file_store,omitempty"`
	RequestTimeout  time.Duration     `yaml:"request_timeout,omitempty" json:"request_timeout,omitempty"`
	RetrySafe       bool              `yaml:"retry_safe,omitempty" json:"retry_safe,omitempty"`
	Logs            string            `yaml:"logs,omitempty" json:"logs,omitempty"`
	HostMemoryGB    float64           `yaml:"host_memory_gb,omitempty" json:"host_memory_gb,omitempty"`
	MaxInFlight     int               `yaml:"max_in_flight,omitempty" json:"max_in_flight,omitempty"`
	Files           []ModelFile       `yaml:"files,omitempty" json:"files,omitempty"`
	Environment     string            `yaml:"environment,omitempty" json:"environment,omitempty"`
	StartCommand    []string          `yaml:"start_command,omitempty" json:"start_command,omitempty"`
	HealthURL       string            `yaml:"health_url,omitempty" json:"health_url,omitempty"`
	ReadyTimeout    time.Duration     `yaml:"ready_timeout,omitempty" json:"ready_timeout,omitempty"`
	StopCommand     []string          `yaml:"stop_command,omitempty" json:"stop_command,omitempty"`
	StopTimeout     time.Duration     `yaml:"stop_timeout,omitempty" json:"stop_timeout,omitempty"`
	Device          string            `yaml:"device,omitempty" json:"device,omitempty"`
	DeviceEnv       map[string]string `yaml:"device_env,omitempty" json:"device_env,omitempty"`
	VLLM            *VLLMPreset       `yaml:"vllm,omitempty" json:"vllm,omitempty"`
	EnvironmentPath string            `yaml:"-" json:"-"`

	SizeBytes int64    `yaml:"size_bytes,omitempty" json:"size_bytes,omitempty"`
	SHA256    string   `yaml:"sha256,omitempty" json:"sha256,omitempty"`
	DirectNAS bool     `yaml:"direct_nas,omitempty" json:"direct_nas,omitempty"`
	Name      string   `yaml:"name" json:"name"`
	Engine    string   `yaml:"engine" json:"engine"`
	Path      string   `yaml:"path" json:"path"`
	MemoryGB  float64  `yaml:"memory_gb" json:"memory_gb"`
	Platforms []string `yaml:"platforms" json:"platforms"`
	Args      []string `yaml:"args,omitempty" json:"args,omitempty"`
}
type ModelConfig struct {
	legacyHash   string
	registration *modelRegistration
	Models       []Model       `yaml:"models"`
	Idle         time.Duration `yaml:"idle_timeout"`
	Wait         time.Duration `yaml:"max_wait"`
}

// The queue replaces its catalog as a unit. Worker configurations can remain
// plain slices because they use the same wire fingerprint without this index.
type modelRegistration struct {
	models []Model
	byName map[string]int
	hash   string
}

func (c ModelConfig) registered() *modelRegistration {
	r := c.registration
	if r == nil || len(c.Models) != len(r.models) || len(c.Models) > 0 && &c.Models[0] != &r.models[0] {
		return nil
	}
	return r
}

func ReadModels(path string) (ModelConfig, error) {
	c := ModelConfig{}
	if path == "" {
		return c, nil
	}
	f, e := os.Open(path)
	if e != nil {
		return c, e
	}
	defer f.Close()
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if e = d.Decode(&c); e != nil {
		return c, e
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return c, errors.New("expected one model config")
	}
	// Keep the original fingerprint during the adjacent rolling upgrade so
	// batch and catalog work for supported entries can still use either peer.
	for _, model := range c.Models {
		if model.LocalSource != "" {
			c.legacyHash = modelConfigHash(c)
			break
		}
	}
	if c.legacyHash != "" {
		kept := c.Models[:0]
		for _, model := range c.Models {
			if model.LocalSource != "" {
				log.Print("ignoring a catalog entry with retired local_source; stage verified weights under the model root (docs/services.md)")
				continue
			}
			kept = append(kept, model)
		}
		c.Models = kept
	}
	return c, validateModels(c)
}
func modelIdleTimeout(configured time.Duration) time.Duration {
	if configured > 0 {
		return configured
	}
	return 10 * time.Minute
}

func validateModels(c ModelConfig) error {
	if c.Idle < 0 || c.Wait < 0 {
		return errors.New("model timeouts must be nonnegative (zero uses the default idle timeout and waits for caller cancellation)")
	}
	seen := map[string]bool{}
	for _, m := range c.Models {
		if m.LocalSource != "" {
			return &HTTPError{Code: "model_local_source_retired", Message: "stage verified weights under the configured model root (docs/services.md)"}
		}
		if err := singleDeviceMask(m.Device); err != nil {
			return err
		}
		for k, v := range m.DeviceEnv {
			if deviceSelectorEnvironment(k) && k != "ZE_ENABLE_PCI_ID_DEVICE_ORDER" {
				if err := singleDeviceMask(v); err != nil {
					return err
				}
			}
		}
		if !validMemoryValue(m.HostMemoryGB) {
			return errors.New("host_memory_gb must be finite and nonnegative")
		}
		if m.RequestTimeout < 0 {
			return errors.New("request_timeout must be positive (zero uses 10m)")
		}
		if m.Logs != "" && m.Logs != "keep" && m.Logs != "none" {
			return errors.New("logs must be keep or none")
		}
		if m.MaxInFlight < 0 {
			return errors.New("max_in_flight must be nonnegative (zero means unlimited)")
		}
		if m.Name == "" || seen[m.Name] || (m.Path == "" && !m.FileStore) || m.MemoryGB <= 0 || math.IsNaN(m.MemoryGB) || math.IsInf(m.MemoryGB, 0) || len(m.Platforms) == 0 {
			return errors.New("models require unique names, path, positive memory and platforms")
		}
		if m.Engine != "fake" && (m.SizeBytes <= 0 || len(m.SHA256) != 64) {
			return fmt.Errorf("model %s requires size_bytes and sha256", m.Name)
		}
		if err := validateProjectIdentifier(m.Project); err != nil {
			return err
		}
		if strings.TrimSpace(m.Project) != m.Project {
			return errors.New("model project must not contain surrounding whitespace")
		}
		for _, machine := range m.AllowedMachines {
			if strings.TrimSpace(machine) == "" {
				return errors.New("model allowed_machines requires nonempty names")
			}
		}
		if err := validateModelEnv(m); err != nil {
			return err
		}
		if m.FileStore && (m.DirectNAS || m.SizeBytes <= 0) {
			return errors.New("file_store models require verified cached bytes, not direct_nas")
		}
		if m.SHA256 != "" {
			if _, err := hex.DecodeString(m.SHA256); err != nil || len(m.SHA256) != 64 {
				return errors.New("invalid model sha256")
			}
		}
		seen[m.Name] = true
		if m.Engine != "llama.cpp" && m.Engine != "fake" && m.Engine != "server" && m.Engine != "vllm" {
			return fmt.Errorf("unsupported engine %q", m.Engine)
		}
		if err := validateServer(m); err != nil {
			return err
		}
		if len(m.Files) > 0 {
			size, hash, err := ModelFilesIdentity(m.Files)
			if err != nil {
				return err
			}
			if size != m.SizeBytes || hash != m.SHA256 {
				return fmt.Errorf("model %s bundle size/hash does not match manifest", m.Name)
			}
		}
		if m.Engine == "llama.cpp" || m.Engine == "fake" {
			for _, arg := range m.Args {
				if strings.HasPrefix(arg, "--hf-") || strings.HasPrefix(arg, "--model-url") || strings.HasPrefix(arg, "--mmproj-url") {
					return errors.New("remote model args are forbidden; download and stage weights under the configured model root")
				}
				for _, reserved := range []string{"--host", "--port", "--model", "--alias", "-m", "--model-url", "-mu", "--hf-repo", "-hf", "--hf-file", "-hff", "--hf-token", "-hft", "--mmproj-url"} {
					if arg == reserved || strings.HasPrefix(arg, reserved+"=") {
						return fmt.Errorf("model args must not override %s", reserved)
					}
				}
			}
		}
		for _, p := range m.Platforms {
			if !validGPU(p) {
				return fmt.Errorf("invalid model platform %q", p)
			}
		}
	}
	return nil
}

type ModelSlot struct {
	MemoryPeaks     *ModelMemoryPeaks   `json:"memory_peaks,omitempty"`
	PriorityPolicy  *PriorityMatch      `json:"priority_policy,omitempty"`
	Device          string              `json:"device,omitempty"`
	PreemptionCount int                 `json:"preemption_count,omitempty"`
	RunSince        *time.Time          `json:"run_since,omitempty"`
	Class           string              `json:"class,omitempty"`
	PriorityStop    *PriorityPreemption `json:"priority_stop,omitempty"`
	Project         string              `json:"project,omitempty"`
	RuntimeFailed   bool                `json:"runtime_failed,omitempty"`
	LoadUntil       *time.Time          `json:"load_until,omitempty"`
	LoadTimedOut    bool                `json:"load_timed_out,omitempty"`
	FailureCounted  bool                `json:"failure_counted,omitempty"`
	Attempt         string              `json:"attempt,omitempty"`
	CrashCount      int                 `json:"crash_count,omitempty"`
	HealthySince    *time.Time          `json:"healthy_since,omitempty"`
	HealthRevision  uint64              `json:"health_revision,omitempty"`
	Placement       *ModelPlacement     `json:"placement,omitempty"`

	RetryAt           *time.Time         `json:"retry_at,omitempty"`
	RetryDelay        time.Duration      `json:"retry_delay,omitempty"`
	ReleasingCalls    bool               `json:"releasing_calls,omitempty"`
	Recovering        bool               `json:"recovering,omitempty"`
	CallsUnconfirmed  bool               `json:"calls_unconfirmed,omitempty"`
	ProductionUsed    bool               `json:"production_used,omitempty"`
	StopAt            *time.Time         `json:"stop_at,omitempty"`
	EnvironmentRecipe *EnvironmentRecipe `json:"environment_recipe,omitempty"`
	Model             string             `json:"model"`
	Machine           string             `json:"machine"`
	Session           string             `json:"session"`
	State             string             `json:"state"`
	Priority          string             `json:"priority"`
	LastUsed          time.Time          `json:"last_used"`
	InFlight          int                `json:"calls_in_flight"`
	Error             string             `json:"error,omitempty"`
	IdleSeconds       float64            `json:"idle_seconds"`
}
type ModelReport struct {
	MemoryPeaks            *ModelMemoryPeaks `json:"memory_peaks,omitempty"`
	memoryGB, hostMemoryGB float64           // Worker-local budgets, never accepted over the wire.
	resourcesMeasured      bool
	Device                 string `json:"device,omitempty"`
	Attempt                string `json:"attempt,omitempty"`
	RuntimeFailed          bool   `json:"runtime_failed,omitempty"`
	HealthRevision         uint64 `json:"health_revision,omitempty"`
	HealthDegraded         bool   `json:"health_degraded,omitempty"`
	InFlight               int    `json:"calls_in_flight,omitempty"`
	CallsMeasured          bool   `json:"calls_measured,omitempty"`
	Name                   string `json:"name"`
	State                  string `json:"state"`
	Error                  string `json:"error,omitempty"`
}
type ModelCall struct {
	FanOut                           string
	Workload                         *Workload
	Device                           string
	PreemptionCount                  int
	Class                            string
	PriorityStop                     *PriorityPreemption
	Attempt, ExcludeAttempt          string
	StopAt                           *time.Time
	WaitingSince                     time.Time
	StartedAt                        *time.Time
	ID, Model, Project, Priority     string
	Deadline                         *time.Time
	Queued                           time.Time
	Machine, Session, Exclude, Error string
}

func slotKey(machine, model string, device ...string) string {
	if len(device) > 0 && device[0] != "" {
		return machine + "/" + device[0] + "/" + model
	}
	return machine + "/" + model
}
func targetDevice(m *Machine) string {
	if m.Devices != nil {
		return m.Device
	}
	return ""
}
func targetSlotKey(m *Machine, model string) string { return slotKey(m.ID, model, targetDevice(m)) }
func slotOnTarget(s *ModelSlot, m *Machine) bool {
	return s.Machine == m.ID && (m.Devices == nil || s.Device == m.Device && m.GPU != "cpu")
}
func slotMachine(m *Machine, s *ModelSlot) *Machine {
	if s.Device == "" {
		return m
	}
	return allocationMachine(m, []string{s.Device})
}

func (q *Queue) ConfigureModels(c ModelConfig) error {
	if e := validateModels(c); e != nil {
		return e
	}
	// Copy and index the immutable registration before acquiring a queue turn.
	// The observation copy drops fields that only a local launcher can use.
	hash, legacyHash := modelConfigHash(c), c.legacyHash
	c = copyObservationValue(reflect.ValueOf(c)).Interface().(ModelConfig)
	c.legacyHash = legacyHash
	registration := &modelRegistration{models: c.Models, byName: make(map[string]int, len(c.Models)), hash: hash}
	for i, m := range c.Models {
		registration.byName[m.Name] = i
	}
	c.registration = registration
	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	return q.update(func() error {
		for _, m := range c.Models {
			if err := q.validateMachineNames(m.AllowedMachines); err != nil {
				return err
			}
			if m.Environment != "" {
				recipes, ok := q.environments.Environments[m.Environment]
				if !ok {
					return fmt.Errorf("model %s: unknown environment %s", m.Name, m.Environment)
				}
				for _, p := range m.Platforms {
					if _, ok := recipes[p]; !ok {
						return fmt.Errorf("model %s: environment lacks %s recipe", m.Name, p)
					}
				}
			}
		}
		q.models = c
		q.calls = map[string]*ModelCall{}
		if q.s.ModelSlots == nil {
			q.s.ModelSlots = map[string]*ModelSlot{}
		}
		// HTTP requests do not survive queue restart. Reconnected workers reconcile slots.
		for _, s := range q.s.ModelSlots {
			// Reset accounting is not evidence of idle. Retain this uncertainty
			// until this exact engine reports zero calls, on every host policy.
			s.CallsUnconfirmed = true
			m := q.s.Machines[s.Machine]
			if m != nil {
				if h := q.s.Hosts[hostID(m)]; h != nil && h.Policy.ProductionHold {
					s.Recovering = true
				}
			}
			s.InFlight = 0
		}
		return nil
	})
}
func (q *Queue) model(name string) (Model, bool) {
	if registration := q.models.registered(); registration != nil {
		if i, ok := registration.byName[name]; ok {
			return q.models.Models[i], true
		}
		return Model{}, false
	}
	for _, m := range q.models.Models {
		if m.Name == name {
			return m, true
		}
	}
	return Model{}, false
}
func (q *Queue) modelMemory(machine string) float64 {
	n := 0.0
	for _, s := range q.s.ModelSlots {
		if s.Machine == machine && slotReservesMemory(s) {
			m, _ := q.model(s.Model)
			n += m.MemoryGB
		}
	}
	return n
}

// Native free memory already reflects resident and unloading engines. Until a
// load is reported resident, reserve its declared budget conservatively. For
// configured budgets none of the model usage is included in the report.
func (q *Queue) modelReservation(m *Machine, reports []ModelReport) float64 {
	if !m.MemoryMeasured {
		return q.modelMemory(m.ID)
	}
	resident := map[string]bool{}
	for _, r := range reports {
		if slot := q.s.ModelSlots[slotKey(m.ID, r.Name, r.Device)]; slot != nil && (r.Attempt == "" || slot.Attempt != r.Attempt) {
			continue
		}
		if contains([]string{"ready", "draining", "unloading", "unload_failed"}, r.State) {
			resident[r.Name] = true
		}
	}
	reservation := 0.0
	for _, s := range q.s.ModelSlots {
		if s.Machine == m.ID && slotReservesMemory(s) && !resident[s.Model] {
			model, _ := q.model(s.Model)
			reservation += model.MemoryGB
		}
	}
	return reservation
}
func (q *Queue) reconcileModels(m *Machine, reports []ModelReport) {
	if m.ModelURL == "" {
		return
	}
	for key, s := range q.s.ModelSlots {
		if s.Machine != m.ID {
			continue
		}
		if s.Session != m.Session {
			delete(q.s.ModelSlots, key)
			continue
		}
		for _, r := range reports {
			if r.Name == s.Model && r.Device == s.Device {
				if r.Attempt == "" || r.Attempt != s.Attempt {
					continue
				}
				if r.CallsMeasured && r.InFlight == 0 {
					s.ReleasingCalls = false
					s.CallsUnconfirmed = false
				}
				if s.Recovering {
					if !r.CallsMeasured {
						continue
					}
					s.InFlight = max(0, r.InFlight)
					if s.InFlight == 0 {
						s.Recovering = false
					} else {
						s.State = "draining"
					}
				}

				q.applyEngineReport(key, s, r)
			}
		}
	}
	for _, s := range q.s.ModelSlots {
		if s.Machine == m.ID && s.State == "ready" {
			m.Models = append(m.Models, s.Model)
		}
	}
}

func (q *Queue) filterModelHints(m *Machine) {
	defer q.bodyPhaseFinish("filter_model_hints", q.bodyPhaseStart())
	hints := make([]string, 0, len(m.Models))
	for _, name := range m.Models {
		if _, managed := q.model(name); !managed {
			hints = append(hints, name)
		}
	}
	m.Models = hints
}
func (q *Queue) maintainModels() {
	defer q.bodyPhaseFinish("maintain_models", q.bodyPhaseStart())
	q.maintainModelSlots()
	if q.networkQuiet {
		return
	}
	q.planModels()
}

// Engine custody fences: forget slots of lost sessions, expire loads, retry
// failed loads and drain idle or unplaceable engines.
func (q *Queue) maintainModelSlots() {
	if q.s.ModelSlots == nil {
		q.s.ModelSlots = map[string]*ModelSlot{}
	}
	now := q.clock.Now()
	removedSlot := false
	for k, s := range q.s.ModelSlots {
		m := slotMachine(q.s.Machines[s.Machine], s)
		if m == nil || m.Gone || m.Session != s.Session {
			if m != nil && (q.maintenanceKnown(hostID(m)) || m.Session == s.Session && (m.HostMemoryBudgetGB > 0 || m.EffectiveHostMemoryBudgetGB > 0 || q.s.Hosts[hostID(m)] != nil && q.s.Hosts[hostID(m)].Policy.ProductionHold)) {
				continue
			}
			delete(q.s.ModelSlots, k)
			removedSlot = true
			continue
		}
		model, exists := q.model(s.Model)
		q.expireEngineLoad(s)
		if s.State == "failed" {
			q.maintainEngineRetry(k, s, m)
			continue
		}
		if s.State != "unloading" && s.State != "unload_failed" && ((!exists || !q.modelFitsMachine(model, m)) || availabilityBlocked(m) || m.Leaving || s.State == "ready" && s.InFlight == 0 && now.Sub(s.LastUsed) >= modelIdleTimeout(q.models.Idle)) {
			s.State = "draining"
		}
	}
	if removedSlot {
		q.refreshHostMemory()
	}
}

// Admit model calls and plan batch releases for the waiting set.
func (q *Queue) planModels() {
	now := q.clock.Now()
	// Recompute the device winners after each admission or preparation. A call
	// can only use machines on which the shared planner gives it the next turn.
	// Trying a loading/blocked call once still permits backfill on other resources.
	attempted := map[string]bool{}
	waiting := 0
	for _, c := range q.calls {
		if c.Machine != "" || c.Error != "" {
			continue
		}
		if _, ok := q.model(c.Model); !ok {
			c.Error = "unknown model"
			continue
		}
		waiting++
	}
	for len(attempted) < waiting {
		scan := q.placementScan()
		routesByCall := make(map[string][]*Machine)
		var turns []planner.Job
		for _, m := range scan.machines {
			winner := q.plannerTurn(m, scan, attempted)
			if winner == nil || q.calls[winner.ID] == nil {
				continue
			}
			if len(routesByCall[winner.ID]) == 0 {
				turns = append(turns, q.plannerOrder(winner))
			}
			routesByCall[winner.ID] = append(routesByCall[winner.ID], m)
		}
		c := q.calls[planner.Place(planner.Snapshot{Demands: turns}, q.clock).Turn]
		if c == nil {
			break
		}
		model, _ := q.model(c.Model)
		// Compare every compatible placement before mutating any victim. A free
		// load beats interrupting a ready engine's call or another worker's build.
		demand := callJob(c)
		plans := make(map[string]*placementPlan)
		var routes []planner.ReleaseRoute
		for _, m := range routesByCall[c.ID] {
			target := targetKey(m)
			p := q.candidates(m, scan).calls[c.ID]
			s := q.s.ModelSlots[targetSlotKey(m, c.Model)]
			if q.s.FleetUpgrade != nil && q.s.FleetUpgrade.State == "running" && (s == nil || !slotReservesMemory(s)) {
				probe := *demand
				probe.Spec.Needs.MemoryGB, probe.Spec.Needs.HostMemoryGB = model.MemoryGB, model.HostMemoryGB
				if !q.fleetProbeBackfillAllows(&probe, m, scan) {
					continue
				}
			}
			if p == nil {
				continue
			}
			plans[target] = p
			routes = append(routes, planner.ReleaseRoute{ID: target, Machine: m.ID, Host: plannerHostValue(q.placementValues(scan)[hostID(m)]),
				RecheckRAM: p.poolRecheck, Stops: p.stops, Disruptions: p.cost,
				Readiness: q.modelReadiness(c.Model, m), TransferSeconds: q.loadSeconds(c.Model, m), Moves: q.releaseMoves(p, c.ID)})
		}
		attempted[c.ID] = true
		plan := planner.Place(planner.Snapshot{ReleaseRoutes: routes}, q.clock)
		best := plans[plan.ReleaseRoute]
		if best == nil {
			continue
		}
		q.applyPlacement(best, demand, plan.Moves)
		m := best.machine
		if !q.deviceTiersSettled(m, demand, true) {
			continue
		}
		s := q.s.ModelSlots[targetSlotKey(m, c.Model)]
		if s != nil && s.State == "ready" {
			limit := declaredCallLimit(c, model)
			if limit < 0 || limit > 0 && s.InFlight >= limit {
				continue
			}
			c.Machine, c.Session, c.Attempt, c.Device = m.ID, m.Session, s.Attempt, s.Device
			c.StartedAt = &now
			if c.Priority == "production" {
				s.ProductionUsed = true
			}
			if s.InFlight == 0 || q.comparePriority(callJob(c).Spec, Spec{Project: s.Project, Priority: s.Priority, Class: s.Class}) < 0 {
				s.Priority, s.Class, s.Project = c.Priority, c.Class, c.Project
			}
			s.InFlight++
			s.LastUsed = now
			continue
		}
		if s != nil && s.State == "loading" {
			if q.comparePriority(callJob(c).Spec, Spec{Project: s.Project, Priority: s.Priority, Class: s.Class}) < 0 {
				s.Priority, s.Class, s.Project = c.Priority, c.Class, c.Project
				if c.Priority == "production" {
					s.ProductionUsed = true
				}
			}
			continue
		}
		if m.FreeMemoryGB < model.MemoryGB || !cpuAllocationFits(m, 1) || !hostFits(m, model.MemoryGB, model.HostMemoryGB) || q.preparationActive(m) || q.preparationStopping(m) {
			continue
		}
		if s != nil {
			q.beginEngineAttempt(s, c.Priority)
			s.Class, s.Project = c.Class, c.Project
		} else {
			s = &ModelSlot{Project: c.Project, Model: c.Model, Device: targetDevice(m), Machine: m.ID, Session: m.Session, State: "loading", Attempt: ID(), Priority: c.Priority, Class: c.Class, ProductionUsed: c.Priority == "production", LastUsed: now}
			q.s.ModelSlots[targetSlotKey(m, c.Model)] = s
		}
		q.initEnginePreemption(s)
		if q.s.Machines[m.ID] == m {
			q.touchMachine(m.ID)
		}
		m.FreeMemoryGB -= model.MemoryGB
		q.refreshHostMemory()
	}

	q.makeProductionPreparationRoom()

	// Each target release covers one batch. An applied release changes custody,
	// so rebuild the candidate facts before planning the next stop.
	planned, handled := map[string]bool{}, map[string]bool{}
	scan := q.placementScan()
	turnsByTarget := map[string][]*Job{}
	for {
		winners := map[string]*Job{}
		var turns []planner.Job
		seen := map[string]bool{}
		for _, m := range scan.machines {
			target := targetKey(m)
			if planned[target] {
				continue
			}
			ordered, built := turnsByTarget[target]
			if !built {
				candidates := q.candidates(m, scan).jobs
				demands := make([]planner.Job, 0, len(candidates))
				byID := make(map[string]*Job, len(candidates))
				for _, j := range candidates {
					if !handled[j.ID] {
						demands = append(demands, q.plannerOrder(j))
						byID[j.ID] = j
					}
				}
				for _, id := range planner.DemandOrder(demands) {
					ordered = append(ordered, byID[id])
				}
			}
			for len(ordered) > 0 && handled[ordered[0].ID] {
				ordered = ordered[1:]
			}
			turnsByTarget[target] = ordered
			if len(ordered) == 0 || q.calls[ordered[0].ID] != nil {
				continue
			}
			j := ordered[0]
			winners[target] = j
			if !seen[j.ID] {
				seen[j.ID] = true
				turns = append(turns, q.plannerOrder(j))
			}
		}
		id := planner.Place(planner.Snapshot{Demands: turns}, q.clock).Turn
		if id == "" {
			break
		}
		if target, changed := q.makeBatchRoom(id, winners, scan); target != "" {
			planned[target] = true
			if changed {
				scan = q.placementScan()
				clear(turnsByTarget)
			}
		}
		handled[id] = true
	}
}

// Ready engines precede in-progress loads, then placements needing a new load.
func (q *Queue) modelReadiness(model string, m *Machine) int {
	if s := q.s.ModelSlots[targetSlotKey(m, model)]; s != nil {
		switch s.State {
		case "ready":
			return 0
		case "loading":
			return 1
		}
	}
	return 2
}

func callJob(c *ModelCall) *Job {
	j := &Job{ID: c.ID, Queued: c.Queued, WaitingSince: c.WaitingSince, StartedAt: c.StartedAt, Spec: Spec{Project: c.Project, Priority: c.Priority, Class: c.Class, Deadline: c.Deadline}}
	j.Spec.Needs.Model = c.Model
	return j
}

// A model call competes for a target only when this projection can make room.
func (q *Queue) callRoom(m *Machine, c *ModelCall) (*placementPlan, planner.Reason) {
	model, ok := q.model(c.Model)
	job := callJob(c)
	if !ok || c.Machine != "" || c.Error != "" || m.ModelURL == "" || len(m.group) != 0 ||
		!q.modelFitsMachine(model, m) || !q.jobAllowsMachine(job, m.ID) {
		return nil, planner.Reason{Kind: planner.CannotRun}
	}
	if q.callExcludes(c, m.ID, targetDevice(m)) {
		return nil, planner.Reason{Kind: planner.Preparing, Code: "model_engine", Detail: "waiting for another engine attempt"}
	}
	if m.Gone || m.Leaving || q.unreported[m.ID] || q.deviceAdmissionBlocked(m) || m.MemoryError != "" {
		return nil, planner.Reason{Kind: planner.NeedsOwner, Detail: "waiting for the model worker and its inventory"}
	}
	if !q.reservationAllows(job, m) {
		return nil, planner.Reason{Kind: planner.StartingSoon, Code: "reservation"}
	}
	if h := q.executionPolicyHold(job, m); h != nil {
		return nil, plannerPolicyReason(h)
	}
	if why := q.capReasonFor(job, m); why != "" {
		return nil, planner.Reason{Kind: planner.StartingSoon, Code: string(predicateProjectCapacity), Detail: why}
	}
	if s := q.s.ModelSlots[targetSlotKey(m, c.Model)]; s != nil {
		switch s.State {
		case "ready":
			if limit := declaredCallLimit(c, model); limit >= 0 {
				if room := q.callSlotPlan(m, c, s, limit); room != nil {
					if q.addDeviceTierStops(room, job) {
						return room, planner.Reason{Kind: planner.StartingSoon}
					}
					return nil, planner.Reason{Kind: planner.StartingSoon, Code: "attempt_release", Detail: "waiting for exact device tier release"}
				}
			}
			return nil, planner.Reason{Kind: planner.StartingSoon, Detail: "waiting for a request slot on the loaded engine"}
		case "loading":
			room := &placementPlan{machine: m}
			if q.addDeviceTierStops(room, job) {
				return room, engineSlotWait(s)
			}
			return nil, planner.Reason{Kind: planner.StartingSoon, Code: "attempt_release", Detail: "waiting for exact device tier release"}
		case "failed":
			if s.RetryAt == nil || q.clock.Now().Before(*s.RetryAt) {
				return nil, engineSlotWait(s)
			}
		default:
			return nil, engineSlotWait(s) // Exact unload is still owed.
		}
	}
	room := q.roomPlan(job, m, false)
	if room == nil {
		if why := q.modelLoadDiskHeadroomReason(model, m); why != "" {
			return nil, planner.Reason{Kind: planner.NeedsOwner, Code: "disk_headroom", Pool: "disk", Detail: why}
		}
	}
	if !hostFits(m, model.MemoryGB, model.HostMemoryGB) {
		return room, planner.Reason{Kind: planner.WaitingForMemory, Pool: "ram", Measured: m.HostMemoryMeasured,
			Need: plannerBytes(hostNeed(m, model.MemoryGB, model.HostMemoryGB)), Available: plannerBytes(m.FreeHostMemoryGB)}
	}
	if room != nil {
		return room, planner.Reason{Kind: planner.Preparing, Detail: "waiting to load the model"}
	}
	return nil, planner.Reason{Kind: planner.StartingSoon}
}

// Idle cache residency must not outrank runnable same-tier demand. Reuse this
// fence in every GPU/RAM release estimate and action; active work and loading
// attempts retain the existing strictly-lower-tier preemption rule.
func (q *Queue) slotReclaimableFor(s *ModelSlot, demand Spec) bool {
	if s.State == "unload_failed" || s.State == "failed" {
		return false
	}
	n := q.comparePriority(q.slotSpec(s), demand)
	if n > 0 && s.PriorityStop == nil && q.preemptionProtected(s.PreemptionCount, s.RunSince) {
		return false
	}
	return n > 0 || n == 0 && s.InFlight == 0 && (s.State == "ready" || s.State == "draining")
}

func (q *Queue) modelPlan(machine string) []ModelSlot {
	defer q.bodyPhaseFinish("model_plan", q.bodyPhaseStart())
	out := []ModelSlot{}
	for _, s := range q.s.ModelSlots {
		if s.Machine == machine {
			slot := *s
			// Keep the adjacent predecessor's strict wire schema unchanged.
			if contains(q.s.Machines[machine].Capabilities, jointMemoryCapability) {
				match := q.priorityMatch(Spec{Project: s.Project, Class: s.Class, Priority: s.Priority})
				slot.PriorityPolicy = &match
			}
			model, _ := q.model(s.Model)
			slot.Placement = q.modelPlacement(model)
			if model.Environment != "" {
				recipe := q.environments.Environments[model.Environment][slotMachine(q.s.Machines[machine], s).GPU]
				slot.EnvironmentRecipe = &recipe
			}
			out = append(out, slot)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	return out
}
func (q *Queue) addCall(c *ModelCall, requestContexts ...context.Context) error {
	requestCtx := requestContext(requestContexts)

	if c.FanOut != "" && (!extensionName.MatchString(c.FanOut) || c.Workload == nil || !c.Workload.valid()) {
		return errors.New("declared calls require a group, input shape and positive work units")
	}
	if err := validateProjectIdentifier(c.Project); err != nil {
		return err
	}
	return q.updateRequest(requestCtx, func() error {
		if q.fleetPausesCalls() {
			return errors.New("fleet upgrade queue cutover: model-call admission paused")
		}
		if _, ok := q.model(c.Model); !ok {
			return errors.New("unknown model")
		}
		if e := q.validateProjectCapacity(callJob(c)); e != nil {
			return e
		}
		if !q.simulation || c.ID == "" {
			c.ID = ID()
		}
		c.Queued = q.clock.Now()
		q.calls[c.ID] = c
		q.maintain()
		return nil
	}, nil)
}
func (q *Queue) finishCallWithMemory(id string, memory *ModelMemoryWindow, ctx context.Context) error {
	return q.updateRequest(ctx, func() error {
		c := q.calls[id]
		if c != nil {
			if s := q.s.ModelSlots[slotKey(c.Machine, c.Model, c.Device)]; s != nil && s.Session == c.Session && s.Attempt == c.Attempt {
				s.InFlight = max(0, s.InFlight-1)
				s.LastUsed = q.clock.Now()
				if memory != nil && memory.RequestID == id {
					peaks := ModelMemoryPeaks{}
					if s.MemoryPeaks != nil {
						peaks = *s.MemoryPeaks
					}
					peaks.Request = newestModelMemoryRequest(peaks.Request, memory)
					s.MemoryPeaks = &peaks
				}
			}
			delete(q.calls, id)
			q.refreshModelPriority(c)
		}
		q.maintain()
		return nil
	}, nil)
}

// Only current use protects a model from reclamation. A completed high-priority
// request must not protect remaining experiments (or an entirely idle model).
func (q *Queue) refreshModelPriority(c *ModelCall) {
	s := q.s.ModelSlots[slotKey(c.Machine, c.Model, c.Device)]
	if s == nil || s.Session != c.Session || s.Attempt != c.Attempt {
		return
	}
	s.Priority = "experiment"
	s.Class = "experiment"
	s.Project = ""
	found := false
	for _, live := range q.calls {
		if live.Machine == c.Machine && live.Session == c.Session && live.Attempt == c.Attempt && live.Model == c.Model && live.Error == "" && (!found || q.comparePriority(callJob(live).Spec, Spec{Project: s.Project, Priority: s.Priority, Class: s.Class}) < 0) {
			s.Priority = live.Priority
			s.Class = live.Class
			s.Project = live.Project
			found = true
		}
	}

}
func modelError(w http.ResponseWriter, status int, message string) {
	if message == priorityPreemptionCause {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"type": "interruption", "code": priorityPreemptionCause, "message": errPriorityPreemption.Error()}})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": message, "type": "mycelium_error"}})
}

// A declared call group runs one call per engine at a time; other calls use
// the model's in-flight bound.
func declaredCallLimit(c *ModelCall, model Model) int {
	if c.FanOut != "" {
		return 1
	}
	return model.MaxInFlight
}

func (a API) modelCall(w http.ResponseWriter, r *http.Request) {
	c := &ModelCall{Project: r.Header.Get("X-Myce-Project"), Priority: r.Header.Get("X-Myce-Priority"), Class: r.Header.Get("X-Myce-Class")}
	if group := r.Header.Get("X-Myce-Fan-Out"); group != "" {
		units, err := strconv.ParseFloat(r.Header.Get("X-Myce-Work-Units"), 64)
		if err != nil {
			modelError(w, 400, "declared calls require positive work units")
			return
		}
		c.FanOut = group
		c.Workload = &Workload{InputShape: r.Header.Get("X-Myce-Input-Shape"), Units: units}
	}
	var data []byte
	var spool *spooledModelRequest
	var bodySize int64
	var e error
	var body struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	generic := strings.HasPrefix(r.URL.Path, "/models/")
	endpoint := r.URL.RequestURI()
	if generic {
		if err := a.Queue.callDefaults(c, Model{}, r.Header, false, r.Context()); err != nil {
			modelError(w, 400, err.Error())
			return
		}
		parts := strings.SplitN(strings.TrimPrefix(r.URL.EscapedPath(), "/models/"), "/", 2)
		if len(parts) != 2 || parts[0] == "" {
			modelError(w, 400, "expected /models/NAME/PATH")
			return
		}
		body.Model, e = url.PathUnescape(parts[0])
		if e != nil {
			modelError(w, 400, "invalid model request")
			return
		}
		body.Stream = true
		endpoint = "/" + parts[1]
		if r.URL.RawQuery != "" {
			endpoint += "?" + r.URL.RawQuery
		}
		spool, bodySize, e = a.Queue.modelUploadSpool().request(r.Context(), r.Body, 0, r.ContentLength)
		if e != nil {
			status := 400
			if errors.Is(e, errModelRequestTooLarge) {
				status = http.StatusRequestEntityTooLarge
			}
			if errors.Is(e, errUploadSpoolFull) {
				status = http.StatusInsufficientStorage
			}
			message := "model upload failed"
			if errors.Is(e, errModelRequestTooLarge) {
				message = "model request too large"
			}
			if errors.Is(e, errUploadSpoolFull) {
				message = e.Error()
			}
			http.Error(w, message, status)
			return
		}
		defer func() {
			if err := spool.Close(); err != nil {
				log.Print("model upload spool cleanup failed")
			}
		}()
	} else {
		var shape map[string]json.RawMessage
		data, e = readBudgetJSON(r, &shape)
		if e != nil {
			respond(w, nil, e)
			return
		}
		if e = json.Unmarshal(data, &body); e != nil {
			modelError(w, 400, "invalid OpenAI JSON request")
			return
		}
	}
	requestUnlock1 := requestLock(r.Context(), &a.Queue.mu)
	model, _ := a.Queue.model(body.Model)
	requestUnlock1()
	if !generic {
		if err := a.Queue.callDefaults(c, model, r.Header, true, r.Context()); err != nil {
			modelError(w, 400, err.Error())
			return
		}
	}
	retrySafe := (!generic || model.RetrySafe)
	var requestUntil time.Time
	c.Model = body.Model
	if !generic && body.Stream && r.URL.Path != "/v1/chat/completions" {
		modelError(w, 400, "streaming is supported for chat only")
		return
	}
	if e = a.Queue.addCall(c, r.Context()); e != nil {
		modelError(w, 400, "invalid model request")
		return
	}
	w.Header().Set(modelMemoryRequestHeader, c.ID)
	var requestMemory *ModelMemoryWindow
	defer func() {
		a.Queue.finishCallWithMemory(c.ID, requestMemory, context.WithoutCancel(r.Context()))
	}()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	attempt := 0
	for {
		if r.Context().Err() != nil {
			return
		}
		var call ModelCall
		var target string
		var timedOut, requestExpired, engineLost bool
		e = a.Queue.updateRequest(r.Context(), func() error {
			a.Queue.maintain()
			call = *a.Queue.calls[c.ID]
			timedOut = a.Queue.models.Wait > 0 && a.Queue.clock.Now().Sub(call.Queued) >= a.Queue.models.Wait
			requestExpired = !requestUntil.IsZero() && !a.Queue.clock.Now().Before(requestUntil)
			engineLost = a.Queue.engineAttemptLost(&call)
			if m := a.Queue.s.Machines[call.Machine]; m != nil && !m.Gone && m.Session == call.Session && a.Queue.callAttemptLive(&call) {
				target = m.ModelURL
			}
			return nil
		}, nil)
		if e != nil {
			modelError(w, 503, "model call failed")
			return
		}
		if requestExpired {
			modelError(w, 504, errModelRequestTimeout.Error())
			return
		}
		if call.Error != "" {
			if call.PriorityStop != nil {
				modelError(w, 503, priorityPreemptionCause)
			} else {
				modelError(w, 503, call.Error)
			}
			return
		}
		if timedOut {
			modelError(w, 504, "maximum model wait exceeded")
			return
		}
		if target == "" && call.Machine != "" {
			if !retrySafe || engineLost && !model.RetrySafe || attempt >= 1 {
				modelError(w, 503, "model call failed; retry unavailable or exhausted")
				return
			}
			attempt++
			if e = a.Queue.retryCall(c.ID, r.Context()); e != nil {
				modelError(w, 503, "model call failed")
				return
			}
			continue
		}
		if target != "" {
			if requestUntil.IsZero() {
				requestUnlock2 := requestLock(r.Context(), &a.Queue.mu)
				requestUntil = a.Queue.clock.Now().Add(model.requestTimeout())
				requestUnlock2()
			}
			proxyCtx, cancelCause := context.WithCancelCause(r.Context())
			cancel := func() { cancelCause(context.Canceled) }
			done := make(chan struct{})
			go func() {
				defer close(done)
				wake := time.NewTicker(20 * time.Millisecond)
				defer wake.Stop()
				for {
					select {
					case <-proxyCtx.Done():
						return
					case <-wake.C:
						requestUnlock3 := requestLock(r.Context(), &a.Queue.mu)
						m := a.Queue.s.Machines[call.Machine]
						live := a.Queue.calls[c.ID]
						expired := !a.Queue.clock.Now().Before(requestUntil)
						preempted := live != nil && live.PriorityStop != nil && live.Error != ""
						lost := m == nil || m.Gone || m.Session != call.Session || live != nil && live.Error != "" || !a.Queue.callAttemptLive(&call)
						requestUnlock3()
						if expired {
							cancelCause(errModelRequestTimeout)
							return
						}
						if preempted {
							cancelCause(errPriorityPreemption)
							return
						}
						if lost {
							cancel()
							return
						}
					}
				}
			}()
			var requestBody io.Reader = bytes.NewReader(data)
			if generic {
				if _, e = spool.Seek(0, io.SeekStart); e != nil {
					cancel()
					<-done
					modelError(w, 503, "model call failed")
					return
				}
				// LimitReader intentionally exposes only io.Reader, so the HTTP
				// transport cannot close the replayable spool after attempt one.
				requestBody = io.LimitReader(spool, bodySize)
			}
			proxyPath := endpoint
			if generic {
				proxyPath = "/models/" + url.PathEscape(body.Model) + endpoint
			}
			req, e := http.NewRequestWithContext(proxyCtx, r.Method, target+proxyPath, requestBody)
			if e != nil {
				cancel()
				<-done
				modelError(w, 503, "model call failed")
				return
			}
			req.Header = proxyHeaders(r.Header)
			req.Header.Set("Authorization", "Bearer "+a.Token)
			req.Header.Set("X-Myce-Session", call.Session)
			req.Header.Set("X-Myce-Engine-Attempt", call.Attempt)
			req.Header.Set(modelMemoryRequestHeader, call.ID)
			if generic {
				req.ContentLength = bodySize
			}

			res, e := modelHTTPClient.Do(req)
			notForwarded := res != nil && call.Attempt != "" && res.Header.Get("X-Myce-Engine-Rejected") == call.Attempt
			requestUnlock4 := requestLock(r.Context(), &a.Queue.mu)
			expired := !a.Queue.clock.Now().Before(requestUntil)
			requestUnlock4()
			if expired {
				if res != nil {
					res.Body.Close()
				}
				cancelCause(errModelRequestTimeout)
				<-done
				modelError(w, 504, errModelRequestTimeout.Error())
				return
			}
			requestUnlock5 := requestLock(r.Context(), &a.Queue.mu)
			attemptLost := !a.Queue.callAttemptLive(&call)
			engineLost = a.Queue.engineAttemptLost(&call)
			requestUnlock5()
			if notForwarded {
				res.Body.Close()
				res, e = nil, errors.New("engine rejected before forwarding")
			} else if res != nil && (attemptLost || call.Attempt != "" && res.Header.Get("X-Myce-Engine-Failed") == call.Attempt) {
				engineLost = true
				res.Body.Close()
				res = nil
				e = errors.New("engine attempt lost")
			}
			if e == nil && res.StatusCode >= 400 && (generic || res.StatusCode < 500) {
				status := res.StatusCode
				res.Body.Close()
				cancel()
				<-done
				modelError(w, status, "upstream model request failed")
				return
			}
			if e == nil && res.StatusCode < 400 {
				if !body.Stream {
					response, readErr := io.ReadAll(res.Body)
					if readErr == nil {
						requestMemory = readModelRequestMemory(res, call.ID)
						copyProxyHeaders(w.Header(), res.Header)
						w.WriteHeader(res.StatusCode)
						_, _ = w.Write(response)
						res.Body.Close()
						cancel()
						<-done
						return
					}
					e = readErr // Buffer non-stream responses so a lost worker can be retried safely.
				} else {
					started := false
					buf := make([]byte, 16384)
					for {
						n, readErr := res.Body.Read(buf)
						if n > 0 {
							if !started {
								copyProxyHeaders(w.Header(), res.Header)
								w.Header().Add("Trailer", "X-Myce-Error-Code")
								w.WriteHeader(res.StatusCode)
								started = true
							}
							if _, e = w.Write(buf[:n]); e != nil {
								res.Body.Close()
								cancel()
								<-done
								return
							}
							if f, ok := w.(http.Flusher); ok {
								f.Flush()
							}
						}
						if readErr != nil {
							if readErr == io.EOF {
								requestMemory = readModelRequestMemory(res, call.ID)
							}
							// Unload can close the transport before the watcher runs.
							requestUnlock6 := requestLock(r.Context(), &a.Queue.mu)
							live := a.Queue.calls[c.ID]
							preempted := live != nil && live.PriorityStop != nil && live.Error != ""
							requestUnlock6()
							if preempted {
								cancelCause(errPriorityPreemption)
							}
							if (readErr != io.EOF || errors.Is(context.Cause(proxyCtx), errPriorityPreemption)) && started && !generic {
								message := "worker lost after streaming response started; unsafe to retry"
								if errors.Is(context.Cause(proxyCtx), errModelRequestTimeout) {
									message = errModelRequestTimeout.Error()
								}
								if errors.Is(context.Cause(proxyCtx), errPriorityPreemption) {
									_, _ = fmt.Fprintf(w, "\ndata: {\"error\":{\"type\":\"interruption\",\"code\":\"priority_preemption\",\"message\":%q}}\n\n", errPriorityPreemption.Error())
								} else {
									_, _ = fmt.Fprintf(w, "\ndata: {\"error\":{\"message\":%q}}\n\n", message)
								}
								if f, ok := w.(http.Flusher); ok {
									f.Flush()
								}
							}
							if generic && started && errors.Is(context.Cause(proxyCtx), errPriorityPreemption) {
								w.Header().Set("X-Myce-Error-Code", priorityPreemptionCause)
								res.Body.Close()
								cancel()
								<-done
								return
							}
							if generic && started && readErr != io.EOF {
								res.Body.Close()
								cancel()
								<-done
								panic(http.ErrAbortHandler)
							}
							if started || readErr == io.EOF {
								if !started {
									copyProxyHeaders(w.Header(), res.Header)
									w.WriteHeader(res.StatusCode)
								}
								res.Body.Close()
								cancel()
								<-done
								return
							}
							e = readErr
							break
						}
					}
				}
			}
			if res != nil {
				res.Body.Close()
			}
			requestUnlock7 := requestLock(r.Context(), &a.Queue.mu)
			expired = !a.Queue.clock.Now().Before(requestUntil)
			requestUnlock7()
			if expired {
				cancelCause(errModelRequestTimeout)
			}
			cancel()
			<-done
			if errors.Is(context.Cause(proxyCtx), errModelRequestTimeout) {
				modelError(w, 504, errModelRequestTimeout.Error())
				return
			}
			if r.Context().Err() != nil {
				return
			}
			requestUnlock8 := requestLock(r.Context(), &a.Queue.mu)
			live := a.Queue.calls[c.ID]
			engineLost = engineLost || a.Queue.engineAttemptLost(&call)
			preempted := ""
			if live != nil {
				preempted = live.Error
				if preempted != "" && live.PriorityStop != nil {
					preempted = priorityPreemptionCause
				}
			}
			requestUnlock8()
			if preempted != "" {
				modelError(w, 503, preempted)
				return
			}
			if !notForwarded && (!retrySafe || engineLost && !model.RetrySafe) || attempt >= 1 {
				modelError(w, 503, "model call failed; retry unavailable or exhausted")
				return
			}
			attempt++
			e = a.Queue.retryCall(c.ID, r.Context())
			if e != nil {
				modelError(w, 503, "model call failed")
				return
			}
		}
		select {
		case <-r.Context().Done():
			return
		case <-tick.C:
		}
	}
}

func (q *Queue) retryCall(id string, requestContexts ...context.Context) error {
	requestCtx := requestContext(requestContexts)

	return q.updateRequest(requestCtx, func() error {
		live := q.calls[id]
		if live == nil {
			return errors.New("model call no longer active")
		}
		previous := *live
		if s := q.s.ModelSlots[slotKey(live.Machine, live.Model, live.Device)]; s != nil && s.Session == live.Session && s.Attempt == live.Attempt {
			s.InFlight = max(0, s.InFlight-1)
			s.LastUsed = q.clock.Now()
		}
		live.Exclude = live.Machine
		live.ExcludeAttempt = live.Attempt
		live.Attempt = ""
		live.Machine = ""
		live.StartedAt = nil
		live.WaitingSince = q.clock.Now()
		live.Session = ""
		q.refreshModelPriority(&previous)
		q.maintain()
		return nil
	}, nil)
}

func modelConfigHash(c ModelConfig) string {
	if c.legacyHash != "" {
		return c.legacyHash
	}
	if registration := c.registered(); registration != nil {
		return registration.hash
	}
	models := append([]Model(nil), c.Models...)
	sort.Slice(models, func(i, j int) bool { return models[i].Name < models[j].Name })
	data, _ := json.Marshal(models)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func (q *Queue) catalogStale(m *Machine) bool {
	if m.ModelConfigHash == "" && (m.ModelURL == "" || len(q.models.Models) == 0) {
		return false // Legacy reports without a model endpoint carry no catalog identity.
	}
	return m.ModelConfigHash != modelConfigHash(q.models)
}

// Batch workers run one command at a time. Plan its release together with
// resident models, rather than requiring either allocation alone to suffice.
func (q *Queue) makeBatchRoom(id string, winners map[string]*Job, scan *placementScan) (string, bool) {
	plans := make(map[string]*placementPlan)
	var routes []planner.ReleaseRoute
	for _, m := range scan.machines {
		target := targetKey(m)
		winner := winners[target]
		if winner == nil || winner.ID != id || q.unreported[m.ID] || !q.scanPlacementAllowed(winner, m, scan) {
			continue
		}
		if q.hasProductionHold(m) && q.productionPreparationRoute(q.s.Jobs[id], m).recipe.Key != "" {
			continue // The builder gets its own release plan before the command.
		}
		p := q.candidates(m, scan).batchPlan(winner)
		if p == nil || p.poolReclaim && (!environmentReady(winner, m) || winner.PreemptionPlacement != nil &&
			(q.preemptionReleasesPending(winner) || q.maintenance == nil || q.maintenance.memoryCheckin != m.ID)) {
			continue
		}
		plans[target] = p
		routes = append(routes, planner.ReleaseRoute{ID: target, RecheckRAM: p.poolRecheck, Stops: p.stops, Disruptions: p.cost, Moves: q.releaseMoves(p, winner.ID)})
	}
	if len(routes) > 1 {
		values := q.placementValues(scan)
		for i := range routes {
			r := &routes[i]
			m := plans[r.ID].machine
			r.Host = plannerHostValue(values[hostID(m)])
			estimate := q.completionOn(winners[r.ID], m)
			r.Completion = &estimate
		}
	}
	plan := planner.Place(planner.Snapshot{ReleaseRoutes: routes}, q.clock)
	best, selected := plans[plan.ReleaseRoute], winners[plan.ReleaseRoute]
	if best == nil {
		return "", false
	}
	// Empty release plans only reserve this target's turn in the local pass.
	// Any victim, preparation or retained placement can mutate eligibility;
	// conservatively rebuild after those, including already-stopping victims.
	changed := len(best.jobs) > 0 || len(best.slots) > 0 || len(best.calls) > 0 ||
		best.preparations && len(q.s.PreparationPlans) > 0 || q.s.Jobs[id].PreemptionPlacement != nil
	if best.stops > 0 {
		live := q.touchJob(id)
		if live.PreemptionPlacement == nil {
			live.PreemptionPlacement = &PreemptionPlacement{Machine: best.machine.ID, Session: best.machine.Session, Device: best.machine.Device}
		}
	}
	q.applyPlacement(best, selected, plan.Moves)
	if changed {
		q.retainPlacementReleases(best, q.touchJob(id))
	}
	return targetKey(best.machine), changed
}

// The caller rebuilds scan after any release changes custody, so this check
// shares the pass's planning cache, as candidate building does. Without it,
// every waiting job rescanned the live set per target (#2179).
func (q *Queue) scanPlacementAllowed(j *Job, m *Machine, scan *placementScan) bool {
	if q.memoryPlanning != nil {
		return q.placementAllowed(j, m)
	}
	if scan.memory == nil {
		scan.memory = newMemoryPlanningCache()
	}
	q.memoryPlanning = scan.memory
	defer func() { q.memoryPlanning = nil }()
	return q.placementAllowed(j, m)
}

var errPriorityPreemption = errors.New("model call interrupted by higher priority demand")

var errModelRequestTimeout = errors.New("model request timeout exceeded")

func (m Model) requestTimeout() time.Duration {
	if m.RequestTimeout == 0 {
		return 10 * time.Minute
	}
	return m.RequestTimeout
}

func (q *Queue) modelPlacement(model Model) *ModelPlacement {
	if model.Project == "" && len(model.AllowedMachines) == 0 {
		return nil
	}
	return &ModelPlacement{Project: model.Project, AllowedMachines: append([]string(nil), model.AllowedMachines...), ProjectMachines: append([]string(nil), q.s.Policies[model.Project].AllowedMachines...)}
}
