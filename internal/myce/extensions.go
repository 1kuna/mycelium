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
	"io/fs"
	"math"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// Eight representations can coexist during extension read, clone, YAML/JSON,
// base64 transport and fingerprinting. Each gets a physical memory share.
func extensionByteLimit() (int, error) {
	return extensionByteLimitFrom(&requestBudgets{})
}

func extensionByteLimitFrom(b *requestBudgets) (int, error) {
	n, err := b.capacity(context.Background())
	if err != nil {
		return 0, err
	}
	return int(min(int64(math.MaxInt), n/8)), nil
}

var extensionName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// Extension is one small folder. Files and Digest are immutable transport data,
// not extra authoring fields in extension.yaml. Downloads live in its cache.
type Extension struct {
	Resident           *retiredField     `json:"resident,omitempty" yaml:"resident,omitempty"`
	RequirementReasons map[string]string `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	Isolation          string            `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason             string            `json:"reason,omitempty" yaml:"reason,omitempty"`
	// Server-owned registration metadata, outside immutable bundle identity.
	// Absent on persisted pre-policy registrations and their frozen job copies.
	SandboxDefault    bool                                    `json:"sandbox_default,omitempty" yaml:"-"`
	Outputs           []string                                `json:"outputs,omitempty" yaml:"outputs,omitempty"`
	Assets            FileManifest                            `json:"assets,omitempty" yaml:"assets,omitempty"`
	DefaultClass      string                                  `json:"default_class,omitempty" yaml:"default_class,omitempty"`
	Variants          []ExtensionVariant                      `json:"variants,omitempty" yaml:"variants,omitempty"`
	Name              string                                  `json:"name" yaml:"name"`
	Version           string                                  `json:"version" yaml:"version"`
	Purpose           string                                  `json:"purpose" yaml:"purpose"`
	Platforms         []string                                `json:"platforms" yaml:"platforms"`
	Kinds             []string                                `json:"kinds,omitempty" yaml:"kinds,omitempty"`
	ProgramTypes      []string                                `json:"program_types,omitempty" yaml:"program_types,omitempty"`
	MemoryGB          float64                                 `json:"memory_gb" yaml:"memory_gb"`
	HostMemoryGB      float64                                 `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
	Resumable         bool                                    `json:"resumable,omitempty" yaml:"resumable,omitempty"`
	Setup             []string                                `json:"setup,omitempty" yaml:"setup,omitempty"`
	Run               []string                                `json:"run" yaml:"run"`
	Check             []string                                `json:"check,omitempty" yaml:"check,omitempty"`
	Baselines         map[string]ExtensionBaseline            `json:"baselines,omitempty" yaml:"baselines,omitempty"`
	PlatformBaselines map[string]map[string]ExtensionBaseline `json:"platform_baselines,omitempty" yaml:"platform_baselines,omitempty"`
	Notes             string                                  `json:"notes,omitempty" yaml:"notes,omitempty"`
	Files             map[string][]byte                       `json:"files,omitempty" yaml:"-"`
	FilesRef          *FileRef                                `json:"files_ref,omitempty" yaml:"-"`
	Digest            string                                  `json:"digest" yaml:"-"`

	// Registration policy is not part of the authored bundle digest.
	ProductionParityRequired bool `json:"production_parity_required,omitempty" yaml:"-"`
}

// Baselines are per kind/program type, so a program check cannot qualify an
// unrelated kind. Inputs and native outputs are bundled; check receives only
// inputs and writes its actual output to MYCE_CHECK_OUTPUT.
type ExtensionBaseline struct {
	Input     string  `json:"input" yaml:"input"`
	Output    string  `json:"output" yaml:"output"`
	Measure   string  `json:"measure" yaml:"measure"` // exact or numeric (JSON array)
	Absolute  float64 `json:"absolute,omitempty" yaml:"absolute,omitempty"`
	Relative  float64 `json:"relative,omitempty" yaml:"relative,omitempty"`
	Native    string  `json:"native" yaml:"native"`
	Variation string  `json:"variation" yaml:"variation"`
}
type Program struct {
	Type string   `json:"type" yaml:"type"`
	File string   `json:"file" yaml:"file"` // local name in inputs, never a machine path
	Args []string `json:"args,omitempty" yaml:"args,omitempty"`
}
type SizeHint struct {
	MemoryGB     float64 `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	HostMemoryGB float64 `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
}

func (s SizeHint) valid() bool {
	return validMemoryValue(s.MemoryGB) && validMemoryValue(s.HostMemoryGB) && (s.MemoryGB > 0 || s.HostMemoryGB > 0)
}

type ExtensionSelection struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Digest  string `json:"digest"`
}

func safeRelative(p string) bool {
	return p != "" && !strings.Contains(p, "\\") && !strings.Contains(p, ":") && !filepath.IsAbs(p) && filepath.Clean(p) == p && p != "." && p != ".." && !strings.HasPrefix(p, "../")
}
func extensionKey(e Extension) string { return e.Name + "@" + e.Version }
func (s Spec) extensionJob() bool {
	return s.Kind != "" || s.Program != nil || s.Extension != "" || s.ExtensionDigest != "" || s.ExtensionCheck != nil
}
func (s Spec) workType() string {
	if s.ExtensionCheck != nil {
		return s.ExtensionCheck.Work
	}
	if s.Program != nil {
		return "program:" + s.Program.Type
	}
	if s.Kind != "" {
		return "kind:" + s.Kind
	}
	name, _, _ := strings.Cut(s.Extension, "@")
	return "extension:" + name
}
func (e Extension) handles(s Spec) bool {
	if s.Kind == "" && s.Program == nil {
		name, _, _ := strings.Cut(s.Extension, "@")
		return name == e.Name
	}
	if s.Program != nil {
		return slices.Contains(e.ProgramTypes, s.Program.Type)
	}
	return slices.Contains(e.Kinds, s.Kind)
}
func (e Extension) validate() error {
	if e.Resident != nil {
		return retiredResidentError()
	}
	if err := ValidateNativeIsolation(e.Isolation, e.Reason); err != nil {
		return err
	}
	names := map[string]string{}
	for _, name := range e.Outputs {
		names[name] = "results"
	}
	if len(names) != len(e.Outputs) {
		return errors.New("duplicate extension output")
	}
	if err := validateExtensionJob(Spec{Outputs: names}); err != nil {
		return err
	}
	if err := e.Assets.validate(); err != nil {
		return err
	}
	if strings.Contains(e.DefaultClass, "/") {
		return errors.New("default_class cannot contain slash")
	}
	if len(e.Variants) > 0 {
		return e.validateVariants()
	}
	if !extensionName.MatchString(e.Name) || !extensionName.MatchString(e.Version) || e.Purpose == "" || len(e.Platforms) == 0 || len(e.Kinds)+len(e.ProgramTypes) == 0 || len(e.Run) == 0 || e.Run[0] == "" {
		return errors.New("extension requires name, version, purpose, platforms, work types and run argv")
	}
	if !validMemoryValue(e.MemoryGB) || !validMemoryValue(e.HostMemoryGB) {
		return errors.New("extension memory hints must be finite and nonnegative")
	}
	for _, p := range e.Platforms {
		if !validGPU(p) {
			return fmt.Errorf("unknown extension platform %s", p)
		}
	}
	for _, n := range append(slices.Clone(e.Kinds), e.ProgramTypes...) {
		if !extensionName.MatchString(n) {
			return errors.New("invalid extension work type")
		}
	}
	if len(e.PlatformBaselines) > 0 && len(e.Baselines) > 0 {
		return errors.New("choose baselines or platform_baselines; cross-platform fallback is not allowed")
	}
	if err := e.validateBaselines(e.Baselines); err != nil {
		return err
	}
	for platform, baselines := range e.PlatformBaselines {
		if !slices.Contains(e.Platforms, platform) || len(baselines) == 0 {
			return errors.New("platform baselines require a supported platform and native work references")
		}
		if err := e.validateBaselines(baselines); err != nil {
			return err
		}
	}
	return nil
}

// Platform-specific references never fall back to another backend's output.
// Older frozen extensions retain their declared common reference.
func (e Extension) baseline(work, platform string) (ExtensionBaseline, bool) {
	if len(e.PlatformBaselines) > 0 {
		b, ok := e.PlatformBaselines[platform][work]
		return b, ok
	}
	b, ok := e.Baselines[work]
	return b, ok
}

func (e Extension) validateBaselines(baselines map[string]ExtensionBaseline) error {
	for k, b := range baselines {
		s := Spec{Kind: strings.TrimPrefix(k, "kind:")}
		if strings.HasPrefix(k, "program:") {
			s = Spec{Program: &Program{Type: strings.TrimPrefix(k, "program:")}}
		} else if strings.HasPrefix(k, "extension:") {
			s = Spec{Extension: strings.TrimPrefix(k, "extension:")}
		} else if !strings.HasPrefix(k, "kind:") {
			return errors.New("baseline key must be kind:NAME or program:TYPE")
		}
		if !e.handles(s) || !safeRelative(b.Input) || !safeRelative(b.Output) || b.Native == "" || b.Variation == "" || !validMemoryValue(b.Absolute) || !validMemoryValue(b.Relative) {
			return errors.New("baseline requires handled work, bundled input/output, native provenance and measured variation")
		}
		if b.Measure != "exact" && b.Measure != "numeric" {
			return errors.New("baseline measure must be exact or numeric")
		}
		if b.Measure == "exact" && (b.Absolute != 0 || b.Relative != 0) {
			return errors.New("exact comparison cannot declare numeric tolerance")
		}
		if len(e.Check) == 0 || e.Check[0] == "" {
			return errors.New("baseline requires check argv")
		}
		if _, ok := e.Files[b.Input]; !ok {
			return errors.New("baseline input not bundled")
		}
		if _, ok := e.Files[b.Output]; !ok {
			return errors.New("native output not bundled")
		}
	}
	return nil
}
func extensionFromFiles(files map[string][]byte) (Extension, error) {
	limit, err := extensionByteLimit()
	if err != nil {
		return Extension{}, err
	}
	var totalBytes int64
	for _, b := range files {
		totalBytes += int64(len(b))
		if totalBytes > int64(limit) {
			return Extension{}, budgetRefusal(int64(limit))
		}
	}
	owned := make(map[string][]byte, len(files))
	for n, b := range files {
		owned[n] = slices.Clone(b)
	}
	files = owned
	var e Extension
	total := 0
	for n, b := range files {
		if !safeRelative(n) {
			return e, errors.New("invalid extension file path")
		}
		total += len(b)
	}
	if total > limit {
		return e, budgetRefusal(int64(limit))
	}
	d := yaml.NewDecoder(bytes.NewReader(files["extension.yaml"]))
	d.KnownFields(true)
	if err := d.Decode(&e); err != nil {
		return e, err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return e, errors.New("expected one extension description")
	}
	e.Files = files
	if err := e.validate(); err != nil {
		return e, err
	}
	b, err := json.Marshal(files)
	if err != nil {
		return e, err
	}
	h := sha256.Sum256(b)
	e.Digest = hex.EncodeToString(h[:])
	if err := e.snapshotVariantEnvironments(); err != nil {
		return e, err
	}
	return e, nil
}
func ReadExtension(folder string) (Extension, error) {
	return readExtension(folder, nil)
}

func readExtension(folder string, include func(string) bool) (Extension, error) {
	limit, err := extensionByteLimit()
	if err != nil {
		return Extension{}, err
	}
	files, err := readExtensionFolder(folder, int64(limit), readCapacityFile, include)
	if err != nil {
		return Extension{}, err
	}
	return extensionFromFiles(files)
}
func readExtensionFolder(folder string, limit int64, read func(string, int64) ([]byte, error), include func(string) bool) (map[string][]byte, error) {
	files := map[string][]byte{}
	total := int64(0)
	err := filepath.WalkDir(folder, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return errors.New("extension files must be regular (no symlinks)")
		}
		n, err := filepath.Rel(folder, p)
		if err != nil {
			return err
		}
		n = filepath.ToSlash(n)
		if include != nil && !include(n) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Size() > limit-total {
			return budgetRefusal(int64(limit))
		}
		b, err := read(p, limit-total)
		if err != nil {
			return err
		}
		total += int64(len(b))
		files[n] = b
		return nil
	})
	if err != nil {
		return nil, err
	}
	return files, nil
}
func (q *Queue) AddExtension(e Extension, requestContexts ...context.Context) error {
	requestCtx := requestContext(requestContexts)

	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	checked, err := extensionFromFiles(e.Files)
	if err != nil {
		return err
	}
	// Outside q.mu: the workers' Pixi up-to-date check is a local subprocess.
	if err := checkExtensionPixiLocks(requestCtx, checked); err != nil {
		return err
	}
	requestUnlock1 := requestReadLock(requestCtx, &q.mu)
	store := q.files
	requestUnlock1()
	if !q.simulation {
		if err := store.freezeExtension(&checked, requestCtx); err != nil {
			return err
		}
	}
	return q.updateRequest(requestCtx, func() error {
		if q.files != store {
			return ErrStale
		}
		if q.s.Extensions == nil {
			q.s.Extensions = map[string]Extension{}
		}
		k := extensionKey(checked)
		checked.SandboxDefault = true
		checked.ProductionParityRequired = len(checked.Variants) > 1
		if old, ok := q.s.Extensions[k]; ok {
			if old.Digest != checked.Digest {
				return frozenExtensionConflict(k, old.Digest, checked.Digest)
			}
			checked.SandboxDefault = old.SandboxDefault
			checked.ProductionParityRequired = old.ProductionParityRequired
		}
		q.touchCatalog("extensions/" + k)
		q.s.Extensions[k] = checked
		for _, j := range q.liveJobs() {
			if j.State == "queued" && j.Spec.extensionJob() && len(j.Extensions) == 0 {
				j.Extensions, _ = q.resolveExtensions(&j.Spec)
			}
		}
		return nil
	}, nil)
}
func (q *Queue) Extensions(requestContexts ...context.Context) []Extension {
	requestCtx := requestContext(requestContexts)

	requestUnlock1 := requestLock(requestCtx, &q.mu)
	defer requestUnlock1()
	out := []Extension{}
	for _, e := range q.s.Extensions {
		e.Files = nil
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b Extension) int { return strings.Compare(extensionKey(a), extensionKey(b)) })
	return out
}
func (q *Queue) resolveExtensions(s *Spec) ([]Extension, error) {
	if !s.extensionJob() {
		return nil, nil
	}
	if s.Extension != "" || s.ExtensionDigest != "" {
		return q.resolveExplicitExtension(s)
	}
	out := []Extension{}
	platforms := []string{}
	for _, e := range q.s.Extensions {
		if !e.handles(*s) {
			continue
		}
		if len(e.Variants) > 0 && len(s.Run.Env) > 0 {
			return nil, errors.New("variant jobs use extension-owned execution env")
		}
		out = append(out, e)
		platforms = append(platforms, e.platforms()...)
		s.Needs.MemoryGB = max(s.Needs.MemoryGB, e.MemoryGB)
		s.Needs.HostMemoryGB = max(s.Needs.HostMemoryGB, e.HostMemoryGB)
	}
	sort.Slice(out, func(i, j int) bool { return extensionKey(out[i]) < extensionKey(out[j]) })
	slices.Sort(platforms)
	platforms = slices.Compact(platforms)
	// Unknown work waits and can pick up an extension added later. Its hint is
	// conservative admission only, not a measured capability profile (#37).
	s.Needs.MemoryGB = max(s.Needs.MemoryGB, s.SizeHint.MemoryGB)
	s.Needs.HostMemoryGB = max(s.Needs.HostMemoryGB, s.SizeHint.HostMemoryGB)
	if len(platforms) == 0 {
		s.Needs.Platform = Platform{Any: true}
	} else {
		s.Needs.Platform = Platform{Required: platforms}
	}
	return out, nil
}
func qualifiedExtension(j *Job, m *Machine) *Extension {
	if !extensionBackendAllowed(j, m.GPU) {
		return nil
	}
	if len(m.groupMembers) > 0 {
		// Every card carries its own qualification for the same extension.
		var out *Extension
		for _, card := range m.groupMembers {
			e := qualifiedExtension(j, card)
			if e == nil || out != nil && e.Digest != out.Digest {
				return nil
			}
			out = e
		}
		return out
	}
	for i := range j.Extensions {
		e := &j.Extensions[i]
		if (j.State == "running" || j.State == "stopping") && j.Extension != nil && j.Extension.Digest != e.Digest {
			continue
		}
		if !e.matchesTarget(m) || !slices.Contains(e.platforms(), m.GPU) || (j.Spec.Resumable && !e.Resumable) {
			continue
		}
		// Only the frozen check command may run before qualification. Its
		// preparation still crosses E2's ordinary launch/custody boundary.
		if j.Spec.ExtensionCheck != nil && slices.Contains(extensionWorks(*e), j.Spec.workType()) {
			if r := automaticExtensionCheck(j); r != nil && !matchingExtensionReport(*e, m, *r) {
				continue
			}
			return e
		}
		for _, r := range m.ExtensionReports {
			if r.Work == j.Spec.workType() && extensionQualificationReason(*e, r, m) == "" {
				return e
			}
		}
	}
	return nil
}

// Alternatives are evaluated separately on the exact worker target. These
// copies carry the reservation the queue will persist if this variant wins.
// Structural validation deliberately does not require current qualification.
func extensionJobs(j *Job, m *Machine, qualified bool) []*Job {
	candidates, _ := extensionJobsWithRefusal(j, m, qualified)
	return candidates
}

func extensionJobsWithRefusal(j *Job, m *Machine, qualified bool) ([]*Job, string) {
	return extensionCandidates(j, m, qualified, false)
}

// A serial piece clears parent metadata on the candidate already being built,
// rather than allocating an intermediate full Job before lowering it.
func extensionCandidates(j *Job, m *Machine, qualified, piece bool) ([]*Job, string) {
	if m.GPU == "cpu" && j.State == "queued" && j.Spec.cpuFallback() {
		if c := cpuFallbackCandidate(j, m); c != nil {
			if piece {
				c.Spec.FanOut, c.FanOut = nil, nil
			}
			return []*Job{c}, ""
		}
		return nil, "platform"
	}
	if !j.Spec.extensionJob() || j.State == "running" || j.State == "stopping" || j.MemoryEnvelope != nil && j.MemoryEnvelope.Machine == m.ID && j.MemoryEnvelope.Device == m.Device {
		if piece {
			copy := *j
			copy.Spec.FanOut, copy.FanOut = nil, nil
			return []*Job{&copy}, ""
		}
		return []*Job{j}, ""
	}
	if !extensionBackendAllowed(j, m.GPU) {
		return nil, "platform"
	}
	if !callerDeviceAllowed(j, m) {
		return nil, "device"
	}
	var out []*Job
	refusal := "extension"
	for _, e := range j.Extensions {
		if !e.matchesTarget(m) || !slices.Contains(e.platforms(), m.GPU) {
			continue
		}
		if len(j.Spec.SharedInputs) > 0 {
			candidate := j.Spec
			if piece {
				candidate.FanOut = nil
			}
			if err := e.lower(&candidate, m); err != nil {
				continue
			}
		}
		copy := *j
		if piece {
			copy.Spec.FanOut, copy.FanOut = nil, nil
		}
		copy.Extensions = []Extension{e}
		if qualified && qualifiedExtension(&copy, m) == nil {
			continue
		}
		if v := e.variant(machineTarget(m)); v != nil {
			copy.Spec.Needs = v.Needs
			copy.Spec.Needs.Tools = slices.Clone(v.Needs.Tools)
			for _, tool := range j.Spec.Needs.Tools {
				if !slices.Contains(copy.Spec.Needs.Tools, tool) {
					copy.Spec.Needs.Tools = append(copy.Spec.Needs.Tools, tool)
				}
			}
			copy.Spec.Needs.Network = v.Needs.Network || j.Spec.Needs.Network
			copy.Spec.Needs.MinCPUCores = max(v.Needs.MinCPUCores, j.Spec.Needs.MinCPUCores)
			copy.Spec.Needs.MinHostMemoryGB = max(v.Needs.MinHostMemoryGB, j.Spec.Needs.MinHostMemoryGB)
			copy.Spec.Needs.MinDeviceMemoryGB = max(v.Needs.MinDeviceMemoryGB, j.Spec.Needs.MinDeviceMemoryGB)
			if j.Spec.Needs.Memory != "" {
				copy.Spec.Needs.Memory = j.Spec.Needs.Memory
			}
			if copy.Spec.Needs.Memory == "auto" && copy.MemoryFallback == nil {
				copy.MemoryFallback = &SizeHint{MemoryGB: j.Spec.SizeHint.MemoryGB, HostMemoryGB: j.Spec.SizeHint.HostMemoryGB}
			}
			floor, caller := v.Needs.GPU, j.Spec.Needs.GPU
			if caller != nil {
				selection := *caller
				if !hardDevicePin(j.Spec) {
					selection.Devices = nil
				}
				if floor != nil {
					selection.Count = floor.Count
					if floor.Devices != nil {
						selection.Devices = slices.Clone(floor.Devices)
						if hardDevicePin(j.Spec) && caller.Devices != nil {
							selection.Devices = slices.DeleteFunc(selection.Devices, func(id string) bool { return !slices.Contains(caller.Devices, id) })
						}
					}
				}
				copy.Spec.Needs.GPU = &selection
			}
			if !deviceAllowed(&copy, m) {
				refusal = "device"
				continue
			}
			copy.Spec.Needs.Platform = Platform{Required: []string{m.GPU}}
			copy.Spec.Needs.MemoryGB = max(copy.Spec.Needs.MemoryGB, j.Spec.SizeHint.MemoryGB)
			copy.Spec.Needs.HostMemoryGB = max(copy.Spec.Needs.HostMemoryGB, j.Spec.SizeHint.HostMemoryGB)
			// Retry reservations are floors on every backend and entry path.
			// Unresolved program estimates may still include other backends;
			// successful learned needs remain scoped to their target.
			if j.OOMRetries > 0 || len(j.Spec.Needs.Platform.Required) == 1 && j.Spec.Needs.Platform.Required[0] == m.GPU {
				copy.Spec.Needs.CPUCores = max(copy.Spec.Needs.CPUCores, j.Spec.Needs.CPUCores)
				copy.Spec.Needs.MemoryGB = max(copy.Spec.Needs.MemoryGB, j.Spec.Needs.MemoryGB)
				copy.Spec.Needs.HostMemoryGB = max(copy.Spec.Needs.HostMemoryGB, j.Spec.Needs.HostMemoryGB)
			}
			if normalizeResources(&copy.Spec) != nil {
				continue
			}
		} else if g := copy.Spec.Needs.GPU; g != nil && !hardDevicePin(j.Spec) && g.Devices != nil {
			selection := *g
			selection.Devices = nil
			copy.Spec.Needs.GPU = &selection
		}
		out = append(out, &copy)
	}
	return out, refusal
}

func extensionCanRun(j *Job, m *Machine) bool {
	return !j.Spec.extensionJob() || qualifiedExtension(j, m) != nil
}
func extensionWaitingReason(j *Job, machines map[string]*Machine) string {
	if !j.Spec.extensionJob() {
		return ""
	}
	if len(j.Extensions) == 0 {
		return "waiting for an extension for " + j.Spec.workType()
	}
	reasons := []string{}
	for _, m := range machines {
		if !m.Gone && !m.Leaving && qualifiedExtension(j, m) != nil {
			return ""
		}
		for _, e := range j.Extensions {
			if reason := e.targetUnavailableReason(machineTarget(m)); reason != "" {
				reasons = append(reasons, extensionKey(e)+": "+reason)
				continue
			}
			for _, r := range m.EnvironmentReports {
				if r.Key == extensionPreparationKey(e, m) {
					if r.State == "failed" || r.State == "uploading" {
						reasons = append(reasons, extensionKey(e)+": environment build failed: "+r.Error)
					}
					if r.State == "building" {
						reasons = append(reasons, extensionKey(e)+": preparing environment")
					}
				}
			}
			for _, r := range m.ExtensionReports {
				if r.Digest == e.Digest && r.Work == j.Spec.workType() && r.Reason != "" {
					reasons = append(reasons, extensionKey(e)+": "+r.Reason)
				}
			}
		}
	}
	slices.Sort(reasons)
	reasons = slices.Compact(reasons)
	message := "waiting for a qualified extension for " + j.Spec.workType()
	if len(reasons) > 0 {
		message += " (" + strings.Join(reasons, "; ") + ")"
	}
	return message
}
func compareExtensionOutput(actual, expected []byte, b ExtensionBaseline) error {
	if b.Measure == "exact" {
		if !bytes.Equal(actual, expected) {
			return errors.New("output differs from native baseline")
		}
		return nil
	}
	var a, w []float64
	if json.Unmarshal(actual, &a) != nil || json.Unmarshal(expected, &w) != nil || len(w) == 0 || len(a) != len(w) {
		return errors.New("numeric outputs must be matching nonempty JSON arrays")
	}
	for i, v := range a {
		if math.IsNaN(v) || math.IsInf(v, 0) || math.IsNaN(w[i]) || math.IsInf(w[i], 0) || math.Abs(v-w[i]) > b.Absolute+b.Relative*math.Abs(w[i]) {
			return errors.New("output exceeds declared native variation")
		}
	}
	return nil
}

func frozenExtensionConflict(key, old, incoming string) error {
	return &HTTPError{Status: 409, Code: "extension_version_conflict", Message: fmt.Sprintf("%s is frozen with digest %s; incoming digest %s conflicts; bump the version", key, old, incoming)}
}
