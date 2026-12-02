package myce

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
)

// An adapter entry with per-backend variants is the one way to plug native
// software in (MY-22, MY-69). The job carries its variants and its source as
// job files; the queue runs the variant whose exact target matches a machine.
// Production on a machine kind follows the project's parity approvals for the
// job's work identity (MY-19, MY-51); there is no per-host qualification.

var workName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// Workers that lower variants, stage their source and run their setup.
const entryVariantsCapability = "entry_variants_v1"

const variantWorkerPending = "assigned worker cannot run entry variants; waiting for an upgraded worker"

// variantsSupported reports whether worker m can run job j's shape.
func variantsSupported(j *Job, m *Machine) bool {
	return !j.Spec.hasVariants() || m != nil && contains(m.Capabilities, entryVariantsCapability)
}

// releaseOldWorkerAttempt releases an unstarted variant attempt held by a
// previous-release worker without a retry charge, so the job waits for an
// upgraded worker. Every path that hands an attempt to a worker (assignment
// replay, attempt reports, launch) calls it; started attempts stay put.
// Delete with extension_legacy.go.
func (q *Queue) releaseOldWorkerAttempt(j *Job, m *Machine) bool {
	if j.StartedAt != nil || j.State != "running" || j.ReleaseConfirmed || variantsSupported(j, m) {
		return false
	}
	// upgrade_drain: a planned, uncharged stop the previous release also knows,
	// so a queue-only rollback before the release settles charges nothing.
	q.moveAttempt(j, moveOrder{cause: causeUpgrade, why: variantWorkerPending})
	if j.Spec.StartBy != nil && !absoluteStartBy(j) && j.StartWindow > 0 {
		// The revoked offer was not a failed start; the requeue gets a full
		// relative window. A caller's absolute start_by still binds.
		deadline := q.clock.Now().Add(j.StartWindow)
		j.Spec.StartBy = &deadline
		j.StartCapacityBudget = nil
	}
	return true
}

// variantsHostSupported reports whether any worker on host can run j's shape.
// Upgrading a host that cannot is what unblocks j, so a fleet drain never waits
// for it there.
func (q *Queue) variantsHostSupported(j *Job, host string) bool {
	if !j.Spec.hasVariants() {
		return true
	}
	for _, m := range q.s.Machines {
		if hostID(m) == host && !m.Gone && variantsSupported(j, m) {
			return true
		}
	}
	return false
}

// ExecutionTarget is an exact variant target, or a job target that may omit
// arch/platform to declare portable requirements. Platform is the accelerator
// backend (or cpu), not an OS package set.
type ExecutionTarget struct {
	OS       string `json:"os" yaml:"os"`
	Arch     string `json:"arch" yaml:"arch"`
	Platform string `json:"platform" yaml:"platform"`
}

func (t ExecutionTarget) matches(actual ExecutionTarget) bool {
	return t.OS == actual.OS && (t.Arch == "" || t.Arch == actual.Arch) && (t.Platform == "" || t.Platform == actual.Platform)
}

// Variant is one backend's complete recipe. Setup runs once per machine and
// source before the first command, with {cache} as its persistent directory.
type Variant struct {
	Reference    *WorkReference               `json:"reference,omitempty" yaml:"reference,omitempty"`
	Target       ExecutionTarget              `json:"target" yaml:"target"`
	Environments map[string]EnvironmentRecipe `json:"environments,omitempty" yaml:"environments,omitempty"`
	Needs        ResourceNeeds                `json:"needs" yaml:"needs"`
	Execution    ExecutionSpec                `json:"execution" yaml:"execution"`
	Setup        []string                     `json:"setup,omitempty" yaml:"setup,omitempty"`
}

func (s Spec) hasVariants() bool { return len(s.Variants) > 0 }

// workType is the job's parity and learning identity. The extension: prefix
// keeps existing production approvals valid (MY-51); entries name their work.
func (s Spec) workType() string {
	if s.Work == "" {
		return ""
	}
	return "extension:" + s.Work
}

func (s Spec) variant(t ExecutionTarget) *Variant {
	for i := range s.Variants {
		if s.Variants[i].Target == t {
			return &s.Variants[i]
		}
	}
	return nil
}

func (s Spec) variantPlatforms() []string {
	out := []string{}
	for _, v := range s.Variants {
		out = append(out, v.Target.Platform)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func machineTarget(m *Machine) ExecutionTarget {
	t := ExecutionTarget{Platform: m.GPU}
	if m.CapabilityProfile != nil {
		t.OS = m.CapabilityProfile.OS
		t.Arch = m.CapabilityProfile.Arch
	}
	return t
}

// jobVariant is the variant a job runs on view m: the one matching its exact
// target, and for a started attempt only the variant it was assigned.
func jobVariant(j *Job, m *Machine) *Variant {
	if !j.Spec.hasVariants() {
		return nil
	}
	if len(m.groupMembers) > 0 {
		var out *Variant
		for _, card := range m.groupMembers {
			v := jobVariant(j, card)
			if v == nil || out != nil && v.Target != out.Target {
				return nil
			}
			out = v
		}
		return out
	}
	t := machineTarget(m)
	if (j.State == "running" || j.State == "stopping") && j.Variant != nil && *j.Variant != t {
		return nil
	}
	if !variantBackendAllowed(j, m.GPU) {
		return nil
	}
	return j.Spec.variant(t)
}

func variantCanRun(j *Job, m *Machine) bool {
	return !j.Spec.hasVariants() || jobVariant(j, m) != nil
}

func (s Spec) variantRecipes(v *Variant) []EnvironmentRecipe {
	if v == nil {
		return nil
	}
	names := make([]string, 0, len(v.Environments))
	for n := range v.Environments {
		names = append(names, n)
	}
	slices.Sort(names)
	out := make([]EnvironmentRecipe, 0, len(names))
	for _, n := range names {
		out = append(out, v.Environments[n])
	}
	return out
}

func variantMainRecipe(v *Variant) (EnvironmentRecipe, bool) {
	if v == nil {
		return EnvironmentRecipe{}, false
	}
	r, ok := v.Environments[v.Execution.Main.Environment]
	return r, ok
}

// variantDigest identifies the frozen recipe and source for learned memory.
func variantDigest(s Spec) string {
	if s.VariantDigest != "" {
		return s.VariantDigest
	}
	return identityHash(struct {
		Work     string
		Variants []Variant
		Source   FileRef
	}{s.Work, s.Variants, s.Files[".myce-source.tar"]})
}

// setupKey names one setup's persistent cache on a machine. The worker runs
// setup once per key under the environment cache's build lock.
func setupKey(s Spec, v *Variant, m *Machine) string {
	keys := map[string]string{}
	for n, r := range v.Environments {
		keys[n] = r.Key
	}
	return identityHash(struct {
		Digest      string
		Target      ExecutionTarget
		Setup       []string
		Recipes     map[string]string
		Fingerprint string
	}{variantDigest(s), v.Target, v.Setup, keys, m.ExtensionFingerprint})
}

// variantEnvironmentIdentity names the variant's environment recipes, for
// learned work observations.
func variantEnvironmentIdentity(v *Variant) string {
	keys := map[string]string{}
	if v != nil {
		for n, r := range v.Environments {
			keys[n] = r.Key
		}
	}
	return identityHash(keys)
}

func identityHash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// validateVariants checks the authored recipes; snapshotVariantEnvironments
// then binds each environment to its target and computes its cache key.
func validateVariants(s Spec) error {
	if !workName.MatchString(s.Work) {
		return errors.New("variant jobs name their work: a lowercase name of at most 64 characters")
	}
	if s.Execution != nil || len(s.Run.Command) > 0 || len(s.Run.Env) > 0 || len(s.Run.Sidecars) > 0 || s.Run.Workdir != "" || s.Environment.Key() != "" || len(s.Targets) > 0 {
		return errors.New("variants are complete recipes; run, execution, environment and targets belong inside each variant")
	}
	seen := map[ExecutionTarget]bool{}
	for _, v := range s.Variants {
		t := v.Target
		if t.OS == "" || t.Arch == "" || !workName.MatchString(t.OS) || !workName.MatchString(t.Arch) || !validGPU(t.Platform) || seen[t] {
			return errors.New("variants require unique complete OS/arch/platform targets")
		}
		seen[t] = true
		resources := Spec{Needs: v.Needs}
		if err := validateTools(resources); err != nil {
			return err
		}
		resources.Needs.Platform = Platform{Required: []string{t.Platform}}
		if err := normalizeResources(&resources); err != nil {
			return err
		}
		if v.Needs.CPUCores < 0 || v.Needs.Model != "" || !validMemoryValue(v.Needs.MemoryGB) || !validMemoryValue(v.Needs.HostMemoryGB) || v.Needs.Platform.Any || len(v.Needs.Platform.Required)+len(v.Needs.Platform.Preferred) > 0 {
			return errors.New("variant needs require finite nonnegative CPU/GPU/RAM figures; target owns platform")
		}
		if err := v.Execution.validate(); err != nil {
			return err
		}
		if len(v.Execution.Main.Command) == 0 || v.Execution.Main.Command[0] == "" {
			return errors.New("variant execution.main requires application argv")
		}
		if v.Reference != nil && !v.Reference.valid() {
			return errors.New("variant reference requires input_shape, unit and positive units")
		}
		for name := range v.Environments {
			if !workName.MatchString(name) {
				return errors.New("invalid environment reference name")
			}
		}
		refs := []string{v.Execution.Main.Environment}
		for _, m := range v.Execution.Sidecars {
			refs = append(refs, m.Environment)
		}
		for _, ref := range refs {
			if _, ok := v.Environments[ref]; ref != "" && !ok {
				return fmt.Errorf("unknown member environment %q", ref)
			}
		}
	}
	return nil
}

// snapshotVariantEnvironments binds each authored environment to its exact
// target and computes its cache key from the lock bytes the submitter sent.
// Recipes already frozen (translated registrations) keep their keys, so
// machines reuse the environments they prepared.
func snapshotVariantEnvironments(s *Spec) error {
	for i := range s.Variants {
		v := &s.Variants[i]
		recipes := map[string]EnvironmentRecipe{}
		for name, r := range v.Environments {
			if r.FilesRef != nil && r.Key != "" {
				recipes[name] = r
				continue
			}
			if r.Backend == "" {
				r.Backend = "uv"
			}
			if r.Backend != "uv" && r.Backend != "pixi" {
				return errors.New("unsupported environment backend")
			}
			if !safeRelative(r.LockFile) || r.Binary != "" {
				return errors.New("environment requires a lock_file in the entry source")
			}
			want := []string{"requirements.txt"}
			if r.Backend == "pixi" {
				if path.Base(r.LockFile) != "pixi.lock" {
					return errors.New("pixi requires pixi.toml beside pixi.lock")
				}
				want = []string{"pixi.toml", "pixi.lock"}
			} else {
				if r.Python == "" {
					return errors.New("uv requires python version")
				}
				switch path.Base(r.LockFile) {
				case "uv.lock", "pyproject.toml":
					want = []string{"uv.lock", "pyproject.toml"}
				case "requirements.txt":
				default:
					return errors.New("unsupported uv lock file")
				}
			}
			for _, file := range want {
				if _, ok := r.Files[file]; !ok && !(r.Backend == "pixi" && r.Files["extension/"+path.Join(path.Dir(r.LockFile), file)] != nil) {
					return fmt.Errorf("environment %s: missing %s", name, file)
				}
			}
			for file := range r.Files {
				if !safeRelative(file) {
					return errors.New("invalid environment input name")
				}
			}
			target := v.Target
			r.Target, r.Platform, r.Key, r.InputDigest = &target, target.Platform, "", ""
			for file := range r.Files {
				if strings.HasPrefix(file, "extension/") {
					// The recipe carries the source's relative layout (pixi, build hooks).
					r.InputDigest = s.Files[".myce-source.tar"].SHA256
				}
			}
			identity := r
			identity.LockFile, identity.Manifest, identity.InputDigest = "", "", ""
			r.Key = identityHash(identity)
			recipes[name] = r
		}
		v.Environments = recipes
	}
	return nil
}

// variantCandidates are the copies of a queued variant job that can run on
// view m, carrying the variant's resource floor. Running jobs are themselves.
func variantCandidates(j *Job, m *Machine, piece bool) ([]*Job, string) {
	if m.GPU == "cpu" && j.State == "queued" && j.Spec.cpuFallback() {
		if c := cpuFallbackCandidate(j, m); c != nil {
			if piece {
				c.Spec.FanOut, c.FanOut = nil, nil
			}
			return []*Job{c}, ""
		}
		return nil, "platform"
	}
	if !j.Spec.hasVariants() || j.State == "running" || j.State == "stopping" || j.MemoryEnvelope != nil && j.MemoryEnvelope.Machine == m.ID && j.MemoryEnvelope.Device == m.Device {
		if piece {
			copy := *j
			copy.Spec.FanOut, copy.FanOut = nil, nil
			return []*Job{&copy}, ""
		}
		return []*Job{j}, ""
	}
	if !variantBackendAllowed(j, m.GPU) {
		return nil, "platform"
	}
	if !callerDeviceAllowed(j, m) {
		return nil, "device"
	}
	v := jobVariant(j, m)
	if v == nil {
		return nil, "variant"
	}
	if len(j.Spec.SharedInputs) > 0 {
		candidate := j.Spec
		if piece {
			candidate.FanOut = nil
		}
		if err := lowerVariant(&candidate, v); err != nil {
			return nil, "variant"
		}
	}
	copy := *j
	if piece {
		copy.Spec.FanOut, copy.FanOut = nil, nil
	}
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
		return nil, "device"
	}
	copy.Spec.Needs.Platform = Platform{Required: []string{m.GPU}}
	copy.Spec.Needs.MemoryGB = max(copy.Spec.Needs.MemoryGB, j.Spec.SizeHint.MemoryGB)
	copy.Spec.Needs.HostMemoryGB = max(copy.Spec.Needs.HostMemoryGB, j.Spec.SizeHint.HostMemoryGB)
	// Retry reservations are floors on every backend and entry path.
	// Successful learned needs remain scoped to their target.
	if j.OOMRetries > 0 || len(j.Spec.Needs.Platform.Required) == 1 && j.Spec.Needs.Platform.Required[0] == m.GPU {
		copy.Spec.Needs.CPUCores = max(copy.Spec.Needs.CPUCores, j.Spec.Needs.CPUCores)
		copy.Spec.Needs.MemoryGB = max(copy.Spec.Needs.MemoryGB, j.Spec.Needs.MemoryGB)
		copy.Spec.Needs.HostMemoryGB = max(copy.Spec.Needs.HostMemoryGB, j.Spec.Needs.HostMemoryGB)
	}
	if normalizeResources(&copy.Spec) != nil {
		return nil, "variant"
	}
	return []*Job{&copy}, ""
}

func variantJobs(j *Job, m *Machine) []*Job {
	candidates, _ := variantCandidates(j, m, false)
	return candidates
}

// lowerVariant turns the selected variant into the job's runnable command.
func lowerVariant(s *Spec, v *Variant) error {
	if len(s.Run.Env) > 0 {
		return errors.New("variant jobs use the variant's execution env")
	}
	execution := v.Execution
	execution.Main.Environment = "" // Bound to its frozen recipe by the worker.
	s.Environment = Environment{Name: v.Execution.Main.Environment}
	s.Execution = &execution
	s.Run = RunSpec{} // A worker copy may already contain a staged workdir.
	return lowerExecution(s)
}

// normalizeVariantJob fills the job-level platform from its variants. Each
// placement candidate takes its resource floor from the variant it runs.
func normalizeVariantJob(s *Spec) {
	s.Needs.Platform = Platform{Required: s.variantPlatforms()}
}

func validateVariantJob(s Spec) error {
	if err := validateVariants(s); err != nil {
		return err
	}
	if s.Needs.CPUCores != 0 || s.Needs.MemoryGB != 0 || s.Needs.HostMemoryGB != 0 || s.Needs.Model != "" {
		return errors.New("variant jobs take hardware reservations from each variant; use size_hint")
	}
	if !validMemoryValue(s.SizeHint.MemoryGB) || !validMemoryValue(s.SizeHint.HostMemoryGB) {
		return errors.New("size hints must be finite and nonnegative")
	}
	names := []string{}
	for name := range s.Files {
		if name != ".myce-source.tar" {
			names = append(names, name)
		}
	}
	for name, p := range s.Inputs {
		if !safeRelative(name) || !safeRelative(p) {
			return errors.New("inputs require clean relative local names and shared paths")
		}
		names = append(names, name)
	}
	for name, p := range s.Outputs {
		if !safeRelative(name) || !safeRelative(p) {
			return errors.New("outputs require clean relative local names and shared prefixes")
		}
		names = append(names, name)
	}
	for i, a := range names {
		for k, b := range names {
			if i != k && (a == b || strings.HasPrefix(a, b+"/")) {
				return errors.New("job file names overlap")
			}
		}
	}
	return nil
}

// SafeRelative reports a clean relative path inside a job or source folder.
func SafeRelative(p string) bool { return safeRelative(p) }

func safeRelative(p string) bool {
	return p != "" && !strings.Contains(p, "\\") && !strings.Contains(p, ":") && !path.IsAbs(p) && path.Clean(p) == p && p != "." && p != ".." && !strings.HasPrefix(p, "../")
}
