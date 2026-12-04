package myce

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
)

// Extension variant targets are exact. Job targets require OS and may omit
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

type ExtensionVariant struct {
	Quality map[string]map[string]QualityMeasurement `json:"quality,omitempty" yaml:"quality,omitempty"`

	References   map[string]WorkReference     `json:"references,omitempty" yaml:"references,omitempty"`
	Target       ExecutionTarget              `json:"target" yaml:"target"`
	Environments map[string]EnvironmentRecipe `json:"environments,omitempty" yaml:"environments,omitempty"`
	Needs        ResourceNeeds                `json:"needs" yaml:"needs"`
	Execution    ExecutionSpec                `json:"execution" yaml:"execution"`
	Setup        []string                     `json:"setup,omitempty" yaml:"setup,omitempty"`
	Check        []string                     `json:"check,omitempty" yaml:"check,omitempty"`
	Baselines    map[string]ExtensionBaseline `json:"baselines,omitempty" yaml:"baselines,omitempty"`
}

func (e Extension) validateVariants() error {
	if !extensionName.MatchString(e.Name) || !extensionName.MatchString(e.Version) || e.Purpose == "" {
		return errors.New("extension requires name, version and purpose")
	}
	if len(e.Run) > 0 || len(e.Platforms) > 0 || e.MemoryGB != 0 || e.HostMemoryGB != 0 || len(e.Setup) > 0 || len(e.Check) > 0 || len(e.Baselines) > 0 || len(e.PlatformBaselines) > 0 {
		return errors.New("variants are complete recipes; do not mix legacy execution fields with variants")
	}
	for _, n := range append(slices.Clone(e.Kinds), e.ProgramTypes...) {
		if !extensionName.MatchString(n) {
			return errors.New("invalid extension work type")
		}
	}
	seen := map[ExecutionTarget]bool{}
	for _, v := range e.Variants {
		if err := e.validateQuality(v.Quality); err != nil {
			return err
		}
		t := v.Target
		if t.OS == "" || t.Arch == "" || !extensionName.MatchString(t.OS) || !extensionName.MatchString(t.Arch) || !validGPU(t.Platform) || seen[t] {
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
		if v.Needs.CPUCores < 0 || !validMemoryValue(v.Needs.MemoryGB) || !validMemoryValue(v.Needs.HostMemoryGB) || v.Needs.Platform.Any || len(v.Needs.Platform.Required)+len(v.Needs.Platform.Preferred) > 0 {
			return errors.New("variant needs require finite nonnegative CPU/GPU/RAM figures; target owns platform")
		}
		if err := v.Execution.validate(); err != nil {
			return err
		}
		for name := range v.Environments {
			if !extensionName.MatchString(name) {
				return errors.New("invalid environment reference name")
			}
		}
		refs := []string{v.Execution.Main.Environment}
		for _, m := range v.Execution.Sidecars {
			refs = append(refs, m.Environment)
		}
		for _, ref := range refs {
			if ref != "" {
				if _, ok := v.Environments[ref]; !ok {
					return fmt.Errorf("unknown member environment %q", ref)
				}
			}
		}
		view := e
		view.Check = v.Check
		if err := view.validateBaselines(v.Baselines); err != nil {
			return err
		}
		for work, ref := range v.References {
			if _, ok := v.Baselines[work]; !ok || !ref.valid() {
				return errors.New("reference requires a native baseline, input_shape, unit and positive units")
			}
		}
	}
	return nil
}

// Snapshot bundled lock inputs through the existing recipe/cache contract. No
// filesystem reads, dependency solving or installs happen at registration.
func (e *Extension) snapshotVariantEnvironments() error {
	for i := range e.Variants {
		v := &e.Variants[i]
		for name, r := range v.Environments {
			if r.Backend == "" {
				r.Backend = "uv"
			}
			if !knownEnvironmentBackend(r.Backend) {
				return errors.New("unsupported environment backend")
			}
			if !safeRelative(r.LockFile) || r.Binary != "" {
				return errors.New("environment requires a bundled lock_file")
			}
			dir := path.Dir(r.LockFile)
			if r.Backend == "pixi" && r.Manifest != "" && r.Manifest != path.Join(dir, "pixi.toml") {
				return errors.New("pixi requires pixi.toml beside pixi.lock")
			}
			if r.Backend == "uv" && r.Python == "" {
				return errors.New("uv requires python version")
			}
			_, filenames, err := EnvironmentLockInputs(r.Backend, r.LockFile)
			if err != nil {
				return fmt.Errorf("environment %s: %w", name, err)
			}
			r.Files = map[string][]byte{}
			for _, file := range filenames {
				b, ok := e.Files[path.Join(dir, file)]
				if !ok {
					return fmt.Errorf("environment %s: missing bundled %s", name, file)
				}
				if r.Backend != "pixi" {
					r.Files[file] = slices.Clone(b)
				}
			}
			if r.Backend == "npm" {
				layer := map[string][]byte{}
				for _, file := range npmNodeLayer {
					if b, ok := e.Files[path.Join(dir, file)]; ok {
						layer[file] = b
					}
				}
				if _, err := uploadedNPMNodeLayer(r.Files, layer); err != nil {
					return fmt.Errorf("environment %s: %w", name, err)
				}
				if err := checkNPMLock(r.Files); err != nil {
					return fmt.Errorf("environment %s: %w", name, err)
				}
			}
			// Pixi activation and build hooks can reference any bundled file.
			if r.Backend == "pixi" || len(r.Files["pixi.lock"]) > 0 || len(r.Build) > 0 {
				for file, b := range e.Files {
					r.Files["extension/"+file] = slices.Clone(b)
				}
			}
			r.InputDigest = e.Digest
			target := v.Target
			r.Target = &target
			r.Platform = target.Platform
			r.Key = ""
			// Qualification remains extension-specific; package prefixes depend only on
			// the snapshotted installer/build inputs and exact target/toolchain.
			identity := r
			identity.InputDigest = ""
			identity.LockFile = ""
			identity.Manifest = ""
			b, err := json.Marshal(identity)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(b)
			r.Key = hex.EncodeToString(sum[:])
			v.Environments[name] = r
		}
	}
	return nil
}

func validateExtensionSelector(s Spec) error {
	if s.Extension != "" {
		name, version, has := strings.Cut(s.Extension, "@")
		if !extensionName.MatchString(name) || has && !extensionName.MatchString(version) {
			return errors.New("extension must be name or name@version")
		}
	}
	if s.ExtensionDigest != "" {
		b, err := hex.DecodeString(s.ExtensionDigest)
		if err != nil || len(b) != sha256.Size || strings.ToLower(s.ExtensionDigest) != s.ExtensionDigest {
			return errors.New("extension_digest must be a lowercase SHA-256")
		}
	}
	return nil
}

func (q *Queue) resolveExplicitExtension(s *Spec) ([]Extension, error) {
	var matches []Extension
	for key, e := range q.s.Extensions {
		name, _, versioned := strings.Cut(s.Extension, "@")
		if s.Extension != "" && (versioned && key != s.Extension || !versioned && e.Name != name) || s.ExtensionDigest != "" && e.Digest != s.ExtensionDigest {
			continue
		}
		if (s.Kind != "" || s.Program != nil) && !e.handles(*s) {
			continue
		}
		matches = append(matches, e)
	}
	if len(matches) != 1 {
		return nil, errors.New("extension reference must resolve to one registered version; use name@version or extension_digest")
	}
	e := matches[0]
	if s.ExtensionCheck == nil && len(s.Outputs) == 0 && len(e.Outputs) > 0 {
		s.Outputs = map[string]string{}
		for _, name := range e.Outputs {
			s.Outputs[name] = "results"
		}
	}
	if err := validateExtensionJob(Spec{Files: s.Files, Inputs: s.Inputs, Outputs: s.Outputs}); err != nil {
		return nil, err
	}
	if s.ExtensionCheck != nil && !slices.Contains(extensionWorks(e), s.ExtensionCheck.Work) {
		return nil, errors.New("check requires a declared work type")
	}
	if len(e.Variants) > 0 && len(s.Run.Env) > 0 {
		return nil, errors.New("variant jobs use extension-owned execution env")
	}
	s.Extension = extensionKey(e)
	s.ExtensionDigest = e.Digest
	if s.Class == "" && s.Priority == "" {
		s.Class = e.DefaultClass
	}
	s.Needs.MemoryGB = max(e.MemoryGB, s.SizeHint.MemoryGB)
	s.Needs.HostMemoryGB = max(e.HostMemoryGB, s.SizeHint.HostMemoryGB)
	s.Needs.Platform = Platform{Required: e.platforms()}
	return matches, nil
}

func machineTarget(m *Machine) ExecutionTarget {
	t := ExecutionTarget{Platform: m.GPU}
	if m.CapabilityProfile != nil {
		t.OS = m.CapabilityProfile.OS
		t.Arch = m.CapabilityProfile.Arch
	}
	return t
}
func (e Extension) variant(t ExecutionTarget) *ExtensionVariant {
	for i := range e.Variants {
		if e.Variants[i].Target == t {
			return &e.Variants[i]
		}
	}
	return nil
}

// r6.74 decodes the entire registration during preparation, so even a
// non-npm target in a bundle containing npm needs a worker that can read it.
const entryNPMLockCapability = "entry_npm_lock_v1"

func (e Extension) workerReadsBundle(m *Machine) bool {
	if slices.Contains(m.Capabilities, entryNPMLockCapability) {
		return true
	}
	for _, variant := range e.Variants {
		for _, recipe := range variant.Environments {
			if recipe.Backend == "npm" {
				return false
			}
		}
	}
	return true
}

func (e Extension) matchesTarget(m *Machine) bool {
	return e.workerReadsBundle(m) && (len(e.Variants) == 0 || e.variant(machineTarget(m)) != nil)
}
func (e Extension) targetUnavailableReason(t ExecutionTarget) string {
	if len(e.Variants) == 0 {
		return ""
	}
	v := e.variant(t)
	if v == nil {
		return fmt.Sprintf("no variant matches this host's OS/arch/backend: missing target %s/%s/%s", t.OS, t.Arch, t.Platform)
	}
	return ""
}
func (e Extension) forMachine(m *Machine) (Extension, bool) {
	if len(e.Variants) == 0 {
		return e, true
	}
	// Match the same execution targets and member-cap semantics as plain jobs.
	if e.targetUnavailableReason(machineTarget(m)) != "" {
		return e, false
	}
	v := e.variant(machineTarget(m))
	e.Run = slices.Clone(v.Execution.Main.Command)
	e.Setup = v.Setup
	e.Check = v.Check
	e.Baselines = v.Baselines
	e.PlatformBaselines = nil
	return e, true
}
func (e Extension) lower(s *Spec, m *Machine) error {
	s.Isolation, s.Reason = e.Isolation, e.Reason
	if reason := e.unsandboxedReason(); reason != "" {
		s.Isolation, s.Reason = "unsandboxed", reason
	}
	legacyEnv := s.Run.Env
	if len(e.Variants) == 0 {
		s.Execution = &ExecutionSpec{Main: ExecutionMember{Command: slices.Clone(e.Run)}}
		if check := s.ExtensionCheck; check != nil {
			s.Execution.Main.Command = slices.Clone(e.Check)
			if len(s.Execution.Main.Command) == 0 {
				return errors.New("legacy extension check command required")
			}
			s.Execution.Main.Workdir = "{extension}"
		}
	} else {
		if len(legacyEnv) > 0 {
			return errors.New("variant jobs use extension-owned execution env")
		}
		v := e.variant(machineTarget(m))
		if v == nil {
			return errors.New("no extension variant for worker target")
		}
		execution := v.Execution
		if check := s.ExtensionCheck; check != nil {
			if len(v.Check) > 0 {
				execution.Main.Command = slices.Clone(v.Check)
				execution.Main.Workdir = "{extension}"
			} else if execution.Main.Workdir == "" {
				execution.Main.Workdir = check.Directory
			}
		}
		execution.Main.Environment = "" // Bound to its immutable recipe below.
		s.Environment = Environment{Name: v.Execution.Main.Environment}
		s.Execution = &execution
	}
	s.Run = RunSpec{} // A worker copy may already contain a staged workdir.
	if err := lowerExecution(s); err != nil {
		return err
	}
	if len(e.Variants) == 0 {
		// Legacy caller configuration is not authored member env. Keep the
		// existing worker's authoritative identity/device/usage overrides.
		s.Run.Env = maps.Clone(legacyEnv)
	}
	return nil
}
func extensionRecipe(e Extension, m *Machine) (EnvironmentRecipe, bool) {
	v := e.variant(machineTarget(m))
	if v == nil {
		return EnvironmentRecipe{}, false
	}
	r, ok := v.Environments[v.Execution.Main.Environment]
	return r, ok
}

func (e Extension) platforms() []string {
	if len(e.Variants) == 0 {
		return slices.Clone(e.Platforms)
	}
	out := []string{}
	for _, v := range e.Variants {
		out = append(out, v.Target.Platform)
	}
	slices.Sort(out)
	return slices.Compact(out)
}
