package env

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// Accelerator platforms in tie order; "any" means any of these. fake is CPU
// code on simulated device inventory (laptop tests).
var accelerators = []string{"cuda", "xpu", "metal", "fake"}

func invalid(code, msg string) error {
	return &contract.APIError{Status: 400, Code: code, Message: msg}
}

func gb(v float64) uint64 { return uint64(v * (1 << 30)) }

// Variants compiles a spec (and its registered extension) into every way it
// can run: one variant per exact target and platform, with the environment,
// needs and checks that go with it. Hard facts only; which variant runs
// where is the planner's cost. A contract.VariantCompiler.
func Variants(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) {
	if err := s.ValidateTranslation(); err != nil {
		return nil, err
	}
	gpuErr := validateGPU(s.Needs.GPU)
	if s.Extension != "" || s.ExtensionDigest != "" || e != nil {
		vars, err := extensionVariants(s, e)
		return vars, contract.ValidationErrors(gpuErr, err)
	}
	findings := []error{gpuErr}
	n := s.Needs
	if n.Memory != "" && n.Memory != "auto" {
		findings = append(findings, invalid("job_memory_invalid", "needs.memory must be auto or omitted"))
	}
	if n.CPUCores < 0 || n.MinCPUCores < 0 || !finite(n.MemoryGB) || !finite(n.HostMemoryGB) || !finite(n.MinHostMemoryGB) || !finite(n.MinDeviceMemoryGB) {
		findings = append(findings, invalid("job_capacity_invalid", "needs figures must be finite and nonnegative"))
	}
	platforms, cpuOnly := platformsOf(n)
	for _, p := range slices.Sorted(maps.Keys(s.Run.PlatformTools)) {
		if p != "cpu" && !slices.Contains(accelerators, p) {
			findings = append(findings, invalid("job_platform_invalid", "run.platform_tools names an unknown platform"))
		}
		for _, tool := range s.Run.PlatformTools[p] {
			if strings.TrimSpace(tool) == "" {
				findings = append(findings, invalid("job_platform_invalid", "each required tool in run.platform_tools must have a name"))
			}
		}
	}
	if cpuOnly && n.RequiresDevice(false) {
		findings = append(findings, invalid("job_platform_invalid", "CPU work cannot select a GPU or require device memory"))
	}
	fallback := s.AllowCPUFallback && !cpuOnly && !slices.Contains(platforms, "cpu")
	if fallback && n.RequiresDevice(true) {
		findings = append(findings, invalid("job_placement_invalid", "advanced.allow_cpu_fallback cannot accompany a hard device memory minimum or a device pin"))
	}
	if fallback {
		platforms = append(platforms, "cpu")
	}
	if ps := s.Environment.Platforms; len(ps) > 0 {
		platforms = slices.DeleteFunc(platforms, func(p string) bool { return !slices.Contains(ps, p) })
	}
	var recipe *contract.EnvironmentRecipe
	if s.Environment.Name != "" || s.Execution != nil && s.Execution.Main.Environment != "" {
		findings = append(findings, invalid("job_environment_invalid", "named environments are retired; declare environment.lock_file"))
	}
	if e := s.Environment; e.LockFile != "" {
		r := contract.EnvironmentRecipe{Backend: e.Backend, LockFile: e.LockFile, Python: e.Python, Files: e.Files}
		findings = append(findings, LockFindings(r)...)
		r.PublicPackages = s.WorkerData == contract.WorkerDataEphemeral && publicPythonRecipe(r)
		r.NodeLayerTargets = npmNodeLayerTargets(r)
		r.Key = RecipeKey(r)
		selectImage(&r, s)
		if r.LockedWheels() {
			refs, err := ProjectWheelFiles(r.LockFile, r.Files)
			findings = append(findings, err, wheelRecipeFindings(r))
			if len(refs) > 0 {
				r.WheelProject = s.Project
			}
			r.Key = publicRecipeKey(r)
		}
		recipe = &r
	}
	targets := targetsFor(s.Targets, platforms)
	if s.Needs.Translate != "" {
		if !usesTorch(recipe) {
			return nil, invalid("job_translation_invalid", "CUDA translation requires a Mac-compatible PyTorch lock")
		}
		for _, t := range targets {
			if t.OS != "" && t.OS != "darwin" || t.Arch != "" && t.Arch != "arm64" {
				return nil, invalid("job_translation_invalid", "CUDA translation requires Apple silicon and Metal")
			}
		}
		if len(targets) != 0 {
			targets = []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64", Platform: "metal"}}
		}
	}
	var out []contract.Variant
	var nodeTargetOK bool
	for _, t := range targets {
		v := contract.Variant{Target: t, Exclusive: s.ExclusiveDevice, CPUCores: max(1, n.CPUCores), MinCPUCores: n.MinCPUCores,
			MinHostBytes: gb(n.MinHostMemoryGB), FirstRunHost: gb(max(n.HostMemoryGB, s.SizeHint.HostMemoryGB)), Network: n.Network,
			Isolation: s.Isolation, Tools: n.Tools, Sidecars: len(s.Run.Sidecars) != 0 || s.Execution != nil && len(s.Execution.Sidecars) != 0}
		if s.Needs.Translate != "" {
			v.Form = &contract.Form{Kind: contract.FormCUDAOnMetal, From: "cuda"}
		}
		if tools := s.Run.PlatformTools[t.Platform]; len(tools) > 0 {
			v.Tools = slices.Clone(v.Tools)
			for _, tool := range tools {
				if !slices.Contains(v.Tools, tool) {
					v.Tools = append(v.Tools, tool)
				}
			}
		}
		v.CompareTools = len(s.Reference) != 0 && len(v.Tools) != 0
		if s.Disk != nil {
			v.MinScratch = s.Disk.MinScratchBytes
		}
		if t.Platform == "cpu" {
			v.PlatformConflict = n.RequiresDevice(s.AllowCPUFallback)
			// CPU work's memory_gb is RAM; fallback work brings its device size to RAM.
			v.FirstRunHost = max(v.FirstRunHost, gb(max(n.MemoryGB, s.SizeHint.MemoryGB)))
			v.CPUFallback = !cpuOnly
		} else {
			v.Cards, v.MinDeviceBytes, v.FirstRunDevice = 1, gb(n.MinDeviceMemoryGB), gb(max(n.MemoryGB, s.SizeHint.MemoryGB))
		}
		v.Shardable = v.Cards > 0 && n.GPU != nil && n.GPU.Shardable
		if recipe != nil {
			r := *recipe
			r.Platform = t.Platform
			v.Environment = &r
			addBuildTools(&v, r)
		}
		// Preserve variant indexes for grants persisted before node-layer
		// coverage was checked. Placement rules out incompatible routes.
		nodeTargetOK = nodeTargetOK || v.AllowsNodeTarget(t)
		out = append(out, v)
	}
	if !nodeTargetOK {
		findings = append(findings, invalid("job_platform_invalid", "needs.platform, targets and the locked environment leave no way to run this job"))
	}
	if err := contract.ValidationErrors(findings...); err != nil {
		return nil, err
	}
	if s.Needs.Translate != "" {
		return out, nil
	}
	return append(out, gpuForms(s, nil, out)...), nil
}

// gpuForms are the ways to run a job on GPUs its author never wrote for: the
// same program in environments rebuilt for that GPU, behind the layer in
// package anygpu. They follow the authored variants, whose indexes persist.
// Production runs only where its author put it. A pipeline's stages run as
// written: the results of its items could not say which form made them.
func gpuForms(s contract.Spec, x *contract.Extension, authored []contract.Variant) []contract.Variant {
	if s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 || s.Trial != nil || s.VerifiedOnly || len(s.Reference) > 0 || s.OnlyPlatform || len(s.ExtensionCheck) > 0 || s.EffectiveClass() == "production" || s.AuthoringOrigin == "pipeline_replica" {
		return nil // an exact card or GPU maker, or an exact comparison
	}
	// A program written for several is rebuilt from the way that covers most:
	// the layer knows more of NVIDIA's and Intel's calls than Apple has.
	var from *contract.Variant
	for i, v := range authored {
		if v.PlatformConflict || from != nil && from.Target.Platform != "metal" {
			continue
		}
		if p := v.Target.Platform; p == "cuda" || p == "xpu" || p == "metal" && from == nil {
			from = &authored[i]
		}
	}
	if from == nil || from.Environment == nil {
		return nil
	}
	recipes := append([]contract.EnvironmentRecipe{*from.Environment}, from.SidecarEnvironments...)
	if slices.ContainsFunc(recipes, func(r contract.EnvironmentRecipe) bool { return !usesTorch(&r) || r.LockedWheels() }) {
		return nil
	}
	if x == nil {
		if from.Sidecars {
			return nil
		}
	} else if ev, ok := writtenFor(x, from.Target.Platform); !ok || len(ev.Check) == 0 || len(ev.Setup) > 0 {
		return nil // its own check is what decides whether a form of it may run
	}
	var out []contract.Variant
	for _, t := range []contract.ExecutionTarget{{OS: "linux", Platform: "cuda"}, {OS: "linux", Arch: "amd64", Platform: "xpu"}, {OS: "darwin", Arch: "arm64", Platform: "metal"}} {
		has := func(o contract.ExecutionTarget) bool { return o.Platform == t.Platform }
		if slices.ContainsFunc(authored, func(v contract.Variant) bool { return has(v.Target) }) ||
			x != nil && slices.ContainsFunc(x.Variants, func(v contract.ExtensionVariant) bool { return has(v.Target) }) {
			continue
		}
		rebuilt := make([]contract.EnvironmentRecipe, len(recipes))
		for i, r := range recipes {
			r.Platform, r.Retarget, r.PublicPackages, r.ImageKey, r.UnhashedImage, r.StagingEstimate, r.WheelProject = t.Platform, true, false, "", false, 0, ""
			r.TargetStaging = nil
			r.Key = RecipeKey(r)
			rebuilt[i] = r
		}
		v := *from
		v.Target, v.Environment, v.SidecarEnvironments = t, &rebuilt[0], rebuilt[1:]
		v.Form = &contract.Form{Kind: contract.FormGPU, From: from.Target.Platform, Check: true}
		out = append(out, v)
	}
	return out
}

// LockFindings checks the authored recipe independent of a worker's package
// manager, local caches and network. Those can only be checked on the worker.
func LockFindings(r contract.EnvironmentRecipe) []error {
	if r.LockFile == "" {
		return nil
	}
	names, err := LockFiles(r.Backend, r.LockFile)
	if err != nil {
		return []error{invalid("job_environment_invalid", err.Error())}
	}
	var findings []error
	for _, name := range names {
		if len(r.Files[name]) == 0 {
			findings = append(findings, invalid("job_environment_invalid",
				fmt.Sprintf("environment lock %q is missing %q; submit it from the project", r.LockFile, name)))
		}
	}
	if (r.Backend == "" || r.Backend == "uv") && r.Python == "" {
		findings = append(findings, invalid("job_environment_invalid", fmt.Sprintf("environment lock %q requires a Python version", r.LockFile)))
	}
	if (r.Backend == "" || r.Backend == "uv") && localLockSource(r) {
		findings = append(findings, invalid("job_environment_invalid", "environment locks cannot refer to job or local filesystem paths"))
	}
	if r.Backend == "npm" {
		findings = append(findings, npmLockFindings(r)...)
	}
	return findings
}

func invalidRecipe(err error) error {
	var api *contract.APIError
	if !errors.As(err, &api) {
		return err
	}
	code := api.Code
	if code == "job_spec_invalid" {
		code = "job_environment_invalid"
	}
	cause := contract.Cause{Operation: "environment", Class: "job", Code: code, Reason: api.Message}
	if code == contract.BuildDiagnosticLockVersion {
		cause.DetailCode = code
	}
	return &contract.CauseError{Cause: cause, Err: err}
}

func validateGPU(gpu *contract.GPUSelection) error {
	if _, message := gpu.Invalid(); message != "" {
		return invalid("gpu_selector_invalid", message)
	}
	return nil
}

// platformsOf reads needs.platform: required in order; any or preferred as
// the preferred ones first, then every other accelerator; and the r6.77
// reading of a spec with no platform (cores or a bare size mean CPU, a GPU
// selector means any accelerator).
func platformsOf(n contract.ResourceNeeds) ([]string, bool) {
	p := n.Platform
	switch {
	case len(p.Required) > 0:
		return slices.Clone(p.Required), slices.Equal(p.Required, []string{"cpu"})
	case p.Any || len(p.Preferred) > 0 || n.RequiresDevice(false) || n.CPUCores == 0 && n.MinCPUCores == 0 && n.MemoryGB > 0:
		out := slices.Clone(p.Preferred)
		for _, a := range accelerators {
			if !slices.Contains(out, a) {
				out = append(out, a)
			}
		}
		return out, false
	}
	return []string{"cpu"}, true
}

// targetsFor crosses declared targets with platforms. No targets means any
// OS and architecture (empty fields); a target without a platform takes each.
func targetsFor(declared []contract.ExecutionTarget, platforms []string) []contract.ExecutionTarget {
	var out []contract.ExecutionTarget
	if len(declared) == 0 {
		declared = []contract.ExecutionTarget{{}}
	}
	for _, p := range platforms {
		for _, t := range declared {
			if t.Platform != "" && t.Platform != p {
				continue
			}
			if c := (contract.ExecutionTarget{OS: t.OS, Arch: t.Arch, Platform: p}); !slices.Contains(out, c) {
				out = append(out, c)
			}
		}
	}
	return out
}

// extensionVariants: an extension runs only as its declared variants, with
// no inheritance or fallback between them. A variant rebuilt for
// another GPU must still pass the extension's own check there.
func extensionVariants(s contract.Spec, e *contract.Extension) ([]contract.Variant, error) {
	if e == nil {
		return nil, invalid("extension_unknown", fmt.Sprintf("extension %q (%s) is not registered", s.Extension, s.ExtensionDigest))
	}
	if s.AllowCPUFallback {
		return nil, invalid("job_placement_invalid", "advanced.allow_cpu_fallback applies to plain commands; extension work runs on CPU through a declared cpu variant")
	}
	isolation := e.Isolation
	if isolation == "" {
		isolation = "sandboxed" // extensions run sandboxed by default
	}
	declared := e.Variants
	if len(declared) == 0 { // a single-recipe extension: one variant per platform
		for _, p := range e.Platforms {
			declared = append(declared, contract.ExtensionVariant{Target: contract.ExecutionTarget{Platform: p},
				Needs: contract.ResourceNeeds{MemoryGB: e.MemoryGB, HostMemoryGB: e.HostMemoryGB}})
		}
	}
	var out []contract.Variant
	var findings []error
	var nodeTargetOK bool
	var allowed []string
	if p := s.Needs.Platform; p.Any || len(p.Required)+len(p.Preferred) > 0 {
		allowed, _ = platformsOf(s.Needs)
	}
	for _, ev := range declared {
		t := ev.Target
		if len(s.Targets) > 0 && !slices.ContainsFunc(s.Targets, func(d contract.ExecutionTarget) bool {
			return (d.OS == "" || d.OS == t.OS) && (d.Arch == "" || d.Arch == t.Arch) && (d.Platform == "" || d.Platform == t.Platform)
		}) {
			continue
		}
		n := ev.Needs
		if err := validateGPU(n.GPU); err != nil {
			findings = append(findings, err)
		}
		for _, name := range slices.Sorted(maps.Keys(ev.Environments)) {
			r := withExtensionFiles(ev.Environments[name], e)
			if r.LockedWheels() {
				refs, err := ProjectWheelFiles(r.LockFile, r.Files)
				findings = append(findings, err, wheelRecipeFindings(r))
				if len(refs) > 0 {
					findings = append(findings, invalid("job_environment_invalid", "extension wheel plans require HTTPS wheels in the frozen recipe"))
				}
			}
			findings = append(findings, LockFindings(r)...)
		}
		// The recipe owns its implementation and sharding capability.
		// A job may raise a hard minimum, never lower the recipe's.
		v := contract.Variant{Target: t, Exclusive: s.ExclusiveDevice, Extension: e.Digest, CPUCores: max(1, n.CPUCores),
			MinCPUCores: max(n.MinCPUCores, s.Needs.MinCPUCores), MinHostBytes: gb(max(n.MinHostMemoryGB, s.Needs.MinHostMemoryGB)),
			FirstRunHost: gb(n.HostMemoryGB), Network: n.Network, Isolation: isolation, Tools: n.Tools}
		if s.Disk != nil {
			v.MinScratch = s.Disk.MinScratchBytes
		}
		v.PlatformConflict = allowed != nil && !slices.Contains(allowed, t.Platform)
		if t.Platform == "cpu" {
			v.PlatformConflict = v.PlatformConflict || n.RequiresDevice(false) || s.Needs.RequiresDevice(false)
			v.FirstRunHost = max(v.FirstRunHost, gb(n.MemoryGB))
		} else {
			v.Cards, v.MinDeviceBytes, v.FirstRunDevice = 1, gb(max(n.MinDeviceMemoryGB, s.Needs.MinDeviceMemoryGB)), gb(n.MemoryGB)
		}
		v.Shardable = v.Cards > 0 && n.GPU != nil && n.GPU.Shardable
		if r, ok := ev.Environments[ev.Execution.Main.Environment]; ok {
			r = extensionRecipe(r, e, t.Platform)
			selectImage(&r, s)
			v.Environment = &r
			addBuildTools(&v, r)
		}
		seen := map[string]bool{ev.Execution.Main.Environment: true, "": true}
		for _, sc := range ev.Execution.Sidecars {
			if r, ok := ev.Environments[sc.Environment]; ok && !seen[sc.Environment] {
				r = extensionRecipe(r, e, t.Platform)
				selectImage(&r, s)
				v.SidecarEnvironments = append(v.SidecarEnvironments, r)
				addBuildTools(&v, r)
				seen[sc.Environment] = true
			}
		}
		nodeTargetOK = nodeTargetOK || v.AllowsNodeTarget(t)
		out = append(out, v)
	}
	if !nodeTargetOK {
		findings = append(findings, invalid("job_platform_invalid", "no variant of "+e.Name+"@"+e.Version+" matches the job's targets and the locked environment"))
	}
	if err := contract.ValidationErrors(findings...); err != nil {
		return nil, err
	}
	return append(out, gpuForms(s, e, out)...), nil
}

// addBuildTools names the programs a build takes from the machine. Workers
// keep checking their PATH for them. uv and Pixi are fetched when missing,
// and a Pixi layer brings its own Node.
func addBuildTools(v *contract.Variant, r contract.EnvironmentRecipe) {
	if !r.LockedNPM() || len(r.Files["pixi.lock"]) > 0 {
		return
	}
	v.Tools = slices.Clone(v.Tools) // the spec's own list
	for _, tool := range []string{"node", "npm"} {
		if !slices.Contains(v.Tools, tool) {
			v.Tools = append(v.Tools, tool)
		}
	}
}

func extensionRecipe(r contract.EnvironmentRecipe, x *contract.Extension, platform string) contract.EnvironmentRecipe {
	r = withExtensionFiles(r, x)
	r.Platform = platform
	r.NodeLayerTargets = npmNodeLayerTargets(r)
	// Registration hashes the entire build bundle. A read-only advice
	// request carries that key and only the locks. Rehash old keys when
	// the recipe has the bundle or needs the current npm cache format.
	if r.Key == "" || ambiguousBundledBinary(r) || r.LockedNPM() && !strings.HasPrefix(r.Key, npmCachePrefix) {
		r.Key = RecipeKey(r)
	}
	if r.LockedWheels() {
		r.Key = publicRecipeKey(r)
	}
	return r
}

var _ contract.VariantCompiler = Variants
