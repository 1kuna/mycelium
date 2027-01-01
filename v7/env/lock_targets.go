package env

import (
	"slices"

	"github.com/pelletier/go-toml/v2"

	"mycelium/v7/contract"
)

// FrozenLockTargets reads explicit platform coverage from a managed environment.
// Admission runs this once outside the queue lock and stores the result with
// the job so recompiling a queued job preserves the admission decision.
func FrozenLockTargets(s contract.Spec) []contract.ExecutionTarget {
	_, cpuOnly := platformsOf(s.Needs)
	if !cpuOnly || len(s.Targets) != 0 || s.WorkerData == contract.WorkerDataEphemeral ||
		s.Extension != "" || s.ExtensionDigest != "" {
		return nil
	}
	switch s.EffectiveClass() {
	case "production", "deadline", "interactive":
		return nil
	}
	e := s.Environment
	files, err := LockFiles(e.Backend, e.LockFile)
	if err != nil {
		return nil
	}
	switch {
	case slices.Contains(files, "uv.lock"):
		return uvLockTargets(e.Files["uv.lock"])
	case e.Backend == "pixi":
		coverage := PixiManifestCoverage(e.Files["pixi.toml"])
		if coverage.Complete {
			return coverage.Targets
		}
	}
	return nil
}

// ApplyLockTargets preserves variant indexes and environment cache identities.
func ApplyLockTargets(variants []contract.Variant, targets []contract.ExecutionTarget) {
	if len(targets) == 0 {
		return
	}
	for i, v := range variants {
		if v.Environment != nil {
			r := *v.Environment
			r.LockTargets = targets
			variants[i].Environment = &r
		}
	}
}

func previewVariants(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
	variants, err := Variants(s, x)
	if err == nil && x == nil {
		ApplyLockTargets(variants, FrozenLockTargets(s))
	}
	return variants, err
}

// PixiPlatformCoverage describes the native targets recognized in a manifest.
type PixiPlatformCoverage struct {
	Targets  []contract.ExecutionTarget
	Named    bool
	Complete bool // every listed platform was recognized
}

// PixiManifestCoverage reads a workspace's platform coverage from its manifest.
// A Pixi lock may omit platforms with no dependencies. Read the workspace's
// explicit platform list, including the native platform of a named entry.
func PixiManifestCoverage(data []byte) PixiPlatformCoverage {
	type workspace struct{ Platforms []any }
	var manifest struct{ Workspace, Project *workspace }
	if toml.Unmarshal(data, &manifest) != nil || (manifest.Workspace == nil) == (manifest.Project == nil) {
		return PixiPlatformCoverage{}
	}
	w := manifest.Workspace
	if w == nil {
		w = manifest.Project
	}
	coverage := PixiPlatformCoverage{Complete: true}
	for _, entry := range w.Platforms {
		name, _ := entry.(string)
		if named, ok := entry.(map[string]any); ok {
			coverage.Named = true
			name, _ = named["platform"].(string)
		}
		t, ok := pixiNodeTargets[name]
		coverage.Complete = coverage.Complete && ok
		if ok && !slices.Contains(coverage.Targets, t) {
			coverage.Targets = append(coverage.Targets, t)
		}
	}
	return coverage
}
