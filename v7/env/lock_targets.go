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
		targets, _ := PixiManifestTargets(e.Files["pixi.toml"])
		return targets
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

// PixiManifestTargets reads a workspace's platform coverage from its manifest.
// A Pixi lock may omit platforms with no dependencies. Read the workspace's
// explicit platform list, including the native platform of a named entry.
// The second result reports whether the list uses named platforms.
func PixiManifestTargets(data []byte) ([]contract.ExecutionTarget, bool) {
	type workspace struct{ Platforms []any }
	var manifest struct{ Workspace, Project *workspace }
	if toml.Unmarshal(data, &manifest) != nil || (manifest.Workspace == nil) == (manifest.Project == nil) {
		return nil, false
	}
	w := manifest.Workspace
	if w == nil {
		w = manifest.Project
	}
	var targets []contract.ExecutionTarget
	var namedPlatforms bool
	for _, entry := range w.Platforms {
		name, _ := entry.(string)
		if named, ok := entry.(map[string]any); ok {
			namedPlatforms = true
			name, _ = named["platform"].(string)
		}
		t, ok := pixiNodeTargets[name]
		if ok && !slices.Contains(targets, t) {
			targets = append(targets, t)
		}
	}
	return targets, namedPlatforms
}
