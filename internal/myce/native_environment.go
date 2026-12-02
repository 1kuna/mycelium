package myce

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
)

func (c EnvironmentCatalog) resolveSidecarEnvironments(s Spec) (map[string]map[string]EnvironmentRecipe, error) {
	out := map[string]map[string]EnvironmentRecipe{}
	for _, side := range s.Run.Sidecars {
		if side.Environment != "" {
			recipes, err := c.resolveEnvironment(Environment{Name: side.Environment})
			if err != nil {
				return nil, err
			}
			// Unlike legacy advertised environments, helpers need a cache root to bind.
			if len(recipes) == 0 {
				return nil, rejectFieldRule("job_environment_invalid", fmt.Errorf("sidecar %s requires a registered environment recipe", side.Name))
			}
			out[side.Name] = recipes
		}
	}
	return out, nil
}

func (g *nativeGroup) sidecarEnvironment(j Job, side NativeSidecar, inherited string) (string, func(), error) {
	if side.Environment == "" {
		return inherited, nil, nil
	}
	recipes := j.SidecarEnvironmentRecipes[side.Name]
	recipe, ok := commandEnvironmentRecipe(&j, recipes, &g.worker.Machine)
	if v := jobVariant(&j, &g.worker.Machine); v != nil {
		recipe, ok = v.Environments[side.Environment]
	}
	if !ok || g.worker.environmentCache == nil {
		return "", nil, errors.New("sidecar environment unavailable for this target")
	}
	if recipe.BinaryRelative != "" && g.worker.EnvironmentSourceRoot != "" {
		recipe.Binary = filepath.Join(g.worker.EnvironmentSourceRoot, recipe.BinaryRelative)
	}
	recipe.readyOnly = j.CommandDiscovery != nil || j.Spec.hasVariants() || g.worker.Machine.SharedHost != nil
	if j.ExecutionEvidence != nil {
		j.ExecutionEvidence.EnvironmentPreparation = executionMayHaveRun
	}
	return g.worker.environmentCache.Acquire(withLaunchGate(g.ctx, func(ctx context.Context) error {
		return g.worker.authorizeLaunchContext(ctx, HostLaunch{Machine: g.worker.Machine.ID, Session: g.session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)})
	}), recipe)
}
