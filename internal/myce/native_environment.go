package myce

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
	if j.Extension != nil {
		for _, e := range j.Extensions {
			if e.Digest == j.Extension.Digest {
				if v := e.variant(machineTarget(&g.worker.Machine)); v != nil {
					recipe, ok = v.Environments[side.Environment]
				}
			}
		}
	}
	if !ok || g.worker.environmentCache == nil {
		return "", nil, errors.New("sidecar environment unavailable for this target")
	}
	if recipe.BinaryRelative != "" && g.worker.EnvironmentSourceRoot != "" {
		recipe.Binary = filepath.Join(g.worker.EnvironmentSourceRoot, recipe.BinaryRelative)
	}
	recipe.readyOnly = j.CommandDiscovery != nil || j.Extension != nil || g.worker.Machine.SharedHost != nil
	if j.ExecutionEvidence != nil {
		j.ExecutionEvidence.EnvironmentPreparation = executionMayHaveRun
	}
	return g.worker.environmentCache.Acquire(withLaunchGate(g.ctx, func(ctx context.Context) error {
		return g.worker.authorizeLaunchContext(ctx, HostLaunch{Machine: g.worker.Machine.ID, Session: g.session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)})
	}), recipe)
}

// A Node import resolves relative to its source file. Give a sidecar with its
// own npm recipe a private source directory, so the same module name can be
// resolved against different locks by different members.
func sidecarNPMSource(j Job, source, root, mainRoot string) (string, error) {
	if j.Extension == nil || root == mainRoot || !npmEnvironment(root) {
		return source, nil
	}
	private, err := os.MkdirTemp(j.stagedWork, ".myce-extension-sidecar-")
	if err != nil {
		return "", err
	}
	if err = os.CopyFS(private, os.DirFS(source)); err == nil {
		err = linkPreparedNodeModules(private, root)
	}
	if err != nil {
		return "", errors.Join(err, RemoveOwnedTree(private))
	}
	return private, nil
}

func expandNativeExtension(s *Spec, env map[string]string) {
	r := strings.NewReplacer("{extension}", env["MYCE_EXTENSION_DIR"], "{cache}", env["MYCE_EXTENSION_CACHE"])
	for i := range s.Run.Sidecars {
		side := &s.Run.Sidecars[i]
		side.Command = expandArgs(side.Command, r)
		for k, v := range side.Env {
			side.Env[k] = r.Replace(v)
		}
	}
}
