package myce

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

func (g *nativeGroup) sidecarEnvironment(j Job, side NativeSidecar, inherited string) (string, func(), error) {
	if side.Environment == "" {
		return inherited, nil, nil
	}
	var recipe EnvironmentRecipe
	ok := false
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
	recipe.readyOnly = j.Extension != nil || g.worker.Machine.SharedHost != nil
	if j.ExecutionEvidence != nil {
		j.ExecutionEvidence.EnvironmentPreparation = executionMayHaveRun
	}
	return g.worker.environmentCache.Acquire(withLaunchGate(g.ctx, func(ctx context.Context) error {
		return g.worker.authorizeLaunchContext(ctx, HostLaunch{Machine: g.worker.Machine.ID, Session: g.session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)})
	}), recipe)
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
