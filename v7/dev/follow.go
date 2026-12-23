//go:build !windows

package dev

import (
	"context"
	"log"
	"os"
	"path/filepath"
	goruntime "runtime"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/follow"
	"mycelium/v7/runtime"
)

// lend makes this worker part of package follow: a Linux machine serves its
// tools and environments, and a Mac runs Linux jobs with
// another machine's.
func lend(ctx context.Context, cfg WorkerConfig, r contract.Runner, cache contract.Environments, p contract.Prober) (contract.Runner, contract.Environments, contract.Prober) {
	n := cfg.Node
	api, ok := cfg.API.(interface {
		Call(ctx context.Context, method, path string, in, out any) error
	})
	if !ok || n.Personal {
		return r, cache, p
	}
	state := filepath.Join(n.StateRoot, "follow")
	switch goruntime.GOOS {
	case "linux":
		home, _ := os.UserHomeDir()
		hidden, credentials := hiddenPaths(home, n)
		environments := filepath.Join(n.CacheRoot, "environments")
		open := append(append([]string{environments}, n.ReadRoots...), n.ExecRoots...)
		go func() {
			err := follow.Serve(ctx, follow.Lend{Machine: n.Host, State: state, Open: open, Envs: cache, Version: cfg.Version,
				Hidden: append(append(credentials, env.ProjectWheelCache(environments)), outside(hidden, environments)...),
				Report: func(ctx context.Context, b contract.Body) error {
					return api.Call(ctx, "POST", "/api/bodies", b, nil)
				}})
			if err != nil && ctx.Err() == nil {
				log.Printf("worker: its tools are not lent: %v", err)
			}
		}()
		// An ARM machine with a translator runs Intel programs too.
		if t := filepath.Join(state, "translator"); body.Intel(t) {
			return lanes(ctx, r, cache, p, &follow.Lane{Machine: n.Host, Arch: "amd64", State: state, Translator: t, Cache: filepath.Join(n.CacheRoot, "follow"), Call: api.Call})
		}
	case "darwin":
		l := &follow.Lane{Machine: n.Host, Arch: goruntime.GOARCH, State: state, Cache: filepath.Join(n.CacheRoot, "follow"), Call: api.Call}
		// The same machine runs Intel programs too, translated.
		return lanes(ctx, r, cache, p, l, &follow.Lane{Base: l, Machine: n.Host, Arch: "amd64", State: state, Cache: l.Cache, Call: api.Call})
	}
	return r, cache, p
}

// lanes has the worker offer what ls run beside its own system.
func lanes(ctx context.Context, r contract.Runner, cache contract.Environments, p contract.Prober, ls ...*follow.Lane) (contract.Runner, contract.Environments, contract.Prober) {
	native, ok := r.(*runtime.Runner)
	environments, ok2 := cache.(*env.Cache)
	exe, err := os.Executable()
	if !ok || !ok2 || err != nil {
		return r, cache, p
	}
	for _, l := range ls {
		l.Exe = exe
		l.Start(ctx)
	}
	return &follow.Runner{Runner: native, Lanes: ls}, &follow.Environments{Cache: environments, Lanes: ls}, &follow.Prober{Prober: p, Lanes: ls}
}

// outside drops hidden folders that hold open: what is lent on purpose
// stays lent.
func outside(hidden []string, open string) (out []string) {
	for _, h := range hidden {
		if !body.Under(open, h) {
			out = append(out, h)
		}
	}
	return
}
