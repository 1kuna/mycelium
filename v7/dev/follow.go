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

// lend makes this worker part of package follow, if its machine was told to:
// an ARM Linux machine serves its tools and environments, and a Mac runs Linux
// jobs with them. With NodeConfig.MovesJobs an ARM Linux machine also starts its
// own jobs in guests, and both let them move while they run.
func lend(ctx context.Context, cfg WorkerConfig, r contract.Runner, cache contract.Environments, p contract.Prober, sweep contract.Sweeper) (contract.Runner, contract.Environments, contract.Prober) {
	n := cfg.Node
	native, ok := r.(*runtime.Runner)
	if !ok {
		return r, cache, p
	}
	// A job that began in a guest ends as one, also when that was turned off since.
	r = &follow.Runner{Runner: native}
	if !n.LinuxGuests && !n.MovesJobs || goruntime.GOARCH != "arm64" {
		return r, cache, p
	}
	api, ok := cfg.API.(interface {
		Call(ctx context.Context, method, path string, in, out any) error
	})
	if !ok {
		return r, cache, p
	}
	state := filepath.Join(n.StateRoot, "follow")
	switch goruntime.GOOS {
	case "linux":
		environments, ok := cache.(*env.Cache)
		if !ok {
			return r, cache, p
		}
		home, _ := os.UserHomeDir()
		hidden, credentials := hiddenPaths(home, n)
		tree := filepath.Join(n.CacheRoot, "environments")
		exe, err := os.Executable()
		l := &follow.Lane{Machine: n.Host, Arch: goruntime.GOARCH, State: state, Cache: filepath.Join(n.CacheRoot, "follow"), Exe: exe, Moves: n.MovesJobs, Call: api.Call}
		if why := body.LockNames(state); why != "" {
			log.Printf("worker: guests: %s", why)
			p = &follow.Lacks{Prober: p, Why: why}
		}
		open := append(append([]string{tree}, n.ReadRoots...), n.ExecRoots...)
		forgetPreviousLoans := follow.ProtectPreviousLoans(ctx, state, environments)
		go func() {
			defer forgetPreviousLoans()
			err := follow.Serve(ctx, follow.Lend{Machine: n.Host, State: state, Open: open, Envs: environments, Version: cfg.Version,
				Tree: tree, Hidden: append(credentials, outside(hidden, tree)...),
				Report: func(ctx context.Context, b contract.Body) error {
					if n.MovesJobs {
						if err := l.Own(ctx, b); err != nil {
							log.Printf("worker: no job can move from here: %v", err)
						}
					}
					return api.Call(ctx, "POST", contract.RouteBody[len("POST "):], b, nil)
				}})
			if err != nil && ctx.Err() == nil {
				log.Printf("worker: its tools are not lent: %v", err)
			}
		}()
		if !n.MovesJobs || err != nil {
			break
		}
		if why := body.CanGuest(state); why != "" {
			log.Printf("worker: no job can move from here: %s", why)
			break
		}
		return &follow.Runner{Runner: native, Lanes: follow.Lanes{l}}, &follow.Environments{Cache: environments, Lanes: follow.Lanes{l}}, &follow.Mover{Prober: p, Lane: l}
	case "darwin":
		exe, err := os.Executable()
		environments, ok := cache.(*env.Cache)
		if err != nil || !ok {
			return r, cache, p
		}
		if !body.Guests() {
			log.Printf("worker: no Linux jobs here: this program was not signed with deploy/guest.entitlements")
			return r, cache, p
		}
		l := &follow.Lane{Machine: n.Host, Arch: goruntime.GOARCH, State: state, Cache: filepath.Join(n.CacheRoot, "follow"), Exe: exe, Moves: n.MovesJobs, Call: api.Call}
		sweep.Register(follow.Shelf(l.Cache))
		l.Start(ctx)
		lanes := follow.Lanes{l}
		return &follow.Runner{Runner: native, Lanes: lanes, Copies: n.CopiesJobs}, &follow.Environments{Cache: environments, Lanes: lanes}, &follow.Prober{Prober: p, Lanes: lanes}
	}
	return r, cache, p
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
