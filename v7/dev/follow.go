//go:build !windows

package dev

import (
	"context"
	"log"
	"os"
	"path/filepath"
	goruntime "runtime"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/follow"
	"mycelium/v7/runtime"
)

// lend makes this worker part of package follow, if its machine was told to:
// an ARM Linux machine serves its tools and environments, and a Mac runs Linux
// jobs with them. Commands typed on any of them, and work that moves while it
// runs, need NodeConfig.Commands too.
func lend(ctx context.Context, cfg WorkerConfig, r contract.Runner, cache contract.Environments, p contract.Prober) (contract.Runner, contract.Environments, contract.Prober) {
	n := cfg.Node
	if !n.Commands && (!n.LinuxGuests || goruntime.GOARCH != "arm64") {
		return r, cache, p
	}
	api, ok := cfg.API.(interface {
		Call(ctx context.Context, method, path string, in, out any) error
	})
	if !ok {
		return r, cache, p
	}
	exe, err := os.Executable()
	if err != nil {
		return r, cache, p
	}
	state := filepath.Join(n.StateRoot, "follow")
	switch goruntime.GOOS {
	case "linux":
		home, _ := os.UserHomeDir()
		hidden, credentials := hiddenPaths(home, n)
		environments := filepath.Join(n.CacheRoot, "environments")
		l := &follow.Lane{Machine: n.Host, Arch: goruntime.GOARCH, State: state, Cache: filepath.Join(n.CacheRoot, "follow"), Exe: exe, Call: api.Call}
		open := append(append([]string{environments}, n.ReadRoots...), n.ExecRoots...)
		go func() {
			err := follow.Serve(ctx, follow.Lend{Machine: n.Host, State: state, Open: open, Envs: cache, Version: cfg.Version,
				Hidden: append(append(credentials, env.ProjectWheelCache(environments)), outside(hidden, environments)...),
				Report: func(ctx context.Context, b contract.Body) error {
					if n.Commands {
						if err := l.Own(ctx, b); err != nil {
							log.Printf("worker: jobs frozen elsewhere can't be woken here: %v", err)
						}
					}
					return api.Call(ctx, "POST", contract.RouteBody[len("POST "):], b, nil)
				}})
			if err != nil && ctx.Err() == nil {
				log.Printf("worker: its tools are not lent: %v", err)
			}
		}()
		if native, ok := r.(*runtime.Runner); ok && n.Commands {
			if body.CanGuest(state) == "" {
				p = &follow.Waker{Prober: p, Lane: l}
			}
			return &follow.Runner{Runner: native, Lanes: follow.Lanes{l}}, cache, p
		}
	case "darwin":
		native, ok := r.(*runtime.Runner)
		environments, ok2 := cache.(*env.Cache)
		if !ok || !ok2 {
			return r, cache, p
		}
		if !body.Guests() {
			log.Printf("worker: no Linux jobs here: this program was not signed with deploy/guest.entitlements")
			return r, cache, p
		}
		l := &follow.Lane{Machine: n.Host, Arch: goruntime.GOARCH, State: state, Cache: filepath.Join(n.CacheRoot, "follow"), Exe: exe, Call: api.Call}
		l.Start(ctx)
		if !n.Commands {
			lanes := follow.Lanes{l}
			return &follow.Runner{Runner: native, Lanes: lanes}, &follow.Environments{Cache: environments, Lanes: lanes}, &follow.Prober{Prober: p, Lanes: lanes}
		}
		// The same machine runs Intel programs too, translated.
		intel := &follow.Lane{Base: l, Machine: n.Host, Arch: "amd64", State: state, Cache: l.Cache, Exe: exe, Call: api.Call}
		intel.Start(ctx)
		lanes := follow.Lanes{l, intel}
		lent := &follow.Lent{}
		if goruntime.GOARCH == "arm64" {
			go spread(ctx, body.Lend{Machine: n.Host, Dir: filepath.Join(state, "lend"), Uses: lent.Set,
				Report: func(ctx context.Context, b contract.Body) (l contract.Lent, err error) {
					err = api.Call(ctx, "POST", contract.RouteBody[len("POST "):], b, &l)
					return
				}}, filepath.Join(state, body.Kernel))
		}
		return &follow.Runner{Runner: native, Lanes: lanes}, &follow.Environments{Cache: environments, Lanes: lanes}, &follow.Prober{Prober: p, Lanes: lanes, Lent: lent}
	}
	return r, cache, p
}

// spread lets commands that run elsewhere use what no job wants here, once a
// donor has brought the guest's kernel.
func spread(ctx context.Context, l body.Lend, kernel string) {
	_ = os.MkdirAll(l.Dir, 0o700)
	_ = os.Symlink(kernel, filepath.Join(l.Dir, body.Kernel))
	for said := false; ctx.Err() == nil; {
		if _, err := os.Stat(kernel); err == nil {
			if err := body.Serve(ctx, l); err != nil && ctx.Err() == nil && !said {
				said = true
				log.Printf("worker: not lending to running commands: %v", err)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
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
