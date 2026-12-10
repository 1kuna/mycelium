package env

import (
	"context"
	"math"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// A recipe's installed size excludes temporary extraction, Python itself
// and package caches. Admit all of those writes in one volume scope.
func (c *Cache) reserveBuild(ctx context.Context, req contract.EnvRequest) (contract.DiskBuild, error) {
	if c.sweep == nil {
		return unmeteredBuild{ctx}, nil
	}
	minimum := req.MinScratch
	for _, b := range req.Recipe.Files {
		minimum += min(uint64(len(b)), math.MaxUint64-minimum)
	}
	if key := req.Recipe.Key; key != "" {
		minimum = max(minimum, c.measuredBytes(key))
	}
	return c.sweep.ReserveBuild(ctx, c.root, minimum, req.BackgroundRAM > 0)
}

type unmeteredBuild struct{ ctx context.Context }

func (b unmeteredBuild) Context() context.Context { return b.ctx }
func (b unmeteredBuild) Check() error             { return b.ctx.Err() }
func (b unmeteredBuild) Release()                 {}

func (c *Cache) reserveFiles(ctx context.Context, dir string, files map[string][]byte) (func(), error) {
	if c.sweep == nil {
		return func() {}, nil
	}
	unit, err := localfs.AllocationUnit(dir)
	if err != nil {
		return nil, err
	}
	var bytes uint64
	for name, data := range files {
		payload := localfs.WriteBudget(uint64(len(data)), unit)
		bytes += min(payload, math.MaxUint64-bytes)
		bytes += min(uint64(strings.Count(name, "/"))*unit, math.MaxUint64-bytes)
	}
	r, err := c.sweep.Reserve(ctx, dir, bytes)
	if err != nil {
		return nil, err
	}
	return r.Release, nil
}
