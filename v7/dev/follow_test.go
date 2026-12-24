//go:build !windows

package dev

import (
	goruntime "runtime"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/follow"
	"mycelium/v7/runtime"
)

// What a guest noticed counts also for a worker that was told to run no more
// guests while one ran.
func TestAGuestJobEndsAsOneOnceTurnedOff(t *testing.T) {
	if goruntime.GOARCH != "arm64" {
		t.Skip("guests are for arm64")
	}
	r, _, _ := lend(t.Context(), WorkerConfig{Node: contract.NodeConfig{}}, &runtime.Runner{}, nil, nil, nil)
	if f, ok := r.(*follow.Runner); !ok || len(f.Lanes) != 0 {
		t.Fatalf("jobs are taken back by %T", r)
	}
}
