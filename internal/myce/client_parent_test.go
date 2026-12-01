package myce

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestWaitParentDeath(t *testing.T) {
	var parent atomic.Int64
	parent.Store(42)
	ctx, cancel := ContextUntilParentExit(context.Background(), 42, time.Millisecond, func() int { return int(parent.Load()) })
	defer cancel()
	if ctx.Err() != nil {
		t.Fatal("living parent cancelled")
	}
	parent.Store(1)
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("parent death did not end wait")
	}
}
func TestWaitParentAlreadyOrphaned(t *testing.T) {
	ctx, cancel := ContextUntilParentExit(context.Background(), 1, time.Second, func() int { return 1 })
	defer cancel()
	if ctx.Err() == nil {
		t.Fatal("already orphaned wait continued")
	}
}
