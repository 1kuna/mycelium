package myce

import (
	"context"
	"os"
	"time"
)

// ContextUntilParentExit bounds a foreground command by its parent process.
// Parent PID changes when a process is reparented on both supported Unix OSes.
// Check before the first request too: starting with init as parent is already
// orphaned. One second bounds cleanup latency without a per-request watcher.
func ContextUntilParentExit(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	parent := os.Getppid()
	if parent <= 1 {
		cancel()
		return ctx, cancel
	}
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if os.Getppid() != parent {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, cancel
}
