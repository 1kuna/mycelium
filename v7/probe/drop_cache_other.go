//go:build !linux

package probe

import (
	"context"
	"errors"
)

// DropCache is for Linux workers: no sample here has cache to drop.
func (p *local) DropCache(context.Context) error { return errors.ErrUnsupported }

// CacheAdvice is for Linux workers.
func CacheAdvice(context.Context) string { return "" }

// UndoDrops is for Linux workers.
func UndoDrops(int) string { return "" }

// AllowDrops is for Linux workers.
func AllowDrops(context.Context, int, bool) error {
	return errors.New("only a Linux worker needs this")
}
