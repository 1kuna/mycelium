//go:build !linux

package probe

import (
	"context"
	"errors"
)

// CacheAdvice is for Linux workers.
func CacheAdvice(context.Context) string { return "" }

// AllowDrops is for Linux workers.
func AllowDrops(context.Context, int, bool) error {
	return errors.New("only a Linux worker needs this")
}
