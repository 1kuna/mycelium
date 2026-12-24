//go:build !linux

package runtime

import (
	"context"
	"errors"
)

// FileCache is zero: only a Linux cgroup can give back chosen file cache.
func FileCache(string) (uint64, string) { return 0, "" }

// CacheAdvice is for Linux workers.
func CacheAdvice() string { return "" }

// AllowCache is for Linux workers.
func AllowCache(context.Context, int, bool) error {
	return errors.New("only a Linux worker needs this permission")
}
