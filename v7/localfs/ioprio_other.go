//go:build !linux

package localfs

// BackgroundIO has no per-thread I/O class to set on this platform.
func BackgroundIO() (restore func()) { return func() {} }
