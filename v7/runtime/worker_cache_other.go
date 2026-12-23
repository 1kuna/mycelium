//go:build !linux

package runtime

// WorkerCache is zero: only a Linux cgroup can give back one program's cache.
func WorkerCache(string) uint64 { return 0 }
