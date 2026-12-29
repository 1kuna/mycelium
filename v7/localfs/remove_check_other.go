//go:build !linux

package localfs

// CheckRemoveTree verifies that the worker can safely clean up job files.
func CheckRemoveTree() error { return nil }
