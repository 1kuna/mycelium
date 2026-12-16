//go:build !linux

package runtime

func PreferQueueIO(string) error { return nil }
