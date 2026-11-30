//go:build !linux

package myce

func warmStartupQueueFile(string) int64 { return 0 }
