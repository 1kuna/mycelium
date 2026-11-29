//go:build !darwin || !cgo

package myce

func localWorkerAwake() func(bool) bool { return nil }
