//go:build !darwin && !linux

package machine

func Care() string { return "" }
