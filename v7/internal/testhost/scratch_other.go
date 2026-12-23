//go:build !darwin && !linux

package testhost

func scratch() (func(), error) { return func() {}, nil }
