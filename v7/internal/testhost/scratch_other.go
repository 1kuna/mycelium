//go:build !darwin && !linux

package testhost

func scratch(string) (func(), error) { return func() {}, nil }
