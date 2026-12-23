//go:build !linux && !windows

package follow

func uname() [3]string { return [3]string{} }
