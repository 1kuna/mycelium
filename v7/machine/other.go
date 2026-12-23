//go:build !darwin

package machine

// Care reports the state of a dedicated machine. Only Macs have one so far.
func Care() string { return "" }
