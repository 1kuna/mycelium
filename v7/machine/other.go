//go:build !darwin

package machine

import "context"

// Care reports the state of a dedicated machine. Only Macs have one so far.
func Care() string { return "" }

func KeepSilent(context.Context) error { return nil }
