//go:build !darwin

package machine

import "context"

func KeepSilent(context.Context) error { return nil }
