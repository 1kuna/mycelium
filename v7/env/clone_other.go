//go:build !darwin && !linux

package env

import "context"

func clonePublicTree(context.Context, string, string) string { return "" }
