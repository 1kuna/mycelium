package env

import (
	"context"
)

func clonePublicTree(ctx context.Context, source, dest string) string {
	if buildCommand(ctx, "cp", "-a", "--reflink=always", "--", source, dest).Run() == nil {
		return "reflink"
	}
	return ""
}
