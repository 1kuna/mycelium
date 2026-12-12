package env

import (
	"context"

	"mycelium/v7/procenv"
)

func clonePublicTree(ctx context.Context, source, dest string) string {
	if procenv.CommandContext(ctx, "cp", "-a", "--reflink=always", "--", source, dest).Run() == nil {
		return "reflink"
	}
	return ""
}
