package env

import (
	"context"
	"os/exec"
)

func clonePublicTree(ctx context.Context, source, dest string) string {
	if exec.CommandContext(ctx, "cp", "-a", "--reflink=always", "--", source, dest).Run() == nil {
		return "reflink"
	}
	return ""
}
