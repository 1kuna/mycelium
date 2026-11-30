package main

import (
	"context"
	"strings"

	"mycelium/internal/filestore"
	"mycelium/internal/myce"
)

type profileSource = filestore.Source

func freezeProfileSource(ctx context.Context, root string, source profileSource, dest string) (myce.FileRef, error) {
	ref, err := filestore.FreezeSource(ctx, root, source, dest)
	return myce.FileRef(ref), err
}
func shellArg(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
func shellCommand(argv []string) string {
	quoted := make([]string, len(argv))
	for i, s := range argv {
		quoted[i] = shellArg(s)
	}
	return strings.Join(quoted, " ")
}

// Literal repo-relative files/directories only, never Git pathspec expressions.
