package main

import (
	"strings"

	"mycelium/internal/filestore"
)

type profileSource = filestore.Source

func shellArg(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
func shellCommand(argv []string) string {
	quoted := make([]string, len(argv))
	for i, s := range argv {
		quoted[i] = shellArg(s)
	}
	return strings.Join(quoted, " ")
}

// Literal repo-relative files/directories only, never Git pathspec expressions.
