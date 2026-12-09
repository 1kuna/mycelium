package dev

import (
	"context"
	"fmt"
	"io"
)

var Version string

func Session(_ context.Context, _ []string, _ io.Reader, _ io.Writer, stderr io.Writer) int {
	fmt.Fprintln(stderr, "myce dev is available on Linux and macOS")
	return 1
}
