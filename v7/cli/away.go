package cli

import (
	"context"
	"fmt"

	"mycelium/v7/carry"
)

// away runs an ordinary command wherever the queue has room for it, and moves it when that
// machine has to give it up.
func away(ctx context.Context, s stdio, args []string) error {
	_, a := newFlags(s, args[0])
	c, err := a.client()
	if err != nil {
		return err
	}
	code, err := carry.Run(ctx, c, args, func(line string) { fmt.Fprintln(s.err, "myce:", line) })
	if err == nil && code != 0 {
		return fail(code, "")
	}
	return err
}
