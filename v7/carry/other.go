//go:build !linux

package carry

import (
	"context"
	"errors"

	"mycelium/v7/client"
)

// Guest does nothing: guests run Linux.
func Guest() {}

// Run needs a Linux command, so home is a Linux computer.
func Run(context.Context, *client.Client, []string, func(string)) (int, error) {
	return 0, errors.New("only commands of a Linux computer can run elsewhere and move")
}
