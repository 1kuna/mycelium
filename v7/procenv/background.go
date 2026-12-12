package procenv

import (
	"context"
	"os"
	"os/exec"
)

type backgroundKey struct{}

// WithBackground carries the launch policy through staging, publication
// and detached cleanup, including helpers started before the supervisor.
func WithBackground(ctx context.Context, background bool) context.Context {
	if !background {
		return ctx
	}
	return context.WithValue(ctx, backgroundKey{}, true)
}

func CommandContext(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	if ctx.Value(backgroundKey{}) == true {
		Background(cmd)
	}
	return cmd
}

const BackgroundArg = "__myce_background"

// Background wraps the resolved executable, preserving its argv, file
// descriptors and environment. RunChild sets priority before exec so even
// the first threads created by a multithreaded program inherit it.
func Background(cmd *exec.Cmd) {
	if cmd.Err != nil {
		return
	}
	self, err := os.Executable()
	if err != nil {
		cmd.Err = err
		return
	}
	cmd.Args = append([]string{self, BackgroundArg, cmd.Path}, cmd.Args...)
	cmd.Path = self
}
