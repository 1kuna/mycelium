package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
)

func custodianManagerAbsent(ctx context.Context, id string) error {
	cmd := exec.CommandContext(ctx, "launchctl", "print", custodianDomain()+"/"+custodianLabel(id))
	cmd.Env = withoutMyceToken(os.Environ())
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if ctx.Err() == nil && errors.As(err, &exit) && exit.ExitCode() == 113 && strings.Contains(string(out), `Could not find service "`+custodianLabel(id)+`"`) {
		return nil
	}
	return errors.New("custodian launchd job absence unconfirmed; custody retained")
}
