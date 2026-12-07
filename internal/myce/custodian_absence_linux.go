package myce

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
)

func custodianManagerAbsent(ctx context.Context, id string) error {
	// Not-found is required, not merely inactive. A loaded scope/job can still
	// contain or dispatch a helper. Inspector errors never prove absence.
	cmd := exec.CommandContext(ctx, "systemctl", "--user", "show", custodianUnit(id), "--property=LoadState,ActiveState,SubState,Job,ControlGroup")
	cmd.Env = withoutMyceToken(os.Environ())
	var out, diagnostic bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diagnostic
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && (!errors.As(err, &exit) || exit.ExitCode() != 1) || diagnostic.Len() != 0 || ctx.Err() != nil {
		return errors.New("custodian manager inspection failed; custody retained")
	}
	return absentCustodianScope(out.String())
}

func absentCustodianScope(output string) error {
	expected := map[string]string{"LoadState": "not-found", "ActiveState": "inactive", "SubState": "dead", "Job": "", "ControlGroup": ""}
	for _, line := range strings.Split(strings.TrimSuffix(output, "\n"), "\n") {
		key, value, ok := strings.Cut(line, "=")
		want, exists := expected[key]
		if !ok || !exists || value != want {
			return errors.New("custodian scope/job absent state unconfirmed; custody retained")
		}
		delete(expected, key)
	}
	if len(expected) != 0 {
		return errors.New("custodian manager inventory incomplete; custody retained")
	}
	return nil
}
