package installation

import (
	"context"
	"os"
	"os/exec"
	"strings"
)

// LocalCommand runs a service manager or release probe without transferring
// the caller's fleet token to a subprocess.
func LocalCommand(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = []string{}
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if key != "MYCE_TOKEN" {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	return cmd.Output()
}
