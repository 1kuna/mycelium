package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mycelium/internal/myce"
)

// jobCommand keeps `myce job resize` for one release as a no-op. Sizing is
// measured (MY-69); the command changes nothing and says why. It accepts the
// old flags so existing scripts keep running.
func jobCommand(_ context.Context, args []string, out io.Writer) error {
	const usage = "usage: myce job resize [old flags] JOB_ID... (no longer changes anything)"
	if len(args) == 0 || args[0] != "resize" {
		return errors.New(usage)
	}
	f := flag.NewFlagSet("job resize", flag.ContinueOnError)
	for _, name := range []string{"config", "queue", "joining-file", "token", "project", "by", "reason"} {
		f.String(name, "", "ignored; kept for one release")
	}
	f.Float64("host-memory-gb", 0, "ignored; kept for one release")
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(myce.ResizeJobsReceipt{Jobs: []string{}, Finding: myce.ResizeIgnoredFinding()})
}
