package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"mycelium/internal/myce"
)

func (a CLI) logs(ctx context.Context, args []string) error {
	f, auth := a.flags("myce logs")
	follow := f.Bool("follow", false, "follow until the job is terminal")
	after := f.Int64("after", 0, "resume after this sequence cursor")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce logs JOB_ID [--follow] [--after SEQ]")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	return LogsAfter(ctx, c.Client, f.Arg(0), *follow, *after, a.Out)
}

func LogsAfter(ctx context.Context, c myce.Client, id string, follow bool, after int64, out io.Writer) error {
	if after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	resolved, disabled, err := c.VisitJobLogs(ctx, id, &after, follow, func(chunk myce.Log) error {
		label := fmt.Sprintf("attempt %d", chunk.Attempt)
		if chunk.Attempt == 0 {
			label = "attempt 0: environment failure"
		}
		text := "[" + label + "]\n" + chunk.Text
		if !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		_, err := io.WriteString(out, text)
		return err
	})
	if err != nil {
		return fmt.Errorf("%w; resume with: myce logs %s --after %d", err, resolved, after)
	}
	if disabled {
		fmt.Fprintln(out, "logs are disabled for this job (logs: none)")
	}
	return nil
}
