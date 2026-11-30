package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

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

func LogsAfter(ctx context.Context, c myce.Client, id string, follow bool, after int64, out io.Writer) (err error) {
	if after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	defer func() {
		if err != nil {
			err = fmt.Errorf("%w; resume with: myce logs %s --after %d", err, id, after)
		}
	}()
	resolved, err := c.GetJob(ctx, id)
	if err != nil {
		return err
	}
	id = resolved.ID
	if resolved.Spec.Logs == "none" {
		fmt.Fprintln(out, "logs are disabled for this job (logs: none)")
		return nil
	}
	for {
		if err := DrainLogs(ctx, c, id, &after, out, true); err != nil {
			return err
		}
		if !follow {
			return nil
		}
		j, err := c.GetJobForWait(ctx, id)
		if err != nil {
			return err
		}
		if j.State == "succeeded" || j.State == "failed" || j.State == "cancelled" {
			// Drain once more after observing completion, including the last
			// worker log page published before its terminal result.
			return DrainLogs(ctx, c, id, &after, out, true)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func DrainLogs(ctx context.Context, c myce.Client, id string, after *int64, out io.Writer, labelAttempts bool) error {
	for {
		var chunks []myce.Log
		if err := c.Call(ctx, "GET", fmt.Sprintf("/api/jobs/%s/logs?after=%d", url.PathEscape(id), *after), nil, &chunks); err != nil {
			return err
		}
		for _, chunk := range chunks {
			text := chunk.Text
			if c.Token != "" {
				text = strings.ReplaceAll(text, c.Token, "[redacted]")
			}
			if labelAttempts {
				label := fmt.Sprintf("attempt %d", chunk.Attempt)
				if chunk.Attempt == 0 {
					label = "attempt 0: environment failure"
				}
				text = "[" + label + "]\n" + text
				if !strings.HasSuffix(text, "\n") {
					text += "\n"
				}
			}
			if _, err := io.WriteString(out, text); err != nil {
				return err
			}
			*after = chunk.Seq
		}
		if len(chunks) < 256 {
			return nil
		}
	}
}
