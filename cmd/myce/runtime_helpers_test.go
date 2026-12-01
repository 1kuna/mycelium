package main

import (
	"context"
	"io"
	"mycelium/internal/cli"
	"mycelium/internal/myce"
	"time"
)

// Clock and pause are injected so deadlines, backoff, and recovery tests do not sleep.
func waitJobs(ctx context.Context, c myce.Client, ids []string, timeout time.Duration, out, errOut io.Writer, clock myce.Clock, pause func(context.Context, time.Duration) error) error {
	return waitJobsReporting(ctx, c, nil, ids, timeout, out, errOut, clock, pause, false)
}

func waitJobsReporting(ctx context.Context, c myce.Client, _ func() (myce.Client, error), ids []string, timeout time.Duration, out, errOut io.Writer, clock myce.Clock, pause func(context.Context, time.Duration) error, asJSON bool) error {
	c.Clock, c.Pause = clock, pause
	return (cli.CLI{Out: out, Err: errOut}).WaitJobs(ctx, cli.Connection{Client: c}, nil, ids, timeout, asJSON)
}

func pauseCommand(ctx context.Context, action string, args []string, out io.Writer) error {
	_, err := queueCLI(out, io.Discard, false).Dispatch(ctx, action, args)
	return err
}

var fetchResult = cli.FetchResult

func status(ctx context.Context, c myce.Client) (myce.Snapshot, error) {
	var s myce.Snapshot
	err := c.Call(ctx, "GET", "/api/status?view=snapshot", nil, &s)
	return s, err
}

var logsAfter = cli.LogsAfter
