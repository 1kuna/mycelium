package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

const runInfraExit = cli.RunInfraExit
const runDetachedExit = cli.RunDetachedExit

// runReceiptWait completes an adapter/profile submission in the foreground:
// the unchanged receipt path submits, then this waits, streams logs, fetches
// verified outputs and returns the command's exit code.
func runReceiptWait(ctx context.Context, submit func(io.Writer) error, parentPID int, outDir, config, joining, address, token string, out, errOut io.Writer) (resultErr error) {
	var receipt bytes.Buffer
	submitErr := submit(&receipt)
	var r profileReceipt
	parsed := json.Unmarshal(receipt.Bytes(), &r) == nil && r.Key != "" && r.Project != ""
	if token == "" {
		token = os.Getenv("MYCE_TOKEN")
	}
	importFailed := parsed && r.ImportFailure != nil
	if submitErr != nil && (importFailed || ctx.Err() == nil && !(exitCode(submitErr) == 74 && parsed && r.JobID != "")) {
		// Keep stdout for command logs; the retained receipt explains recovery.
		_, _ = errOut.Write(receipt.Bytes())
		return submitErr
	}
	if ctx.Err() != nil && !parsed {
		return waitError(runDetachedExit, "detached before a receipt was written; submission may have been accepted; rerun the same command with the same key to recover its job ID; cancel explicitly with myce cancel --project PROJECT --key KEY")
	}
	if ctx.Err() == nil && (!parsed || r.JobID == "") {
		return waitError(runInfraExit, "submission returned no job receipt")
	}
	if ctx.Err() != nil {
		return cli.DetachRunJob(r.JobID, r.Project, r.Key)
	}
	c, err := runClient(config, joining, address, token)
	if err != nil {
		return waitError(runInfraExit, "job "+r.JobID+" accepted, but its queue authority is unavailable: "+err.Error())
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	defer func() { resultErr = cli.RedactRunError(resultErr, c.Token) }()
	if submitErr != nil {
		// Only the optional detached observer failed; this foreground wait replaces it.
		fmt.Fprintln(errOut, "run: "+submitErr.Error()+"; waiting in the foreground")
	}
	reused := ""
	if r.SubmissionReused {
		reused = " (reused)"
	}
	fmt.Fprintf(errOut, "%s submitted%s: project %s, key %s\n", r.JobID, reused, r.Project, r.Key)
	command := cli.CLI{Out: out, Err: errOut, ParentContext: func(ctx context.Context) (context.Context, context.CancelFunc) {
		return waitParentContext(ctx, parentPID, time.Second, os.Getppid)
	}}
	return command.FollowRunJob(ctx, c, &myce.Job{ID: r.JobID, State: r.Status, Spec: r.Spec}, r.Project, r.Key, true, outDir)
}
