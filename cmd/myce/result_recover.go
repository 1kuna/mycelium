package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"

	"mycelium/internal/cli"
	"mycelium/internal/myce"
)

func recoverResultCommand(ctx context.Context, args []string, errOut io.Writer) error {
	f := flag.NewFlagSet("result recover", flag.ContinueOnError)
	f.SetOutput(errOut)
	authority := installedClientFlags(f)
	root := f.String("files-from", "", "directory containing declared outputs, with folders and globs expanded as on the worker (local or mounted NAS)")
	key := f.String("key", "", "idempotency key; reuse only for identical evidence")
	by := f.String("by", "", "requester label (operator assertion, not authentication)")
	reason := f.String("reason", "", "why these bytes are being recovered")
	source := f.String("source", "upload:local-files", "provenance: upload:LABEL or nas:RELATIVE_PATH; no absolute host paths")
	attempt := f.Int("attempt", 0, "require this failed attempt (default: current failed attempt)")
	var paths []string
	f.Func("file", "output-name=local-path; repeat to select or override files", func(s string) error { paths = append(paths, s); return nil })
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		args = append(append([]string{}, args[1:]...), args[0])
	}
	if err := parseJobFlags(f, args); err != nil {
		return err
	}
	kind, location, ok := strings.Cut(*source, ":")
	if f.NArg() != 1 || *key == "" || *by == "" || strings.TrimSpace(*reason) == "" || !ok || (kind != "upload" && kind != "nas") || location == "" || (*root == "" && len(paths) == 0) {
		return errors.New("usage: myce result recover JOB --key KEY --by REQUESTER --reason REASON [--source upload:LABEL|nas:RELATIVE_PATH] [--attempt N] --files-from DIR | --file NAME=PATH ...")
	}
	c, err := authority.client()
	if err != nil {
		return err
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	fail := func(err error) error { return cli.NewResultError("result_recovery_failed", err, c.Token) }
	r, err := c.RecoverLocalResult(ctx, f.Arg(0), myce.LocalRecovery{
		Root: *root, Key: *key, RequestedBy: *by, Reason: *reason, Attempt: *attempt,
		Source: myce.RecoverySource{Kind: kind, Location: location}, Files: paths,
	})
	if err != nil {
		return fail(err)
	}
	return json.NewEncoder(os.Stdout).Encode(r)
}
