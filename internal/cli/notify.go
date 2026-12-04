package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"

	"mycelium/internal/myce"
)

const notifyUsage = "usage: myce notify set NAME --project PROJECT < URL_FILE  (the receiver URL is read from stdin, never from arguments)"

func completionTargetFlag(f *flag.FlagSet) *string {
	return f.String("notify", os.Getenv("MYCE_NOTIFY"), "completion webhook target registered for this project")
}

func bindCompletionTarget(ctx context.Context, target string) (context.Context, error) {
	if target == "" {
		return ctx, nil
	}
	if !myce.ValidCompletionTarget(target) {
		return ctx, failure(64, "--notify requires a registered target name")
	}
	return myce.WithCompletionTarget(ctx, target), nil
}

// notifyCommand registers or rotates a project's completion receiver. The
// URL is a secret, so it comes from stdin and is never printed.
func (a CLI) notify(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] != "set" {
		return errors.New(notifyUsage)
	}
	f, authority := a.flags("notify set")
	project := f.String("project", "", "project that owns the receiver")
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	name := f.Arg(0)
	if f.NArg() != 1 || *project == "" || !myce.ValidCompletionTarget(name) {
		return errors.New(notifyUsage)
	}
	line, err := bufio.NewReader(io.LimitReader(a.In, 4096)).ReadString('\n')
	if err != nil && err != io.EOF {
		return err
	}
	receiver := strings.TrimSpace(line)
	if receiver == "" {
		return errors.New(notifyUsage)
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	receipt, err := client.RegisterNotifyReceiver(ctx, *project, name, receiver)
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(receipt)
}
