package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strings"

	"mycelium/internal/myce"
)

const notifyUsage = "usage: myce notify set NAME --project PROJECT < URL_FILE  (the receiver URL is read from stdin, never from arguments)"

// notifyCommand registers or rotates a project's completion receiver. The
// URL is a secret, so it comes from stdin and is never printed.
func notifyCommand(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] != "set" {
		return errors.New(notifyUsage)
	}
	args = args[1:]
	name := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		name, args = args[0], args[1:]
	}
	f := flag.NewFlagSet("notify set", flag.ContinueOnError)
	authority := bindAuthority(f)
	project := f.String("project", "", "project that owns the receiver")
	if err := f.Parse(args); err != nil {
		return err
	}
	if name == "" && f.NArg() == 1 {
		name = f.Arg(0)
	} else if f.NArg() != 0 {
		return errors.New(notifyUsage)
	}
	if name == "" || *project == "" || !myce.ValidCompletionTarget(name) {
		return errors.New(notifyUsage)
	}
	line, err := bufio.NewReader(io.LimitReader(in, 4096)).ReadString('\n')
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
	return json.NewEncoder(out).Encode(receipt)
}
