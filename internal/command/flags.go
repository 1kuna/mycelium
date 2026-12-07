package command

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"strings"
	"time"

	"mycelium/internal/myce"
)

// authority is the queue a command talks to and the credential it uses.
type authority struct {
	config, joining, address, token string
}

func authorityFlags(f *flag.FlagSet) *authority {
	a := new(authority)
	f.StringVar(&a.config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&a.joining, "joining-file", os.Getenv("MYCE_JOINING_FILE"), "private pinned joining authority")
	f.StringVar(&a.address, "queue", os.Getenv("MYCE_QUEUE"), "queue address (default: installed config)")
	f.StringVar(&a.token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	return a
}

func (a *authority) resolved() myce.ClientAuthority {
	return myce.ClientAuthority{Config: a.config, Joining: a.joining}
}

func (a *authority) client() (myce.Client, error) {
	auth := a.resolved()
	return auth.Client(a.address, cmp.Or(a.token, os.Getenv("MYCE_TOKEN")))
}

// owner is the queue's owner credential, for fleet administration.
func (a *authority) owner() (myce.Client, error) {
	auth := a.resolved()
	return auth.OwnerClient(a.address, cmp.Or(a.token, os.Getenv("MYCE_TOKEN")))
}

func newFlags(std stdio, name string) (*flag.FlagSet, *authority) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(std.Err)
	return f, authorityFlags(f)
}

// call sends one request and prints the queue's JSON reply.
func call(ctx context.Context, std stdio, a *authority, owner bool, method, path string, request any) error {
	connect := a.client
	if owner {
		connect = a.owner
	}
	c, err := connect()
	if err != nil {
		return err
	}
	defer closeClient(c)
	return c.Call(ctx, method, path, request, std.Out)
}

func closeClient(c myce.Client) {
	if c.HTTP != nil {
		c.HTTP.CloseIdleConnections()
	}
}

func printJSON(w io.Writer, v any) error { return json.NewEncoder(w).Encode(v) }

// parentContext ends when this process's parent exits, so a waiter whose
// caller is gone stops instead of polling forever.
func parentContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return myce.ContextUntilParentExit(ctx, os.Getppid(), time.Second, os.Getppid)
}

func parseExactArgs(f *flag.FlagSet, args []string, count int, usage string) error {
	return checkArgs(f, count, usage, f.Parse(args))
}

func parsePositionals(f *flag.FlagSet, args []string, count int, usage string) error {
	return checkArgs(f, count, usage, parseMixed(f, args))
}

func checkArgs(f *flag.FlagSet, count int, usage string, err error) error {
	if err != nil {
		return err
	}
	if f.NArg() != count {
		return errors.New(usage)
	}
	return nil
}

// parseMixed accepts job IDs and options in either order. A standalone --
// ends option parsing.
func parseMixed(f *flag.FlagSet, args []string) error {
	var options, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if arg == "-" || !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		options = append(options, arg)
		name, _, inline := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		option := f.Lookup(name)
		if option == nil {
			return f.Parse(options)
		}
		boolean, isBool := option.Value.(interface{ IsBoolFlag() bool })
		if inline || isBool && boolean.IsBoolFlag() || i+1 == len(args) {
			continue
		}
		i++
		options = append(options, args[i])
	}
	if len(positional) != 0 {
		options = append(append(options, "--"), positional...)
	}
	return f.Parse(options)
}

// flagSet distinguishes an explicit zero from an omitted option.
func flagSet(f *flag.FlagSet, name string) bool {
	set := false
	f.Visit(func(option *flag.Flag) { set = set || option.Name == name })
	return set
}

func explicitValue[T any](f *flag.FlagSet, name string, value *T) *T {
	if flagSet(f, name) {
		return value
	}
	return nil
}
