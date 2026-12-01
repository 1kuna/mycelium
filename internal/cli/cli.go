// Package cli implements the queue-facing commands of the myce binary.
package cli

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"

	"mycelium/internal/myce"
)

type Authority struct {
	Config, Joining, Address, Token   string
	ForegroundWorker, ExplicitAddress bool
	Owner                             bool
}

type Connection struct {
	myce.Client
	Local  *myce.CompactLocal
	Worker string
}

type CLI struct {
	ReadSpec      func(string) (myce.Spec, error)
	ParentContext func(context.Context) (context.Context, context.CancelFunc)
	Open          func(Authority) (Connection, error)
	In            io.Reader
	Out, Err      io.Writer
}

func (a CLI) flags(name string) (*flag.FlagSet, *Authority) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(a.Err)
	return f, bindAuthority(f)
}

func bindAuthority(f *flag.FlagSet) *Authority {
	auth := new(Authority)
	f.StringVar(&auth.Config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&auth.Joining, "joining-file", os.Getenv("MYCE_JOINING_FILE"), "private pinned joining authority")
	f.StringVar(&auth.Address, "queue", os.Getenv("MYCE_QUEUE"), "queue address (default: installed config)")
	f.StringVar(&auth.Token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	return auth
}

func (auth Authority) client() (myce.Client, error) {
	if auth.Token == "" {
		auth.Token = os.Getenv("MYCE_TOKEN")
	}
	return runClient(auth.Config, auth.Joining, auth.Address, auth.Token)
}

func (a CLI) connect(auth Authority) (Connection, error) {
	if auth.Token == "" {
		auth.Token = os.Getenv("MYCE_TOKEN")
	}
	return a.Open(auth)
}

func (c Connection) close() {
	if c.HTTP != nil {
		c.HTTP.CloseIdleConnections()
	}
}

type ExitError struct {
	Code  int
	Cause error
}

func (e *ExitError) Error() string           { return e.Cause.Error() }
func (e *ExitError) ExitCode() int           { return e.Code }
func (e *ExitError) Unwrap() error           { return e.Cause }
func failure(code int, message string) error { return &ExitError{code, errors.New(message)} }

func (a CLI) Dispatch(ctx context.Context, name string, args []string) (bool, error) {
	var command func(context.Context, []string) error
	switch name {
	case "status":
		command = a.status
	case "wait":
		command = a.wait
	case "submit":
		command = a.submit
	case "cancel":
		command = a.cancel
	case "leave":
		command = a.leave
	case "result":
		command = a.result
	case "pause", "resume":
		return true, a.pause(ctx, name, args)
	case "usage":
		command = a.usage
	case "efficiency":
		command = a.efficiency
	case "ledger":
		command = a.ledger
	case "logs":
		command = a.logs
	case "host":
		command = a.host
	case "reserve":
		command = a.reserve
	case "exclude":
		command = a.exclude
	case "policy":
		command = a.policy
	case "version":
		command = a.version
	case "release":
		command = a.release
	case "run":
		command = a.run
	default:
		return false, nil
	}
	return true, command(ctx, args)
}
