// Package cli implements the queue-facing commands of the myce binary.
package cli

import (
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
	In       io.Reader
	Out, Err io.Writer

	parentPID   int
	localStatus bool
}

func (a CLI) flags(name string) (*flag.FlagSet, *Authority) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(a.Err)
	return f, bindAuthority(f)
}

func bindAuthority(f *flag.FlagSet) *Authority {
	return bindAuthorityFlags(f, os.Getenv("MYCE_JOINING_FILE"), os.Getenv("MYCE_QUEUE"))
}

func bindAuthorityFlags(f *flag.FlagSet, joining, address string) *Authority {
	auth := new(Authority)
	f.StringVar(&auth.Config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&auth.Joining, "joining-file", joining, "private pinned joining authority")
	f.StringVar(&auth.Address, "queue", address, "queue address (default: installed config)")
	f.StringVar(&auth.Token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	return auth
}

func (auth Authority) client() (myce.Client, error) {
	if auth.Token == "" {
		auth.Token = os.Getenv("MYCE_TOKEN")
	}
	authority := myce.ClientAuthority{Config: auth.Config, Joining: auth.Joining}
	return authority.Client(auth.Address, auth.Token)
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
