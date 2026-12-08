// Package cli is the myce command line for consumers and operators. Each
// queue command parses its flags, makes its calls through package client
// and prints the result. Stdout, flags and exit codes are r6.77's; stderr
// may say less. The fleet token is never printed.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// Version is this binary's release, set by the build.
var Version = "dev"

// Author is package author's surface. v7/cmd sets Authoring to the real
// functions; the cli only calls them.
type Author struct {
	Entry   func(ctx context.Context, adapterPath, entry string, o contract.Overrides) (contract.Submission, error)
	Batch   func(path string) (contract.Submission, error)
	Command func(o contract.Overrides, cmd []string, gpu string, cpu int, project, class, name string) (contract.Spec, error)
	Init    func(dir string, o InitOptions) error
	Smoke   func(ctx context.Context, adapterPath, entry, packageCache string, cmd []string) error
	Check   func(path, entry string) error
}

// InitOptions mirrors author.InitOptions.
type InitOptions struct {
	Entry, Lock, Python string
	Resumable           bool
	Outputs             []string
	Command             []string
}

var Authoring Author

const usage = `Usage: myce COMMAND [options]

  join     Lend this machine
  leave    Stop lending this machine
  run      Run a job
  status   See jobs and machines
  wait     Wait for a job
  result   Get job outputs
  cancel   Cancel a job

To add a machine, run myce invite and paste its output there.
Run myce COMMAND --help for command options.`

type stdio struct {
	in       io.Reader
	out, err io.Writer
}

type command func(ctx context.Context, s stdio, args []string) error

var commands map[string]command

func init() {
	commands = map[string]command{
		"run": run, "submit": submit, "status": status, "wait": wait, "result": result, "logs": logs,
		"pause": pause, "resume": resume, "cancel": cancel, "notify": notify, "file": file,
		"host": host, "policy": policy, "parity": parity, "spec": spec, "portability": portability,
		"init": initCmd, "version": version, "skill": skill,
	}
}

// Main runs one myce command and returns its exit code.
func Main(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usage)
		return 1
	}
	name := args[0]
	if name == "help" || name == "--help" || name == "-h" {
		fmt.Fprintln(stdout, usage)
		return 0
	}
	if name == "--version" || name == "-v" {
		name = "version"
	}
	cmd, ok := commands[name]
	if !ok {
		fmt.Fprintf(stderr, "unknown command %q\n%s\n", name, usage)
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := cmd(ctx, stdio{stdin, stdout, stderr}, args[1:])
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintln(stderr, redact(err.Error()))
	return exitCode(err)
}

// exitError carries an exit code other than 1.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }
func (e *exitError) Unwrap() error { return e.err }

func fail(code int, format string, a ...any) error {
	return &exitError{code, fmt.Errorf(format, a...)}
}

func exitCode(err error) int {
	var e *exitError
	if errors.As(err, &e) {
		return e.code
	}
	return 1
}

// redact hides every credential this process could know.
func redact(s string) string {
	for _, t := range []string{os.Getenv(contract.EnvToken), tokenInUse} {
		if t != "" {
			s = strings.ReplaceAll(s, t, "[redacted]")
		}
	}
	return s
}

var tokenInUse string

// authority is where a queue command connects and with what credential.
type authority struct{ config, queue, token, joining string }

func newFlags(s stdio, name string) (*flag.FlagSet, *authority) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(s.err)
	a := new(authority)
	f.StringVar(&a.config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&a.queue, "queue", os.Getenv(contract.EnvQueue), "queue address (default: installed config)")
	f.StringVar(&a.token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	f.StringVar(&a.joining, "joining-file", os.Getenv(contract.EnvJoin), "private pinned joining authority")
	return f, a
}

func (a *authority) client() (*client.Client, error) {
	token := cmpOr(a.token, os.Getenv(contract.EnvToken))
	c, err := client.Resolve(a.config, client.Config{Queue: a.queue, Token: token, JoiningFile: a.joining})
	if err == nil {
		tokenInUse = cmpOr(token, tokenInUse)
	}
	return c, err
}

// parseMixed accepts positionals and options in either order; a standalone
// -- ends option parsing.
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
		opt := f.Lookup(name)
		if opt == nil {
			return f.Parse(options)
		}
		b, isBool := opt.Value.(interface{ IsBoolFlag() bool })
		if inline || isBool && b.IsBoolFlag() || i+1 == len(args) {
			continue
		}
		i++
		options = append(options, args[i])
	}
	if len(positional) > 0 {
		options = append(append(options, "--"), positional...)
	}
	return f.Parse(options)
}

func positionals(f *flag.FlagSet, args []string, n int, usage string) error {
	if err := parseMixed(f, args); err != nil {
		return err
	}
	if f.NArg() != n {
		return errors.New(usage)
	}
	return nil
}

func isSet(f *flag.FlagSet, name string) bool {
	set := false
	f.Visit(func(o *flag.Flag) { set = set || o.Name == name })
	return set
}

func explicit(f *flag.FlagSet, name string, v *string) *string {
	if isSet(f, name) {
		return v
	}
	return nil
}

func printJSON(w io.Writer, v any) error { return json.NewEncoder(w).Encode(v) }

// printRaw prints a reply body as one line, as r6.77 did.
func printRaw(w io.Writer, raw []byte) error {
	raw = []byte(strings.TrimRight(string(raw), "\n"))
	_, err := fmt.Fprintf(w, "%s\n", raw)
	return err
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
