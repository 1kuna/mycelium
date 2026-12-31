// Package cli dispatches myce commands. Package author prepares job
// submissions and package client communicates with the queue.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// Version is this binary's release, set by the build.
var Version = "dev"

const usage = `Usage: myce COMMAND [options]

  join     Lend this machine
  leave    Stop lending this machine
  init     Create a project entry
  portability --all --summary   Check every entry against the fleet
  run --resolve --entry NAME    Explain target eligibility
  run      Run a command or saved entry
  submit   Queue a job YAML and print its ID
  priority Change a live job’s priority
  status   Snapshot of jobs and machines
  watch    See your computers work, live, in a browser
  health   See what would let each machine take more work
  wait     Get job outcomes without polling (optional --out DIR)
  result   Get job outputs
  cancel   Cancel a job
  quiet    Slow submissions from here for a while
  feedback Report private workflow feedback

To add a computer, run myce attach and paste its line there.
Run myce COMMAND --help for command options.`

type stdio struct {
	in       io.Reader
	out, err io.Writer
}

type command func(ctx context.Context, s stdio, args []string) error

var commands map[string]command

func init() {
	commands = map[string]command{
		"run": run, "submit": submit, "status": status, "watch": watch, "health": health, "wait": wait, "result": result, "logs": logs,
		"priority": priority, "pause": pause, "resume": resume, "cancel": cancel, "notify": notify, "file": file, "quiet": quiet,
		"host": host, "policy": policy, "parity": parity, "spec": spec, "portability": portability,
		"feedback": feedbackCmd, "init": initCmd, "version": version, "skill": skill, "extension": extension,
	}
}

// Main runs one myce command and returns its exit code.
func Main(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := author.CleanupReceipts(); err != nil {
		fmt.Fprintln(stderr, "receipt cleanup:", redact(err.Error()))
	}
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
	ctx, stop := signalContext()
	defer stop()
	err := cmd(ctx, stdio{stdin, stdout, stderr}, args[1:])
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintln(stderr, redact(err.Error()))
	return exitCode(err)
}

// signalCause is the context cause when a signal ended the command.
type signalCause struct{ os.Signal }

func (s signalCause) Error() string { return "received " + s.Signal.String() }

// signalContext ends on SIGINT or SIGTERM and records which one as its cause.
func signalContext() (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(context.Background())
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case sig := <-ch:
			cancel(signalCause{sig})
		case <-ctx.Done():
		}
	}()
	return ctx, func() { signal.Stop(ch); cancel(nil) }
}

// userInterrupted reports whether the user pressed Ctrl-C (SIGINT). A
// SIGTERM, a lost connection or an unreachable queue is not an interrupt.
func userInterrupted(ctx context.Context) bool {
	var s signalCause
	return errors.As(context.Cause(ctx), &s) && s.Signal == os.Interrupt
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

// exitCode is the error's typed exit status (this package's, or an
// authoring refusal's), else 1.
func exitCode(err error) int {
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}
	return 1
}

func (e *exitError) ExitCode() int { return e.code }

// redact hides every credential this process could know.
func redact(s string) string {
	used, _ := tokenInUse.Load().(string)
	for _, t := range []string{os.Getenv(contract.EnvToken), used} {
		if t != "" {
			s = strings.ReplaceAll(s, t, "[redacted]")
		}
	}
	return s
}

// Main can run concurrently in one process (scenario tests do).
var tokenInUse atomic.Value

// authority is where a queue command connects and with what credential.
type authority struct {
	config, queue, token, joining string
	err                           io.Writer // queue notices; quiet options discard it
	slowed                        io.Writer // why myce quiet slows an upload, whatever the options
	client                        func() (*client.Client, error)
}

func newFlags(s stdio, name string) (*flag.FlagSet, *authority) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	f.SetOutput(s.err)
	a := &authority{err: s.err, slowed: s.err}
	// Credential checks and every request in one invocation must agree,
	// even if the caller's joining file changes while freezing inputs.
	a.client = sync.OnceValues(a.resolve)
	f.StringVar(&a.config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&a.queue, "queue", os.Getenv(contract.EnvQueue), "queue address (default: installed config)")
	f.StringVar(&a.token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	f.StringVar(&a.joining, "joining-file", os.Getenv(contract.EnvJoin), "private pinned joining authority")
	return f, a
}

type recoveryOptionsKey struct{}

type recoveryOptions struct {
	flags     *flag.FlagSet
	authority *authority
	waitArgs  []string
}

func withRecoveryFlags(ctx context.Context, f *flag.FlagSet, a *authority, waitArgs ...string) context.Context {
	return context.WithValue(ctx, recoveryOptionsKey{}, recoveryOptions{f, a, waitArgs})
}

func recoveryFor(ctx context.Context) recoveryOptions {
	options, _ := ctx.Value(recoveryOptionsKey{}).(recoveryOptions)
	return options
}

func (options recoveryOptions) repeatableAuthority() bool {
	f := options.flags
	if f == nil {
		return true
	}
	if isSet(f, "token") && f.Lookup("token").Value.String() != "" {
		return false
	}
	if isSet(f, "queue") {
		queue, err := url.Parse(f.Lookup("queue").Value.String())
		return err == nil && queue.User == nil && !queue.ForceQuery && queue.RawQuery == "" && queue.Fragment == ""
	}
	return true
}

// render checks raw arguments before shell quoting can split a credential.
func (options recoveryOptions) render(args []string) string {
	var redactEffective func(string) string
	if a := options.authority; a != nil {
		c, err := a.client()
		if err == nil {
			redactEffective = c.Redact
		} else if a.config != "" || a.joining != "" {
			return ""
		}
	}
	if slices.ContainsFunc(args, func(arg string) bool {
		return redact(arg) != arg || redactEffective != nil && redactEffective(arg) != arg
	}) {
		return ""
	}
	return shellWords(args)
}

// connectionCommand repeats explicit authority options across subcommands.
func connectionCommand(ctx context.Context, args ...string) string {
	options := recoveryFor(ctx)
	if !options.repeatableAuthority() {
		return ""
	}
	if f := options.flags; f != nil {
		args = slices.Clone(args)
		for _, option := range []string{"queue", "config", "joining-file"} {
			if isSet(f, option) {
				args = append(args, "--"+option, f.Lookup(option).Value.String())
			}
		}
	}
	return options.render(args)
}

func recoveryCommand(ctx context.Context, args ...string) string {
	if command := connectionCommand(ctx, args...); command != "" {
		return command
	}
	if command := recoveryFor(ctx).render(args); command != "" {
		return command + " with the same queue and authentication options"
	}
	return "the corresponding command with the same queue and authentication options"
}

func (a *authority) resolve() (*client.Client, error) {
	token := cmpOr(a.token, os.Getenv(contract.EnvToken))
	if os.Getenv(contract.EnvDevSessionRoot) != "" && a.config == "" && a.joining == "" && (a.queue == "" || token == "") {
		return nil, errors.New("incomplete dev session, run the command inside myce dev")
	}
	c, err := client.Resolve(a.config, client.Config{Queue: a.queue, Token: token, JoiningFile: a.joining, RetryOutput: a.err, SlowedOutput: a.slowed})
	if err == nil {
		if token != "" {
			tokenInUse.Store(token)
		}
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
