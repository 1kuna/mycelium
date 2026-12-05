package cli

import (
	"errors"
	"flag"
	"strings"
)

func parseExactArgs(f *flag.FlagSet, args []string, count int, usage string) error {
	return checkArgs(f, count, usage, f.Parse(args))
}

func parsePositionals(f *flag.FlagSet, args []string, count int, usage string) error {
	return checkArgs(f, count, usage, ParseFlags(f, args))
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

// ParseFlags accepts job selectors and options in either order. The FlagSet still owns
// option values, validation and help. A standalone -- ends option parsing.
func ParseFlags(f *flag.FlagSet, args []string) error {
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
		name, _, inline := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"), "=")
		option := f.Lookup(name)
		if option == nil || name == "" || name[0] == '-' {
			return f.Parse(options)
		}
		boolean, isBool := option.Value.(interface{ IsBoolFlag() bool })
		if inline || isBool && boolean.IsBoolFlag() {
			continue
		}
		if i+1 == len(args) {
			return f.Parse(options)
		}
		i++
		options = append(options, args[i])
	}
	if len(positional) != 0 {
		options = append(options, "--")
		options = append(options, positional...)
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
