package cli

import (
	"context"
	"errors"
	"net/url"
)

func (a CLI) environment(ctx context.Context, args []string) error {
	const usage = "usage: myce env list | get [options] NAME"
	if len(args) == 0 {
		return errors.New(usage)
	}
	action := args[0]
	f, authority := a.flags("env " + action)
	count := 0
	switch action {
	case "list":
	case "get":
		count = 1
	default:
		return unknownCommand("env " + action)
	}
	if err := parseExactArgs(f, args[1:], count, usage); err != nil {
		return err
	}
	path := "/api/environments"
	if action == "get" {
		path += "/" + url.PathEscape(f.Arg(0))
	}
	return a.call(ctx, authority, "GET", path, nil)
}
