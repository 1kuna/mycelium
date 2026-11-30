package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/url"

	"mycelium/internal/myce"
)

func environmentCommand(ctx context.Context, args []string, out io.Writer) error {
	const usage = "usage: myce env list | get [options] NAME"
	if len(args) == 0 || args[0] != "list" && args[0] != "get" {
		return errors.New(usage)
	}
	f := flag.NewFlagSet("env "+args[0], flag.ContinueOnError)
	authority := installedClientFlags(f)
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if args[0] == "list" && f.NArg() != 0 || args[0] == "get" && f.NArg() != 1 {
		return errors.New(usage)
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	if client.HTTP != nil {
		defer client.HTTP.CloseIdleConnections()
	}
	if args[0] == "get" {
		var entry myce.EnvironmentEntry
		if err := client.Call(ctx, "GET", "/api/environments/"+url.PathEscape(f.Arg(0)), nil, &entry); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(entry)
	}
	var entries []myce.EnvironmentEntry
	if err := client.Call(ctx, "GET", "/api/environments", nil, &entries); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(entries)
}
