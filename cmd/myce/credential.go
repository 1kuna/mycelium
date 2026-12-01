package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"strings"

	"mycelium/internal/myce"
)

func credentialCommand(ctx context.Context, args []string, out io.Writer) error {
	const usage = "usage: myce credential issue --project PROJECT --capabilities read,control --out FILE | revoke ID"
	if len(args) == 0 {
		return errors.New(usage)
	}
	f := flag.NewFlagSet("credential "+args[0], flag.ContinueOnError)
	authority := installedClientFlags(f)
	switch args[0] {
	case "issue":
		project := f.String("project", "", "project to authorize")
		capabilities := f.String("capabilities", "", "comma-separated read, control")
		path := f.String("out", "", "new private file for the credential")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if *project == "" || *capabilities == "" || *path == "" || f.NArg() != 0 {
			return errors.New(usage)
		}
		client, err := authority.client()
		if err != nil {
			return err
		}
		id, err := client.IssueCredentialFile(ctx, myce.QueueCredentialRequest{
			Project: *project, Capabilities: strings.Split(*capabilities, ","),
		}, *path)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(struct {
			ID string `json:"id"`
		}{id})
	case "revoke":
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 1 || !myce.ValidQueueCredentialID(f.Arg(0)) {
			return errors.New(usage)
		}
		client, err := authority.client()
		if err != nil {
			return err
		}
		return client.Call(ctx, http.MethodDelete, "/api/credentials/"+f.Arg(0), nil, nil)
	default:
		return errors.New(usage)
	}
}
