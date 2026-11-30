package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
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
		return issueCredentialFile(ctx, client, myce.QueueCredentialRequest{
			Project: *project, Capabilities: strings.Split(*capabilities, ","),
		}, *path, out)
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

func issueCredentialFile(ctx context.Context, client myce.Client, request myce.QueueCredentialRequest, path string, out io.Writer) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("cannot create private credential output: %w", err)
	}
	var issue myce.QueueCredentialIssue
	if err := client.Call(ctx, http.MethodPost, "/api/credentials", request, &issue); err != nil {
		return errors.Join(err, file.Close(), os.Remove(path))
	}
	if !myce.ValidQueueCredentialID(issue.ID) || !myce.IsScopedQueueCredential(issue.Token) {
		return errors.Join(errors.New("invalid queue credential receipt"), file.Close(), os.Remove(path))
	}
	_, err = io.WriteString(file, issue.Token+"\n")
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return errors.Join(fmt.Errorf("cannot save credential. Revoke ID %s", issue.ID), os.Remove(path))
	}
	return json.NewEncoder(out).Encode(struct {
		ID string `json:"id"`
	}{issue.ID})
}
