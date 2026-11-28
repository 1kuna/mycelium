package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"

	"mycelium/internal/myce"
)

func filePinCommand(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: myce file pin create REQUEST.json | status --project PROJECT PIN_ID | release --project PROJECT PIN_ID")
	}
	action := args[0]
	f := flag.NewFlagSet("file pin "+action, flag.ContinueOnError)
	authority := installedClientFlags(f)
	project := f.String("project", "", "project for status or release")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	var method, path string
	var body any
	switch action {
	case "create":
		if f.NArg() != 1 || *project != "" {
			return errors.New("pin create requires one request JSON file containing the project")
		}
		data, err := os.ReadFile(f.Arg(0))
		if err != nil {
			return err
		}
		var request myce.FileRetryPinRequest
		if err := json.Unmarshal(data, &request); err != nil {
			return err
		}
		method, path, body = http.MethodPost, "/api/files/pins", request
	case "status", "release":
		if f.NArg() != 1 || *project == "" {
			return fmt.Errorf("pin %s requires --project and one pin ID", action)
		}
		method = http.MethodGet
		if action == "release" {
			method = http.MethodDelete
		}
		path = "/api/files/pins/" + url.PathEscape(f.Arg(0)) + "?" + url.Values{"project": {*project}}.Encode()
	default:
		return fmt.Errorf("unknown file pin command %q", action)
	}
	c, err := authority.client()
	if err != nil {
		return err
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	var result myce.FileRetryPinStatus
	if err := c.Call(ctx, method, path, body, &result); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
