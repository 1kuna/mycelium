package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"

	"mycelium/internal/myce"
)

func fileCommand(args []string) error {
	const usage = "usage: myce file put [flags] FILE | get [flags] SHA256 DEST | holdings --project PROJECT | release plan|apply|claim"
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "holdings":
		return fileHoldingsCommand(context.Background(), args[1:], os.Stdout)
	case "release":
		return fileReleaseCommand(context.Background(), args[1:], os.Stdout)
	case "put", "get":
	default:
		return fmt.Errorf("unknown file command %q\n%s", args[0], usage)
	}
	f := flag.NewFlagSet("file "+args[0], flag.ContinueOnError)
	authority := installedClientFlags(f)
	size := f.Int64("size-bytes", -1, "expected file byte count for get")
	project := f.String("project", "", "project attribution for put (required when file-store quotas or reservations are configured)")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	c, err := authority.client()
	if err != nil {
		return err
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	ctx := context.Background()
	if *project != "" {
		ctx = myce.WithFileStoreSubmission(ctx, myce.Spec{Project: *project})
	}
	switch args[0] {
	case "put":
		if f.NArg() != 1 {
			return errors.New("put requires one file")
		}
		ref, err := c.UploadLocalFile(ctx, f.Arg(0))
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(ref)
	case "get":
		if f.NArg() != 2 || *size < 0 {
			return errors.New("get requires --size-bytes, SHA256 and a new destination")
		}
		return c.DownloadNewFile(ctx, myce.FileRef{SHA256: f.Arg(0), SizeBytes: *size}, f.Arg(1))
	}
	return errors.New(usage)
}

func fileHoldingsCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("file holdings", flag.ContinueOnError)
	authority := installedClientFlags(f)
	project := f.String("project", "", "project attribution")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *project == "" || f.NArg() != 0 {
		return errors.New("holdings requires --project")
	}
	c, err := authority.client()
	if err != nil {
		return err
	}
	if c.HTTP != nil {
		defer c.HTTP.CloseIdleConnections()
	}
	var report myce.ProjectFileHoldings
	if err := c.Call(ctx, "GET", "/api/files/holdings?"+url.Values{"project": {*project}}.Encode(), nil, &report); err != nil {
		return err
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}
