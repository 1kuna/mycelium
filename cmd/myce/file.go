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
	"path/filepath"

	"mycelium/internal/myce"
)

func fileCommand(args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "checkpoint-owners":
			return checkpointOwnersCommand(context.Background(), args[1:], os.Stdout)
		case "checkpoint-report":
			return checkpointReportCommand(args[1:], os.Stdout)
		}
	}
	if len(args) > 0 && args[0] == "holdings" {
		return fileHoldingsCommand(context.Background(), args[1:], os.Stdout)
	}
	if len(args) > 0 && args[0] == "release" {
		return fileReleaseCommand(context.Background(), args[1:], os.Stdout)
	}
	if len(args) > 0 && args[0] == "pin" {
		return filePinCommand(context.Background(), args[1:], os.Stdout)
	}
	if len(args) == 0 {
		return errors.New("usage: myce file put [flags] FILE | get [flags] SHA256 DEST | holdings --project PROJECT | checkpoint-owners | checkpoint-report | release plan|apply | pin create|status|release")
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
		ref, err := myce.IdentifyFile(f.Arg(0))
		if err != nil {
			return err
		}
		if err = c.UploadFile(ctx, f.Arg(0), ref); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(ref)
	case "get":
		if f.NArg() != 2 || *size < 0 {
			return errors.New("get requires --size-bytes, SHA256 and a new destination")
		}
		dest := f.Arg(1)
		if _, err := os.Lstat(dest); err == nil {
			return errors.New("destination exists")
		} else if !os.IsNotExist(err) {
			return err
		}
		partial := dest + ".myce-partial"
		if err := c.DownloadFile(ctx, myce.FileRef{SHA256: f.Arg(0), SizeBytes: *size}, partial); err != nil {
			return err
		}
		if err := os.Link(partial, dest); err != nil {
			return err
		}
		if err := os.Remove(partial); err != nil {
			return err
		}
		dir, err := os.Open(filepath.Dir(dest))
		if err != nil {
			return err
		}
		return errors.Join(dir.Sync(), dir.Close())
	default:
		return fmt.Errorf("unknown file command %q", args[0])
	}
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

// Upload only the explicitly declared input mappings. The transmitted description
// contains relative job names and content identities, never local source paths.
func uploadJobInputs(ctx context.Context, c myce.Client, s *myce.Spec, root string) error {
	ctx = myce.WithFileStoreSubmission(ctx, *s)
	if len(s.Files) > 0 {
		return errors.New("files-from cannot be combined with files")
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return err
	}
	files := myce.FileManifest{}
	for name, source := range s.Inputs {
		if filepath.IsAbs(source) {
			return errors.New("input source must be relative")
		}
		p, err := filepath.EvalSymlinks(filepath.Join(resolved, source))
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(resolved, p)
		if err != nil || relative == ".." || len(relative) > 3 && relative[:3] == "../" {
			return errors.New("input escapes files-from folder")
		}
		ref, err := myce.IdentifyFile(p)
		if err != nil {
			return err
		}
		if err = c.UploadJobInput(ctx, p, ref); err != nil {
			return err
		}
		files[name] = ref
	}
	s.Files = files
	s.Inputs = nil
	return nil
}
