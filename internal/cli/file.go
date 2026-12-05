package cli

import (
	"context"
	"encoding/json"
	"errors"

	"mycelium/internal/myce"
)

func (a CLI) file(ctx context.Context, args []string) error {
	const usage = "usage: myce file put [flags] FILE | get [flags] SHA256 DEST"
	if len(args) == 0 {
		return errors.New(usage)
	}
	action := args[0]
	f, authority := a.flags("file " + action)
	size := f.Int64("size-bytes", -1, "expected file byte count for get")
	project := f.String("project", "", "project the put belongs to")
	count := 1
	switch action {
	case "put":
	case "get":
		count = 2
	default:
		return unknownCommand("file " + action)
	}
	if err := parseExactArgs(f, args[1:], count, usage); err != nil {
		return err
	}
	if action == "get" && *size < 0 {
		return errors.New("get requires --size-bytes, SHA256 and a new destination")
	}
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	if action == "get" {
		return c.DownloadNewFile(ctx, myce.FileRef{SHA256: f.Arg(0), SizeBytes: *size}, f.Arg(1))
	}
	if *project != "" {
		ctx = myce.WithFileStoreSubmission(ctx, myce.Spec{Project: *project})
	}
	ref, err := c.UploadLocalFile(ctx, f.Arg(0))
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(ref)
}
