package cli

import (
	"context"
	"fmt"

	"mycelium/internal/authoring"
)

func (a CLI) submit(ctx context.Context, args []string) error {
	f, auth := a.flags("submit")
	files := f.String("files-from", "", "upload declared inputs from this directory")
	if err := parsePositionals(f, args, 1, "usage: myce submit job.yaml"); err != nil {
		return err
	}
	spec, err := authoring.ReadJobSpec(f.Arg(0))
	if err != nil {
		return err
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	if *files != "" {
		if err := c.StageLocalInputs(ctx, &spec, *files); err != nil {
			return err
		}
	}
	job, err := c.Submit(ctx, spec)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(a.Out, job.ID)
	return err
}
