package cli

import (
	"context"
	"errors"
	"fmt"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func (a CLI) submit(ctx context.Context, args []string) error {
	f, auth := a.flags("submit")
	files := f.String("files-from", "", "upload declared inputs from this directory")
	notify := completionTargetFlag(f)
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce submit [--notify TARGET] job.yaml")
	}
	ctx, err := bindCompletionTarget(ctx, *notify)
	if err != nil {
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
	if advice := myce.DeadlineGuidanceText(job); advice != "" {
		fmt.Fprintln(a.Err, advice)
	}
	for _, warning := range myce.CheckpointInputAdvisories(job) {
		fmt.Fprintln(a.Err, "checkpoint input advisory:", warning)
	}
	_, err = fmt.Fprintln(a.Out, job.ID)
	return err
}
