package cli

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"mycelium/internal/myce"
)

func (a CLI) submit(ctx context.Context, args []string) error {
	f, auth := a.flags("submit")
	files := f.String("files-from", "", "upload declared inputs from this directory")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce submit job.yaml")
	}
	spec, err := a.ReadSpec(f.Arg(0))
	if err != nil {
		return err
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	if *files != "" {
		if err := uploadInputs(ctx, c.Client, &spec, *files); err != nil {
			return err
		}
	}
	for _, advice := range myce.PlacementAdvisories(spec, spec.RequirementReasons) {
		fmt.Fprintln(a.Err, "placement advisory:", advice)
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

// Upload only the explicitly declared input mappings. The transmitted description
// contains relative job names and content identities, never local source paths.
func uploadInputs(ctx context.Context, c myce.Client, s *myce.Spec, root string) error {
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
