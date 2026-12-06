package authoring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"mycelium/internal/bytestore"
	"mycelium/internal/myce"
)

// SmokeEntry freezes the same bytes as run, entirely in private local scratch.
func SmokeEntry(ctx context.Context, adapter, entry, packageCache string, argv []string, out, errOut io.Writer) (smokeErr error) {
	p, root, data, err := ReadAdapterEntry(adapter, entry, nil)
	if err != nil {
		return err
	}
	if p.Native != nil {
		return errors.New("local smoke requires a plain-command adapter entry")
	}
	if p.Environment.Name != "" || filepath.IsAbs(p.Environment.LockFile) {
		return errors.New("local smoke requires a project-relative environment lock or installed tools")
	}
	if len(p.ModelSnapshots) != 0 {
		return errors.New("local smoke requires local inputs; model snapshots are resolved by workers")
	}
	for name, input := range p.SharedInputs {
		if input.Local == "" {
			return fmt.Errorf("shared input %q requires a local file for smoke", name)
		}
	}
	git, err := myce.OfflineCommand([]string{"git"})
	if err != nil {
		return err
	}
	ctx = bytestore.WithLocalSourceGit(ctx, git, []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "GIT_ALLOW_PROTOCOL=", "GIT_NO_LAZY_FETCH=1"})
	plan, err := PlanSubmission(ctx, root, p, data, nil, nil, SubmissionOverrides{})
	if err != nil {
		return err
	}
	key, err := plan.Identify(ctx, "")
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp("", "myce-smoke-")
	if err != nil {
		return err
	}
	defer func() { smokeErr = errors.Join(smokeErr, myce.RemoveOwnedTree(scratch)) }()
	stage := filepath.Join(scratch, "frozen")
	if err := os.Mkdir(stage, 0700); err != nil {
		return err
	}
	frozen, err := plan.Freeze(ctx, stage, key)
	if err != nil {
		return err
	}
	return myce.RunLocalSmoke(ctx, frozen.Spec, scratch, packageCache, func(ctx context.Context, key string, ref myce.FileRef, dest string) error {
		file, ok := frozen.Uploads[key]
		if !ok {
			return fmt.Errorf("no local bytes for %q", key)
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		return bytestore.FreezePath(ctx, filepath.Join(stage, file), dest, bytestore.Ref(ref))
	}, argv, out, errOut)
}
