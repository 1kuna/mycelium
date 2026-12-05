package myce

import (
	"context"
	"time"
)

type StagedInput struct {
	Path, Name string
	Ref        FileRef
	Shared     bool
}

type InputImportProgress struct {
	Phase, Input string
	Started      time.Time
	Transfer     *InputImportTransfer
	Shared       bool
}

type InputImportTransfer struct {
	SizeBytes       int64  `json:"size_bytes"`
	ReadThrough     int64  `json:"read_through_bytes"`
	ConfirmedOffset *int64 `json:"confirmed_offset_bytes,omitempty"`
}

func (t *InputImportTransfer) observe(p JobInputUploadProgress) {
	t.ReadThrough = max(t.ReadThrough, p.ReadThrough)
	if p.ConfirmedOffset != nil {
		t.ConfirmedOffset = p.ConfirmedOffset
	}
}

// ImportStagedInputs preflights a submission and retries only incomplete
// uploads. Each upload keeps the file client's digest and offset checks.
func (c Client) ImportStagedInputs(ctx context.Context, spec Spec, inputs map[string]StagedInput, names string, retry func(InputImportProgress, error, time.Duration)) (InputImportProgress, error) {
	ctx = WithFileStoreSubmission(ctx, spec)
	progress := InputImportProgress{Phase: "preflight", Input: names, Started: time.Now()}
	for _, input := range inputs {
		progress.Shared = progress.Shared || input.Shared
	}
	preflightDone := false
	uploaded := map[string]bool{}
	var uploadName string
	err := c.retryOperation(ctx, func(attempt context.Context, one Client) error {
		if !preflightDone {
			if err := one.PreflightFileStore(attempt, spec.StoredInputFiles()); err != nil {
				return err
			}
			preflightDone = true
		}
		for name, input := range inputs {
			if uploaded[name] {
				continue
			}
			if progress.Transfer == nil || uploadName != name {
				uploadName = name
				progress = InputImportProgress{Phase: "upload", Input: input.Name, Started: time.Now(), Shared: input.Shared,
					Transfer: &InputImportTransfer{SizeBytes: input.Ref.SizeBytes}}
			}
			attempt := WithJobInputUploadProgress(attempt, progress.Transfer.observe)
			if err := one.UploadJobInput(attempt, input.Path, input.Ref); err != nil {
				return err
			}
			uploaded[name] = true
		}
		return nil
	}, func(err error) bool {
		if !preflightDone {
			return RetryStatusRead(err)
		}
		return retryFileUpload(err)
	}, func(cause error, delay time.Duration) {
		if retry != nil {
			retry(progress, cause, delay)
		}
	})
	return progress, err
}
