package myce

import (
	"context"
	"io"
)

func (c Client) uploadOutputFileReader(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string) error {
	return c.uploadFileReader(ctx, f, ref, purpose)
}
