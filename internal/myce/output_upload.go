package myce

import (
	"context"
	"io"
)

func (c Client) uploadOutputFileReader(ctx context.Context, f io.ReadSeeker, ref FileRef, purpose string) error {
	if ref.SizeBytes > fileUploadChunkSize {
		return c.uploadFileReader(ctx, f, ref, purpose)
	}
	c.uploadTiming = &uploadTiming{}
	if c.publication != nil {
		c.uploadTiming = &c.publication.timing
	}
	return c.sendFileAttempt(ctx, f, ref, purpose, true)
}
