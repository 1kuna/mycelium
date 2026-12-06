package myce

import (
	"context"
	"os"
	"syscall"
)

func (c Client) uploadOutputFile(ctx context.Context, path string, ref FileRef) error {
	if ref.SizeBytes > fileUploadChunkSize {
		return c.uploadPath(ctx, path, ref, "")
	}
	if err := ref.Validate(); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	return c.uploadOutputFileReader(ctx, f, ref, "")
}
