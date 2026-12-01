package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
)

func (c Client) UploadLocalFile(ctx context.Context, path string) (FileRef, error) {
	ref, err := IdentifyFile(path)
	if err != nil {
		return FileRef{}, err
	}
	return ref, c.UploadFile(ctx, path, ref)
}

// DownloadNewFile resumes a verified download and publishes it under an unused name.
func (c Client) DownloadNewFile(ctx context.Context, ref FileRef, dest string) error {
	if _, err := os.Lstat(dest); err == nil {
		return errors.New("destination exists")
	} else if !os.IsNotExist(err) {
		return err
	}
	partial := dest + ".myce-partial"
	if err := c.DownloadFile(ctx, ref, partial); err != nil {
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
}

func ReadFileReleasePlan(path string) (FileReleasePlan, error) {
	var plan FileReleasePlan
	file, err := os.Open(path)
	if err != nil {
		return plan, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&plan); err != nil {
		return plan, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return plan, errors.New("expected one release plan")
	}
	return plan, nil
}
