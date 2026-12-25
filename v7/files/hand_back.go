package files

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

// HandBack sends every file in the store at root, which nobody has open, to the
// queue, and deletes the store here. Neither a damaged file nor an upload that
// never ended is of use to anyone.
func HandBack(ctx context.Context, root string, to contract.Transfer) error {
	wheels, err := filepath.Glob(filepath.Join(root, wheelsFolder, "*", "*"))
	if err != nil {
		return err
	}
	for _, path := range wheels {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		scope := filepath.Base(filepath.Dir(path))
		_, err = to.(*transfer).putWheel(ctx, func(sha string) string { return projectWheelsPath + scope + "/" + sha }, f)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	paths, err := filepath.Glob(filepath.Join(root, "blobs", "??", "*"))
	if err != nil {
		return err
	}
	for _, path := range paths {
		if strings.HasSuffix(path, ".expired") {
			continue
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, err = to.Put(ctx, f)
		f.Close()
		var api *contract.APIError
		if gone := errors.As(err, &api) && api.Status == http.StatusGone; err != nil && !gone {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	for _, dir := range []string{"blobs", wheelsFolder, "uploads", "tmp"} {
		err = errors.Join(err, os.RemoveAll(filepath.Join(root, dir)))
	}
	return err
}
