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
// queue and deletes it here.
func HandBack(ctx context.Context, root string, to contract.Transfer) error {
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
		ref, err := to.Put(ctx, f)
		f.Close()
		var api *contract.APIError
		if gone := errors.As(err, &api) && api.Status == http.StatusGone; err != nil && !gone {
			return err
		}
		if err == nil && ref.SHA256 != filepath.Base(path) {
			continue // damaged here: the queue has another file now, and this name still waits
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}
