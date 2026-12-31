package files

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

// handsBack marks a request that hands back what its sender took in while it
// ran the queue. The sender deletes a file once it is told that the file is
// there.
const handsBack = "Mycelium-Hands-Back"

// HandBack sends the files in the store at root, which nobody has open, to the
// queue, and deletes them here. If another machine runs it than its home, files
// that may not be kept there stay here until they are on the NAS or home is
// back, and the error counts them. A damaged file or an upload that never ended
// is of no use to anyone.
func HandBack(ctx context.Context, root string, to contract.Transfer) error {
	t := to.(*transfer)
	t.handsBack = true
	stay, why := 0, error(nil)
	for _, pattern := range []string{filepath.Join(wheelsFolder, "*", "*"), filepath.Join("blobs", "??", "*")} {
		paths, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil {
			return err
		}
		for _, path := range paths {
			err := t.handBack(ctx, root, path)
			if err == nil {
				err = os.Remove(path)
			}
			if err == nil {
				continue
			}
			if _, silent := errors.AsType[*url.Error](err); silent || errors.Is(err, errStalled) || ctx.Err() != nil {
				return err
			}
			stay, why = stay+1, cmp.Or(why, err)
		}
	}
	dirs := []string{"uploads", "tmp"}
	if stay == 0 {
		dirs = append(dirs, "blobs", wheelsFolder)
	} else {
		why = fmt.Errorf("%d files wait for the queue's home or its network storage: %w", stay, why)
	}
	for _, dir := range dirs {
		why = errors.Join(why, os.RemoveAll(filepath.Join(root, dir)))
	}
	return why
}

// handBack returns once the file is in the queue's store, or of no use.
func (t *transfer) handBack(ctx context.Context, root, file string) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	ref, err := hashReader(f)
	if err != nil {
		return err
	}
	wheel := strings.HasPrefix(file, filepath.Join(root, wheelsFolder)+string(filepath.Separator))
	if ref.SHA256 != filepath.Base(file) || wheel && ref.SizeBytes == 0 {
		return nil // damaged, or expired
	}
	if !wheel {
		err = t.putRef(ctx, f, ref, false)
	} else {
		_, err = t.putWheel(ctx, func(sha string) string { return projectWheelsPath + filepath.Base(filepath.Dir(file)) + "/" + sha }, f)
	}
	var api *contract.APIError
	if errors.As(err, &api) && api.Status == http.StatusGone {
		return nil
	}
	return err
}

// takeBack stands before the routes that hand back uses. Only the queue's home
// takes everything. Elsewhere, a file stays with its sender unless its owners
// let this machine keep it, or the NAS has it already.
func (s *Store) takeBack(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.mayStay == nil || r.Header.Get(handsBack) == "" {
			next.ServeHTTP(w, r)
			return
		}
		sha, scope := path.Base(r.URL.Path), ""
		if ref, ok := declared(r); ok {
			sha = ref.SHA256
		} else if in, wheel := strings.CutPrefix(path.Dir(r.URL.Path)+"/", projectWheelsPath); wheel {
			scope = strings.TrimSuffix(in, "/")
		}
		owners, err := s.whose(sha, scope)
		if err != nil {
			writeFailure(w, err)
			return
		}
		if len(owners) != 0 && s.mayStay(owners) {
			next.ServeHTTP(w, r)
			return
		}
		f, err := s.onNAS(r.Context(), sha, scope)
		if err != nil || f == nil {
			writeError(w, http.StatusForbidden, contract.CodeFileStaysHome, "only the queue's home or its network storage may keep this file")
			return
		}
		defer f.Close()
		if scope != "" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		info, err := f.Stat()
		if err != nil {
			writeFailure(w, err)
			return
		}
		w.Header().Set("ETag", `"`+sha+`"`)
		w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	})
}

// onNAS flushes and reads back the share's copy before the sender deletes its own.
func (s *Store) onNAS(ctx context.Context, sha, scope string) (*os.File, error) {
	if s.cold == nil {
		return nil, nil
	}
	file := blobFile(contract.FileRef{SHA256: sha})
	if scope != "" {
		file = wheelFile(filepath.Join(wheelsFolder, scope, sha), 0)
	}
	good, _ := s.cold.copies.cold(file.key())
	if !good.checked {
		return nil, nil
	}
	file.SizeBytes = good.info.Size()
	root, err := s.cold.open()
	if err != nil {
		return nil, err
	}
	defer root.Close()
	verified, err := s.cold.readCopy(ctx, root, file, nil, false)
	if err != nil {
		return nil, err
	}
	if err := s.cold.checkVolume(root); err != nil {
		return nil, err
	}
	f, err := root.Open(file.path())
	if err != nil {
		return nil, err
	}
	if info, err := f.Stat(); err != nil || !sameCopy(verified, info) {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}
