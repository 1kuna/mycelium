package myce

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// ResultError gives shell consumers a stable failure code while preserving the cause.
type ResultError struct {
	Code  string
	Err   error
	token string
}

func (e *ResultError) Error() string {
	if e.token == "" {
		return e.Code + ": " + e.Err.Error()
	}
	return strings.ReplaceAll(e.Code+": "+e.Err.Error(), e.token, "[redacted]")
}
func (e *ResultError) Unwrap() error { return e.Err }

// NewResultError keeps authority material out of terminal diagnostics.
func NewResultError(code string, err error, token string) *ResultError {
	return &ResultError{Code: code, Err: err, token: token}
}

// FetchJobResultWithRetry retries transient failures during verified retrieval.
func (c Client) FetchJobResultWithRetry(ctx context.Context, id, out string, attempt int, recovered string, notice func(id, state string), retry func(error, time.Duration)) error {
	return c.RetryTransient(ctx, func(ctx context.Context, one Client) error {
		return one.FetchJobResult(ctx, id, out, attempt, recovered, notice)
	}, retry)
}

// FetchJobResult verifies and retrieves the selected result set, then collects completion.
func (c Client) FetchJobResult(ctx context.Context, id, out string, attempt int, recovered string, notice func(id, state string)) error {
	failure := func(err error) error {
		code := "result_download_failed"
		var api *HTTPError
		if errors.As(err, &api) {
			code = api.Code
			if api.Status == 410 {
				code = "result_expired"
			}
			if code == "" {
				code = "result_download_failed"
			}
		}
		return &ResultError{Code: code, Err: err, token: c.Token}
	}
	j, err := c.GetJob(ctx, id)
	if err != nil {
		return failure(err)
	}
	if j.FilesExpired && recovered == "" {
		return NewResultError("result_expired", errors.New("retained result files expired"), c.Token)
	}
	refs := j.OutputRefs
	if recovered != "" {
		r, e := c.GetRecoveredResult(ctx, j.ID, recovered)
		if e != nil {
			return failure(e)
		}
		refs = r.Files
		if notice != nil {
			notice(r.ResultID, j.State)
		}
	} else if attempt != 0 {
		refs, err = DiagnosticFiles(j, attempt)
		if err != nil {
			return failure(err)
		}
	} else if j.State != "succeeded" || len(j.OutputRefs) == 0 {
		msg := "job has no accepted result (state " + j.State + ")"
		if j.Finding != nil {
			msg += "; " + j.Finding.Text()
		}
		return NewResultError("result_not_accepted", errors.New(msg), c.Token)
	}
	// Validate every manifest key before using it as a local filename.
	for name := range refs {
		if name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "\\:") {
			return &ResultError{Code: "result_invalid", Err: errors.New("result names must be clean relative paths")}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(refs)) {
		dest := filepath.Join(out, filepath.FromSlash(name))
		// Existing parent symlinks must not redirect automatic result placement.
		root, err := filepath.Abs(out)
		if err != nil {
			return failure(err)
		}
		absolute, err := filepath.Abs(dest)
		if err != nil {
			return failure(err)
		}
		for parent := filepath.Dir(absolute); parent != root; parent = filepath.Dir(parent) {
			info, err := os.Lstat(parent)
			if err != nil && !os.IsNotExist(err) {
				return failure(err)
			}
			if err == nil && !info.IsDir() {
				return &ResultError{Code: "result_invalid", Err: errors.New("result parent must be a directory")}
			}
		}
		if recovered != "" {
			err = c.DownloadRecoveredResult(ctx, j.ID, recovered, name, dest)
		} else if attempt != 0 {
			err = c.DownloadDiagnostic(ctx, j.ID, attempt, name, dest)
		} else {
			err = c.DownloadFileAtomically(ctx, refs[name], dest)
		}
		if err != nil {
			return failure(err)
		}
	}
	if err := c.CollectCompletion(ctx, j); err != nil {
		return failure(err)
	}
	return nil
}
