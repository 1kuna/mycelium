package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/internal/myce"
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

func (a CLI) result(ctx context.Context, args []string) error {
	f, auth := a.flags("result")
	out := f.String("out", "", "directory for verified artifacts")
	attempt := f.Int("attempt", 0, "download failed-attempt diagnostics")
	recovered := f.String("recovered", "", "download an explicit recovered result")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *out == "" || (*attempt != 0 && *recovered != "") {
		return errors.New("usage: myce result JOB_ID [--attempt N | --recovered RESULT_ID] --out DIR")
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	return RetryResult(ctx, c.Client, f.Arg(0), *out, *attempt, *recovered, a.Err)
}

func RetryResult(ctx context.Context, c myce.Client, id, out string, attempt int, recovered string, errOut io.Writer) error {
	return c.RetryTransient(ctx, func(attemptCtx context.Context, one myce.Client) error {
		return FetchResult(attemptCtx, one, id, out, attempt, recovered, errOut)
	}, func(cause error, delay time.Duration) {
		fmt.Fprintf(errOut, "result: retrying accepted retrieval %s; next attempt in %s\n", myce.ClientErrorCause(cause), delay)
	})
}

func FetchResult(ctx context.Context, c myce.Client, id, out string, attempt int, recovered string, errOut io.Writer) error {
	failure := func(err error) error {
		code := "result_download_failed"
		var api *myce.HTTPError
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
		fmt.Fprintf(errOut, "recovered result %s; original job state: %s\n", r.ResultID, j.State)
	} else if attempt != 0 {
		refs, err = myce.DiagnosticFiles(j, attempt)
		if err != nil {
			return failure(err)
		}
	} else if j.State != "succeeded" || len(j.OutputRefs) == 0 {
		msg := "job has no accepted result (state " + j.State + ")"
		if j.Finding != nil {
			msg += "; " + j.Finding.Text()
		}
		return &ResultError{Code: "result_not_accepted", Err: errors.New(msg)}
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
