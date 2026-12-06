package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"mycelium/internal/jobfiles"
)

type nasInputReader struct {
	file *os.File
	read func(*os.File, []byte) (int, error)
}

func (r nasInputReader) Read(p []byte) (int, error) {
	if r.read != nil {
		return r.read(r.file, p)
	}
	return r.file.Read(p)
}

// Legacy locators use the verified local copy path. The stable source stat
// fences retries of a path-only input until the attempt owns its digested copy.
func copyNASInput(ctx context.Context, client Client, source, target string, expected *FileRef, read func(*os.File, []byte) (int, error)) (stageErr error) {
	defer func() {
		observeStorageContext(ctx, stageErr)
		stageErr = tracedSharedError(ctx, stageErr)
	}()
	traceSharedInput(ctx, "resolve", "source")
	if err := noModelSymlinks(source, false); err != nil {
		return err
	}
	traceSharedInput(ctx, "stat", "source")
	original, err := os.Stat(source)
	if err != nil {
		return err
	}
	ref := FileRef{SizeBytes: original.Size()}
	var declared *jobfiles.Ref
	if expected != nil {
		ref = *expected
		identity := jobfiles.Ref(ref)
		declared = &identity
	}
	traceSharedFile(ctx, ref)
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	resume := false
	return client.recoverInputTransfer(ctx, ref, "nas_read", func(Client) error {
		traceSharedInput(ctx, "open", "source")
		in, err := os.OpenFile(source, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if err != nil {
			return err
		}
		defer in.Close()
		hooks := sharedInputHooks(ctx)
		l := client.transferLedger
		var reader io.Reader = sharedInputReader{ctx, nasInputReader{in, read}, "source"}
		if l != nil {
			counted := &transferReader{Reader: reader}
			reader = counted
			defer func() { l.record(traffic(ctx, "input").record("nas", "in", ref.SHA256, counted.n.Load())) }()
		}
		hooks.Read = func(io.Reader) io.Reader { return reader }
		opts := jobfiles.InputOptions{
			Hooks: hooks, Original: original, ResumeUnidentified: resume, TryClone: read == nil,
			Admit: func(need int64) error {
				_, free, err := inputCacheBudget(filepath.Dir(target), 0, 0, nil, 0)
				if err == nil && need > free {
					err = &stagingCapacityError{required: need, available: free, capacity: "disk_free_floor"}
				}
				return err
			},
		}
		resume = true
		_, err = jobfiles.CopyInput(ctx, in, target, declared, opts)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			observeStorageContext(ctx, &os.PathError{Op: "read", Path: source, Err: io.ErrUnexpectedEOF})
		}
		return tracedSharedCopyError(ctx, err)
	})
}

// sharedInputHooks measure and trace each phase of one input copy.
func sharedInputHooks(ctx context.Context) jobfiles.DownloadHooks {
	return jobfiles.DownloadHooks{
		Stage: func(stage string) func(error) {
			switch stage {
			case "read":
				traceSharedInput(ctx, stage, "cache")
				return stagingMeasure(ctx, stageDownload)
			case "sync":
				traceSharedInput(ctx, stage, "cache")
				return stagingMeasure(ctx, stageCachePublish)
			case "verify":
				traceSharedInput(ctx, stage, "cache")
				return stagingMeasure(ctx, stageVerify)
			default:
				traceSharedInput(ctx, stage, "cache")
				return func(error) {}
			}
		},
		Offset: func(offset int64) {
			if trace, ok := ctx.Value(sharedInputTraceKey{}).(*sharedInputTrace); ok {
				trace.mu.Lock()
				trace.detail.BytesCopied = offset
				trace.mu.Unlock()
			}
		},
		Write: func(out io.Writer) io.Writer { return localInputWriter{sharedInputWriter{ctx, out}} },
		Sync: func(sync func() error) error {
			if err := syncSharedInput(ctx, sync); err != nil {
				return errors.Join(errFileTransferLocal, tracedSharedError(ctx, err))
			}
			return nil
		},
	}
}

type localInputWriter struct{ io.Writer }

func (w localInputWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		err = fmt.Errorf("%w: %w", errFileTransferLocal, err)
	}
	return n, err
}
