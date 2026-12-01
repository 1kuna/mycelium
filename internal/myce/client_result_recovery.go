package myce

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

type LocalRecovery struct {
	Root, Key, RequestedBy, Reason string
	Source                         RecoverySource
	Attempt                        int
	Files                          []string
}

// RecoverLocalResult stages selected files using the queue's current attempt fence.
func (c Client) RecoverLocalResult(ctx context.Context, jobID string, options LocalRecovery) (*RecoveredResult, error) {
	var plan RecoveryPlan
	if err := c.Call(ctx, http.MethodGet, "/api/jobs/"+url.PathEscape(jobID)+"/recovery-plan", nil, &plan); err != nil {
		return nil, err
	}
	if options.Attempt != 0 && options.Attempt != plan.Attempt {
		return nil, errors.New("failed attempt no longer matches --attempt")
	}
	selected := map[string]string{}
	var sourceRoot *os.Root
	var err error
	if len(options.Files) == 0 {
		sourceRoot, err = os.OpenRoot(options.Root)
		if err != nil {
			return nil, err
		}
		defer sourceRoot.Close()
		names, err := ExpandOutputs(options.Root, plan.Outputs)
		if err != nil {
			return nil, err
		}
		for _, name := range names {
			selected[name] = filepath.FromSlash(name)
		}
	} else {
		for _, pair := range options.Files {
			name, path, ok := strings.Cut(pair, "=")
			if !ok || name == "" || path == "" || selected[name] != "" {
				return nil, errors.New("--file requires unique NAME=PATH mappings")
			}
			selected[name] = path
		}
	}
	if len(selected) == 0 {
		return nil, errors.New("job has no declared outputs")
	}
	p := RecoveryRequest{Execution: plan.Execution, Machine: plan.Machine, Session: plan.Session, Key: options.Key, RequestedBy: options.RequestedBy, Reason: options.Reason, Source: options.Source, Files: FileManifest{}}
	sources := map[string]*os.File{}
	for name, path := range selected {
		if name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "\\:") {
			return nil, errors.New("output names must be clean relative paths")
		}
		if !OutputDeclared(plan.Outputs, name) {
			return nil, errors.New("--file must name a declared output")
		}
		lstat, open := os.Lstat, os.Open
		if sourceRoot != nil {
			lstat, open = sourceRoot.Lstat, sourceRoot.Open
		}
		info, err := lstat(path)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("recovery sources must be regular files, not symlinks or special files")
		}
		file, err := open(path)
		if err != nil {
			return nil, err
		}
		defer file.Close()
		sources[name] = file
		ref, err := IdentifyOpenFile(ctx, file)
		if err != nil {
			return nil, err
		}
		p.Files[name] = ref
	}
	ctx = WithFileStoreRecovery(ctx, plan)
	if err = c.PreflightFileStore(ctx, p.Files); err != nil {
		return nil, err
	}
	for name, file := range sources {
		if err = c.UploadJobInputFile(ctx, file, p.Files[name]); err != nil {
			return nil, err
		}
	}
	return c.RecoverResult(ctx, p)
}
