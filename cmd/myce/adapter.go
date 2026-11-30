package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"mycelium/internal/authoring"
	"mycelium/internal/filestore"
)

func runAdapter(ctx context.Context, file, entry string, args []string, inputs map[string]string, key, notify, config, joining, address, token string, out, errOut io.Writer, overrides ...profileOverrides) error {
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	if file == "" {
		file = filepath.Join(root, ".mycelium", "adapter.yaml")
	}
	abs, err := filepath.Abs(file)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		return waitError(64, "adapter_invalid: cannot read adapter")
	}
	a, err := authoring.DecodeAdapter(data)
	if err != nil {
		return waitError(64, "adapter_invalid: "+err.Error())
	}
	var platform []string
	if len(overrides) > 0 && overrides[0].Platform != nil {
		platform = []string{*overrides[0].Platform}
	}
	p, selected, err := authoring.SelectEntry(a, entry, platform...)
	if err != nil {
		var platformErr *authoring.PlatformError
		if errors.As(err, &platformErr) {
			return &exitError{64, err}
		}
		return waitError(64, "adapter_invalid: "+err.Error())
	}
	if rel, e := filepath.Rel(root, abs); e == nil && filestore.PortablePath(rel) {
		p.Source.AdapterFile = rel
	}
	return runPreparedProfile(ctx, root, p, selected, args, inputs, key, notify, config, joining, address, token, out, errOut, overrides...)
}
