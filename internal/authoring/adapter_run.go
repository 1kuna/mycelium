package authoring

import (
	"errors"
	"os"
	"path/filepath"

	"mycelium/internal/bytestore"
)

// ReadAdapterEntry selects the recipe and tracks the authored file separately
// from its source snapshot.
func ReadAdapterEntry(file, entry string, platform *string) (SelectedEntry, string, []byte, error) {
	root, err := os.Getwd()
	if err != nil {
		return SelectedEntry{}, "", nil, err
	}
	if file == "" {
		file = filepath.Join(root, ".mycelium", "adapter.yaml")
	}
	abs, err := filepath.Abs(file)
	if err != nil {
		return SelectedEntry{}, "", nil, err
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		return SelectedEntry{}, "", nil, submissionError(64, "adapter_invalid: cannot read adapter")
	}
	a, err := DecodeAdapter(data)
	if err != nil {
		return SelectedEntry{}, "", nil, submissionError(64, "adapter_invalid: "+err.Error())
	}
	var platforms []string
	if platform != nil {
		platforms = []string{*platform}
	}
	p, selected, err := SelectEntry(a, entry, platforms...)
	if err != nil {
		var invalidPlatform *PlatformError
		if !errors.As(err, &invalidPlatform) {
			err = submissionError(64, "adapter_invalid: "+err.Error())
		}
		return SelectedEntry{}, "", nil, err
	}
	p.Source.AdapterFile = adapterSourceFile(root, abs)
	return p, root, selected, nil
}

func adapterSourceFile(root, path string) string {
	if abs, err := filepath.Abs(path); err == nil {
		if rel, err := filepath.Rel(root, abs); err == nil && bytestore.PortablePath(rel) {
			return rel
		}
	}
	return ""
}
