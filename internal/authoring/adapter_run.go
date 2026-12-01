package authoring

import (
	"errors"
	"os"
	"path/filepath"

	"mycelium/internal/filestore"
)

// ReadAdapterEntry selects the recipe and tracks the authored file separately
// from its source snapshot.
func ReadAdapterEntry(file, entry string, platform *string) (Profile, string, []byte, error) {
	root, err := os.Getwd()
	if err != nil {
		return Profile{}, "", nil, err
	}
	if file == "" {
		file = filepath.Join(root, ".mycelium", "adapter.yaml")
	}
	abs, err := filepath.Abs(file)
	if err != nil {
		return Profile{}, "", nil, err
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		return Profile{}, "", nil, submissionError(64, "adapter_invalid: cannot read adapter")
	}
	a, err := DecodeAdapter(data)
	if err != nil {
		return Profile{}, "", nil, submissionError(64, "adapter_invalid: "+err.Error())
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
		return Profile{}, "", nil, err
	}
	if rel, err := filepath.Rel(root, abs); err == nil && filestore.PortablePath(rel) {
		p.Source.AdapterFile = rel
	}
	return p, root, selected, nil
}
