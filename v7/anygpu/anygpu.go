// Package anygpu installs the CUDA-to-Metal shim for PyTorch.
package anygpu

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
)

//go:embed shim/*.py
var shim embed.FS

// Version identifies the translation, environment and program both. A proof
// or a refusal belongs to it.
var Version = sync.OnceValue(func() string {
	h := sha256.New()
	files, _ := shim.ReadDir("shim")
	for _, f := range files {
		b, _ := shim.ReadFile("shim/" + f.Name())
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
})

// Install writes the layer and returns the variables that load it into Python.
func Install(dir string) (map[string]string, error) {
	code, reports := filepath.Join(dir, "shim"), filepath.Join(dir, "reports")
	for _, d := range []string{code, reports} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}
	files, err := shim.ReadDir("shim")
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		b, err := shim.ReadFile("shim/" + f.Name())
		if err == nil {
			err = os.WriteFile(filepath.Join(code, f.Name()), b, 0o644)
		}
		if err != nil {
			return nil, err
		}
	}
	return map[string]string{"ANYGPU": "run", "ANYGPU_FROM": "cuda", "ANYGPU_LOG": reports, "PYTHONPATH": code}, nil
}
