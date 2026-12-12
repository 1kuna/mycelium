package dev

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// FileStoreConfig is stored beside the queue database in file-store.json.
// With a mount, Root is the cold store and HotRoot defaults to the database directory.
// Migrate imports sessions left by the former NAS-primary release once.
type FileStoreConfig struct {
	Root         string `json:"root"`
	Mount        string `json:"mount,omitempty"`
	HotRoot      string `json:"hot_root,omitempty"`
	MinFreeBytes uint64 `json:"min_free_bytes,omitempty"`
	Migrate      bool   `json:"migrate,omitempty"`
}

func ReadFileStoreConfig(db string) (FileStoreConfig, error) {
	var cfg FileStoreConfig
	data, err := os.ReadFile(filepath.Join(filepath.Dir(db), contract.FileStoreConfigName))
	if errors.Is(err, os.ErrNotExist) {
		return cfg, nil
	}
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(data, &cfg); err != nil {
		return cfg, fmt.Errorf("file-store.json: %w", err)
	}
	return cfg, cfg.validate(filepath.Dir(db))
}

func (c FileStoreConfig) validate(local string) error {
	if c.HotRoot != "" {
		if c.Mount == "" || !filepath.IsAbs(c.HotRoot) {
			return errors.New("file-store.json hot_root must be absolute and requires a mounted cold tier")
		}
		rel, err := filepath.Rel(c.Mount, c.HotRoot)
		if err == nil && filepath.IsLocal(rel) {
			return errors.New("file-store.json hot_root must be outside the cold mount")
		}
	}
	if c.Root == "" {
		if c.Mount != "" || c.Migrate {
			return errors.New("file-store.json needs a root for a mounted store or upload restoration")
		}
		return nil
	}
	if !filepath.IsAbs(c.Root) {
		return errors.New("the file store root must be absolute")
	}
	if c.Migrate && c.Mount == "" {
		return errors.New("upload restoration requires a mounted cold tier")
	}
	if c.Mount != "" && filepath.Clean(c.Root) == filepath.Clean(local) {
		return errors.New("the cold tier must be separate from the queue database")
	}
	if c.Mount != "" {
		rel, err := filepath.Rel(c.Mount, c.Root)
		if !filepath.IsAbs(c.Mount) || err != nil || !filepath.IsLocal(rel) || rel == "." {
			return errors.New("the file store must be a directory below its absolute mount path")
		}
	}
	return nil
}
