package dev

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// FileStoreConfig is stored beside the queue database in file-store.json.
// The zero value preserves the installed local layout.
type FileStoreConfig struct {
	Root         string   `json:"root"`
	Mount        string   `json:"mount,omitempty"`
	MinFreeBytes uint64   `json:"min_free_bytes,omitempty"`
	Migrate      bool     `json:"migrate,omitempty"`
	ServerSync   []string `json:"server_sync,omitempty"`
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

// syncStore runs an operator-provisioned server flush without involving a
// shell or forwarding its output, which may contain private storage details.
func (c FileStoreConfig) syncStore(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, c.ServerSync[0], c.ServerSync[1:]...).Run(); err != nil {
		return errors.New("file store server sync failed")
	}
	return nil
}

func (c FileStoreConfig) validate(local string) error {
	if len(c.ServerSync) > 0 && (c.Mount == "" || !filepath.IsAbs(c.ServerSync[0])) {
		return errors.New("file store server_sync needs a mounted store and an absolute executable path")
	}
	if c.Root == "" {
		if c.Mount != "" || c.Migrate {
			return errors.New("file-store.json needs a root for a mounted store or migration")
		}
		return nil
	}
	if !filepath.IsAbs(c.Root) {
		return errors.New("the file store root must be absolute")
	}
	if c.Migrate && filepath.Clean(c.Root) == filepath.Clean(local) {
		return errors.New("migration needs a different file store root")
	}
	if c.Mount != "" {
		rel, err := filepath.Rel(c.Mount, c.Root)
		if !filepath.IsAbs(c.Mount) || err != nil || !filepath.IsLocal(rel) || rel == "." {
			return errors.New("the file store must be a directory below its absolute mount path")
		}
	}
	return nil
}
