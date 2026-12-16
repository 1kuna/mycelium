package dev

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/install"
	"mycelium/v7/shared"
)

// UpgradeQueue accepts a release from the currently provisioned publisher.
// Rotation and downgrades are separate operations. The driver only supplies
// the signed manifest and the release seen before it stopped this service.
func UpgradeQueue(ctx context.Context, dir, version string, in io.Reader) error {
	var req struct {
		Previous string
		Origin   string
		Signed   []byte
	}
	if err := json.NewDecoder(in).Decode(&req); err != nil {
		return err
	}
	var file memberConfig
	var record returnRecord
	for name, dst := range map[string]any{"member.json": &file, "retired.json": &record} {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, dst); err != nil {
			return err
		}
	}
	profile := contract.QueueCluster{Cluster: file.Identity.Cluster, SealKey: file.SealKey}
	if !profile.Valid() || file.StoreMember != file.Identity.Member || record.Seal.Generation != file.Identity.Generation {
		return shared.ErrInvalidBootstrap
	}
	path, err := os.Executable()
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	approve := func(raw []byte) ([]byte, error) {
		var old install.Release
		if err := json.Unmarshal(raw, &old); err != nil {
			return nil, err
		}
		if old.Manifest.Version != req.Previous && old.Manifest.Version != version {
			return nil, errors.New("queue: approved release changed during upgrade")
		}
		if req.Origin != strings.TrimSuffix(old.Origin, "/"+old.Manifest.Version)+"/"+version {
			return nil, errors.New("queue: upgrade must keep the approved publisher")
		}
		next, err := install.Approve(install.Approval{Signed: req.Signed, Key: old.Key, Origin: req.Origin, CACert: old.CACert}, old, true)
		if err != nil {
			return nil, err
		}
		artifact, ok := next.Manifest.Artifact(runtime.GOOS, runtime.GOARCH)
		if !ok || next.Manifest.Version != version || artifact.SHA256 != hex.EncodeToString(h.Sum(nil)) {
			return nil, errors.New("queue: upgrade executable differs from signed release")
		}
		if old.Manifest.Version == version {
			return raw, nil
		}
		next.Targets = nil
		return json.Marshal(next)
	}
	return core.UpgradeReturnedMember(ctx, file.Identity.Member, record.Root, record.Seal, profile, filepath.Join(dir, "projection"), dir, file.Limits, api.Alerts, install.OrderedSetting, approve)
}
