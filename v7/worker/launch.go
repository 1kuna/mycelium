package worker

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/internal/launch"
	"mycelium/v7/localfs"
)

type launchPin struct {
	version contract.LaunchVersion
	header  launch.Header
	path    string
	info    os.FileInfo
}

func pinPath(root string, version contract.LaunchVersion) (string, bool) {
	if len(version.Digest) != 64 || version.Bytes <= 4 {
		return "", false
	}
	if _, err := hex.DecodeString(version.Digest); err != nil {
		return "", false
	}
	return filepath.Join(root, "launches", version.Digest), true
}

func removePin(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return localfs.SyncParent(path)
}

// Only an outstanding journal can use a predecessor's session-bound pin.
// The exclusive ledger lock covers this pass before any transfer starts.
func discardUnownedPins(root string, records []record) error {
	dir := filepath.Join(root, "launches")
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	owned := make(map[string]bool)
	for _, rec := range records {
		if rec.Pin != nil && rec.Deletion == nil && !rec.Released {
			owned[rec.Pin.Digest] = true
		}
	}
	for _, file := range files {
		name := file.Name()
		digest := strings.TrimSuffix(name, ".partial")
		if file.IsDir() || owned[name] || len(digest) != 64 {
			continue
		}
		if _, err := hex.DecodeString(digest); err != nil {
			continue
		}
		if err := removePin(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

func (p launchPin) current() bool {
	info, err := os.Lstat(p.path)
	return err == nil && info.Mode().IsRegular() && os.SameFile(p.info, info) && info.Size() == p.version.Bytes &&
		info.ModTime().Equal(p.info.ModTime()) && info.Mode().Perm()&0222 == 0
}

func (p launchPin) materialize(l contract.Launch) contract.Launch {
	out := p.header.Launch
	if out.Extension != nil {
		out.Variant = env.BindExtensionRecipes(out.Variant, out.Extension)
	}
	out.Pin, out.InputFile = &p.version, p.path
	// The local role can be stricter than the frozen queue descriptor.
	if l.NoRetainedData {
		privateLaunch(&out)
	}
	out.PlannedOn, out.StartBy, out.Interruption = l.PlannedOn, l.StartBy, l.Interruption
	return out
}

func readPin(path string, version contract.LaunchVersion) (launchPin, error) {
	pin := launchPin{version: version, path: path}
	file, err := os.Open(path)
	if err != nil {
		return pin, err
	}
	defer file.Close()
	pin.info, err = file.Stat()
	if err != nil {
		return pin, err
	}
	pin.header, err = launch.Read(file, version, nil)
	if err != nil || !pin.current() {
		return pin, launch.ErrInvalid
	}
	return pin, nil
}

func restorePin(root string, rec *record) error {
	path, ok := pinPath(root, *rec.Pin)
	if !ok || rec.Pin.Ref != rec.Ref || rec.Launch.Ref != rec.Ref {
		return launch.ErrInvalid
	}
	pin, err := readPin(path, *rec.Pin)
	if err != nil {
		return err
	}
	rec.Launch = pin.materialize(rec.Launch)
	return nil
}
