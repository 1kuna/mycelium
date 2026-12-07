package myce

import (
	"errors"
	"os"
	"path/filepath"
)

func ValidateInstallIdentity(old, next ServiceConfig) error {
	if old.Role != next.Role || old.Service != next.Service || old.Binary != next.Binary || old.State != next.State || old.Config != next.Config || old.Credentials != next.Credentials || old.HostID != next.HostID || old.WorkerUser != next.WorkerUser || old.WorkerHome != next.WorkerHome || old.Device != next.Device || old.Detection.OS != next.Detection.OS || old.Detection.Arch != next.Detection.Arch {
		return errors.New("installed role, account, host, device, unit and state identity cannot change; preserve custody and install separately")
	}
	return nil
}

// writeInstallFile publishes data atomically: write, sync, rename, sync the directory.
func writeInstallFile(path string, data []byte, mode os.FileMode, published func()) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".myce-install-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = f.Chmod(mode); err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if published != nil {
		published()
	}
	return syncWorkerDir(filepath.Dir(path))
}

// StateRoots uses the runtime registries, including their effective cache defaults.
func (c ServiceConfig) StateRoots() ([]string, error) {
	if c.Role == "worker" {
		return (Worker{StateDir: c.State, CacheRoot: c.ModelCache, EnvironmentRoot: c.EnvironmentCache}).StateRoots()
	}
	if c.Role == "queue" {
		return append([]string{c.State}, QueueStateRoots(c.DB, c.FileStore, "", true)...), nil
	}
	return []string{c.State}, nil
}
