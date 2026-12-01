package installation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

type Command func(ctx context.Context, name string, args ...string) ([]byte, error)

// Manager snapshots, activates and restores an ordinary installation. Its
// implementation must prove that an existing service may be stopped before
// activating or restoring. A live fleet handover uses the separate protocol.
type Manager interface {
	Observe(ctx context.Context, service Service) (ServiceState, error)
	CanReplace(ctx context.Context, service Service, previous ServiceState) error
	Activate(ctx context.Context, service Service, previous ServiceState) error
	FenceRestore(ctx context.Context, service Service, previous ServiceState) error
	Restore(ctx context.Context, service Service, previous ServiceState) error
}

type ServiceState struct {
	Registration string
	Active       bool
	Related      []UnitState
}

type UnitState struct {
	Path, Registration string
	Active             bool
}

type backup struct {
	Path     string
	Data     []byte
	Mode     fs.FileMode
	Exists   bool
	Remove   bool
	Next     [sha256.Size]byte
	NextMode fs.FileMode
}

type journal struct {
	Service, Config, Binary, Generation string
	Before                              ServiceState
	Files                               []backup
	Activating, Committed               bool
}

const transactionFile = "install-transaction.json"

// Apply installs under a local lock. The durable snapshot covers every
// destination before publication. A failed restore leaves its journal intact
// for the next invocation to resolve.
func Apply(ctx context.Context, stateDir string, plan Plan, manager Manager) error {
	applied, err := Begin(ctx, stateDir, plan, manager)
	if err != nil {
		return err
	}
	defer applied.release()
	return applied.Commit()
}

// AppliedInstall holds the snapshot and the install lock during readiness
// checks. Its owner must commit or restore after those checks.
type AppliedInstall struct {
	path    string
	record  journal
	plan    Plan
	manager Manager
	unlock  func()
	files   FileOperations
}

// FileOperations allows a host adapter to add fault injection around
// publication. Journal and backup writes always use the durable local store.
type FileOperations struct {
	Publish func(Artifact) error
	Remove  func(string) error
	Restore func(Artifact, bool) error
}

func Begin(ctx context.Context, stateDir string, plan Plan, manager Manager) (*AppliedInstall, error) {
	if err := privateDirectory(stateDir); err != nil {
		return nil, err
	}
	lock := "install.lock"
	if plan.Service.Role == "worker" {
		lock = "fleet-update.lock"
	}
	unlock, err := lockFile(filepath.Join(stateDir, lock))
	if err != nil {
		return nil, err
	}
	applied, err := BeginLocked(ctx, stateDir, plan, manager, nil, FileOperations{})
	if err != nil {
		unlock()
		return nil, err
	}
	applied.unlock = unlock
	return applied, nil
}

// BeginLocked publishes a plan while the caller holds the service's install
// lock, acquired before observing its saved configuration and custody.
func BeginLocked(ctx context.Context, stateDir string, plan Plan, manager Manager, beforePublish func(context.Context, ServiceState, func() error) error, files FileOperations) (applied *AppliedInstall, result error) {
	if err := validatePlan(plan); err != nil {
		return nil, err
	}
	if manager == nil {
		return nil, errors.New("installation requires a service manager")
	}
	if err := privateDirectory(stateDir); err != nil {
		return nil, err
	}
	path := filepath.Join(stateDir, transactionFile)
	if err := recoverInstall(ctx, path, plan.Service, manager, files); err != nil {
		return nil, err
	}
	before, err := manager.Observe(ctx, plan.Service)
	if err != nil {
		return nil, err
	}
	if !plan.SettingsOnly {
		if err = manager.CanReplace(ctx, plan.Service, before); err != nil {
			return nil, err
		}
	}
	record := journal{Service: plan.Service.Unit, Config: plan.Service.Config, Binary: plan.Service.Binary,
		Before: before, Generation: newGeneration()}
	for _, artifact := range plan.Artifacts {
		old, err := capture(artifact.Path)
		if err != nil {
			return nil, err
		}
		if plan.SettingsOnly && artifact.Path == plan.Service.Config && !old.Exists {
			return nil, errors.New("settings-only requires a saved configuration")
		}
		old.Next = sha256.Sum256(artifact.Data)
		old.NextMode = artifact.Mode
		record.Files = append(record.Files, old)
	}
	for _, path := range plan.Retired {
		old, err := capture(path)
		if err != nil {
			return nil, err
		}
		old.Remove = true
		record.Files = append(record.Files, old)
	}
	if err = saveJSON(path, record); err != nil {
		return nil, err
	}
	defer func() {
		if result != nil {
			if err := recoverInstall(context.WithoutCancel(ctx), path, plan.Service, manager, files); err != nil {
				result = errors.Join(result, fmt.Errorf("install rollback incomplete: %w", err))
			}
		}
	}()
	markActivation := func() error {
		if record.Activating {
			return nil
		}
		record.Activating = true
		return saveJSON(path, record)
	}
	if !plan.SettingsOnly && beforePublish != nil {
		if err = beforePublish(ctx, before, markActivation); err != nil {
			return nil, err
		}
	}
	write := files.Publish
	if write == nil {
		write = publish
	}
	remove := files.Remove
	if remove == nil {
		remove = removeDurable
	}
	for i, file := range plan.Artifacts {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		if err = keepPrevious(record.Generation, record.Files[i]); err != nil {
			return nil, err
		}
		if !plan.SettingsOnly && file.Path == plan.Service.Unit {
			if err = markActivation(); err != nil {
				return nil, err
			}
		}
		if err = write(file); err != nil {
			return nil, fmt.Errorf("publish %s: %w", filepath.Base(file.Path), err)
		}
	}
	retire := func() error {
		for i, path := range plan.Retired {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := keepPrevious(record.Generation, record.Files[len(plan.Artifacts)+i]); err != nil {
				return err
			}
			if err := remove(path); err != nil {
				return err
			}
		}
		return nil
	}
	if !plan.RetireAfterActivation {
		if err = retire(); err != nil {
			return nil, err
		}
	}
	if !plan.SettingsOnly {
		if err = markActivation(); err != nil {
			return nil, err
		}
		if err = manager.Activate(ctx, plan.Service, before); err != nil {
			return nil, err
		}
	}
	if plan.RetireAfterActivation {
		if err = retire(); err != nil {
			return nil, err
		}
	}
	return &AppliedInstall{path: path, record: record, plan: plan, manager: manager, unlock: func() {}, files: files}, nil
}

// Commit marks the installed generation ready before deleting its snapshot.
func (install *AppliedInstall) Commit() error {
	if install.unlock == nil {
		return errors.New("installation transaction already finished")
	}
	if err := finishInstall(install.path, install.record); err != nil {
		return err
	}
	defer install.release()
	if err := prunePrevious(install.record.Generation, install.record.Files); err != nil {
		log.Printf("install backup retention: %v", err)
	}
	return nil
}

func (install *AppliedInstall) Rollback(ctx context.Context) error {
	if install.unlock == nil {
		return errors.New("installation transaction already finished")
	}
	defer install.release()
	return recoverInstall(context.WithoutCancel(ctx), install.path, install.plan.Service, install.manager, install.files)
}

func (install *AppliedInstall) release() {
	if install.unlock != nil {
		install.unlock()
		install.unlock = nil
	}
}

func finishInstall(path string, record journal) error {
	// An empty snapshot marks a committed transaction. It owns no rollback.
	record.Committed, record.Files = true, nil
	if err := saveJSON(path, record); err != nil {
		return err
	}
	if err := removeDurable(path); err != nil {
		log.Printf("clear committed installation journal: %v", err)
	}
	return nil
}

func RecoverLocked(ctx context.Context, stateDir string, service Service, manager Manager) error {
	if err := privateDirectory(stateDir); err != nil {
		return err
	}
	return recoverInstall(ctx, filepath.Join(stateDir, transactionFile), service, manager, FileOperations{})
}

func Pending(stateDir string) (bool, error) {
	_, err := os.Lstat(filepath.Join(stateDir, transactionFile))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// CommitRecoveredLocked finalizes a previously activated generation after its
// caller has independently verified enrollment readiness.
func CommitRecoveredLocked(stateDir string, service Service) error {
	if err := privateDirectory(stateDir); err != nil {
		return err
	}
	path := filepath.Join(stateDir, transactionFile)
	var record journal
	if err := readJSON(path, &record); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if record.Service != service.Unit || record.Config != service.Config || record.Binary != service.Binary {
		return errors.New("installation journal belongs to a different service")
	}
	if record.Committed {
		return removeDurable(path)
	}
	if !record.Activating {
		return errors.New("installation journal has no activated generation")
	}
	for _, saved := range record.Files {
		if !validArtifactPath(saved.Path) {
			return errors.New("installation journal names an invalid artifact")
		}
		current, err := capture(saved.Path)
		if err != nil {
			return err
		}
		if current.Exists == saved.Remove || !saved.Remove &&
			(current.Mode != saved.NextMode || sha256.Sum256(current.Data) != saved.Next) {
			return errors.New("installed files do not match the activated generation")
		}
	}
	if err := finishInstall(path, record); err != nil {
		return err
	}
	if err := prunePrevious(record.Generation, record.Files); err != nil {
		log.Printf("install backup retention: %v", err)
	}
	return nil
}

func recoverInstall(ctx context.Context, path string, service Service, manager Manager, files FileOperations) error {
	var record journal
	if err := readJSON(path, &record); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if record.Service != service.Unit || record.Config != service.Config || record.Binary != service.Binary {
		return errors.New("installation journal belongs to a different service")
	}
	if record.Committed {
		return removeDurable(path)
	}
	seen := make(map[string]bool, len(record.Files))
	for _, saved := range record.Files {
		if !validArtifactPath(saved.Path) || seen[saved.Path] || saved.Mode&0022 != 0 || saved.Mode != saved.Mode.Perm() {
			return errors.New("installation journal names an invalid artifact")
		}
		seen[saved.Path] = true
		current, err := capture(saved.Path)
		if err != nil {
			return err
		}
		if current.Exists && sha256.Sum256(current.Data) != saved.Next &&
			(!saved.Exists || sha256.Sum256(current.Data) != sha256.Sum256(saved.Data)) {
			return errors.New("installed files changed outside the install transaction")
		}
		if !current.Exists && saved.Exists && !saved.Remove {
			return errors.New("an installed file disappeared outside the install transaction")
		}
	}
	var fenceErr error
	if record.Activating {
		fenceErr = manager.FenceRestore(ctx, service, record.Before)
	}
	for _, saved := range slices.Backward(record.Files) {
		current, err := capture(saved.Path)
		if err != nil {
			return errors.Join(fenceErr, err)
		}
		if current.Exists == saved.Exists && current.Mode == saved.Mode && slices.Equal(current.Data, saved.Data) {
			continue
		}
		artifact := Artifact{saved.Path, saved.Data, saved.Mode}
		if files.Restore != nil {
			err = files.Restore(artifact, saved.Exists)
		} else if saved.Exists {
			err = publish(artifact)
		} else {
			err = removeDurable(saved.Path)
		}
		if err != nil {
			return errors.Join(fenceErr, fmt.Errorf("restore %s: %w", filepath.Base(saved.Path), err))
		}
	}
	if fenceErr != nil {
		return fenceErr
	}
	if record.Activating {
		if err := manager.Restore(ctx, service, record.Before); err != nil {
			return err
		}
		actual, err := manager.Observe(ctx, service)
		if err != nil {
			return err
		}
		if actual.Registration != record.Before.Registration || actual.Active != record.Before.Active ||
			!slices.Equal(actual.Related, record.Before.Related) {
			return errors.New("could not verify restored service state")
		}
	}
	return removeDurable(path)
}

func capture(path string) (backup, error) {
	saved := backup{Path: path}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return saved, nil
	}
	if err != nil {
		return saved, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0022 != 0 {
		return saved, errors.New("installed artifact must be a regular file without shared write access")
	}
	saved.Data, err = os.ReadFile(path)
	saved.Exists, saved.Mode = true, info.Mode().Perm()
	return saved, err
}

func publish(artifact Artifact) error {
	dir := filepath.Dir(artifact.Path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".myce-install-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(artifact.Data)
	if err == nil {
		err = file.Chmod(artifact.Mode)
	}
	if err == nil {
		err = file.Sync()
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err = os.Rename(file.Name(), artifact.Path); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func removeDurable(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func privateDirectory(path string) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\n\r") {
		return errors.New("installation state needs a clean absolute path")
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("installation journal directory must be private")
	}
	return nil
}

func lockFile(path string) (func(), error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, errors.New("another installation transaction is active")
	}
	return func() { _ = file.Close() }, nil
}

func saveJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return publish(Artifact{path, data, 0600})
}

func readJSON(path string, value any) error {
	saved, err := capture(path)
	if err != nil {
		return err
	}
	if !saved.Exists {
		return os.ErrNotExist
	}
	if saved.Mode != 0600 {
		return errors.New("installation receipt is not private")
	}
	if err := json.Unmarshal(saved.Data, value); err != nil {
		return errors.New("invalid installation receipt")
	}
	return nil
}
