package installation

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
)

type HandoverRecord struct {
	Operation, Host, Machine, Session, Phase string
	Revision                                 int
	Config, Before, Candidate                [sha256.Size]byte
	Process                                  int
}

type InstalledWorker struct {
	Config, Binary [sha256.Size]byte
	Process        int
}

// HandoverHost supplies the queue's exact authorization and the manager's
// current process observation. Save updates the existing private fleet
// receipt, preserving its signed instruction and release metadata.
type HandoverHost interface {
	Load() (HandoverRecord, error)
	Authorize(context.Context, HandoverRecord) error
	Observe(context.Context) (InstalledWorker, error)
	Save(HandoverRecord) error
	Restart(context.Context) error
}

var ErrHandoverPending = errors.New("worker restart awaits queue verification")

// ApplyHandover replaces only the executable. The queue preserves custody
// across the restart, and is the authority for completion. An interrupted
// restarting receipt is never permission to restart a second time.
func ApplyHandover(ctx context.Context, stateDir, binary string, candidate []byte, host HandoverHost) error {
	if !validArtifactPath(binary) {
		return errors.New("invalid managed executable destination")
	}
	if err := privateDirectory(stateDir); err != nil {
		return err
	}
	unlock, err := lockFile(filepath.Join(stateDir, "fleet-update.lock"))
	if err != nil {
		return err
	}
	defer unlock()
	return ApplyLockedHandover(ctx, host, func(context.Context) ([]byte, error) {
		return candidate, nil
	}, func(data []byte) error {
		return publish(Artifact{binary, data, 0700})
	})
}

// ApplyLockedHandover shares the helper's lock across receipt validation, signed
// artifact staging and restart. A recovered publication needs no download.
func ApplyLockedHandover(ctx context.Context, host HandoverHost, stage func(context.Context) ([]byte, error), publishBinary func([]byte) error) error {
	record, err := host.Load()
	if err != nil {
		return err
	}
	if record.Operation == "" || record.Host == "" || record.Machine == "" ||
		record.Session == "" || record.Revision <= 0 || record.Process <= 0 {
		return errors.New("managed handover requires a recorded operation, session and process")
	}
	switch record.Phase {
	case "restarting":
		return ErrHandoverPending
	case "prepared", "installed":
	default:
		return errors.New("invalid managed handover phase")
	}
	current, err := checkedWorker(ctx, record, host)
	if err != nil {
		return err
	}
	if err := host.Authorize(ctx, record); err != nil {
		return err
	}
	if current.Binary != record.Candidate {
		if record.Phase != "prepared" || current.Binary != record.Before {
			return errors.New("fleet_install_changed")
		}
		candidate, err := stage(ctx)
		if err != nil {
			return err
		}
		if len(candidate) == 0 || sha256.Sum256(candidate) != record.Candidate {
			return errors.New("fleet_artifact_refused")
		}
		if err := host.Authorize(ctx, record); err != nil {
			return err
		}
		current, err := checkedWorker(ctx, record, host)
		if err != nil {
			return err
		}
		if current.Binary != record.Before {
			return errors.New("fleet_install_changed")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := publishBinary(candidate); err != nil {
			return err
		}
	}
	if record.Phase == "prepared" {
		record.Phase = "installed"
		if err := host.Save(record); err != nil {
			return err
		}
	}
	current, err = checkedWorker(ctx, record, host)
	if err != nil {
		return err
	}
	if current.Binary != record.Candidate {
		return errors.New("fleet_install_changed")
	}
	record.Phase = "restarting"
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := host.Save(record); err != nil {
		return err
	}
	return host.Restart(ctx)
}

func checkedWorker(ctx context.Context, record HandoverRecord, host HandoverHost) (InstalledWorker, error) {
	current, err := host.Observe(ctx)
	if err != nil {
		return current, err
	}
	if current.Config != record.Config {
		return current, errors.New("fleet_install_changed")
	}
	if current.Process != record.Process {
		return current, errors.New("fleet_recovery_runtime_changed")
	}
	return current, nil
}
