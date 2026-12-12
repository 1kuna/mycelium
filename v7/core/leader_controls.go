package core

import (
	"context"
	"encoding/json"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func (l *Leader) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	op, r, err := ownRequest(ctx, "leave", struct {
		Machine string
		Now     bool
	}{machine, now})
	if err != nil {
		return false, err
	}
	reply, err := l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		waiting, err := d.leave(r.Machine, r.Now)
		if err != nil {
			return nil, err
		}
		return json.Marshal(waiting)
	})
	if err != nil {
		return false, err
	}
	var waiting bool
	err = json.Unmarshal(reply.Value, &waiting)
	return waiting, err
}

func (l *Leader) SetHostOff(ctx context.Context, request contract.HostOff) (contract.HostState, error) {
	op, r, err := ownRequest(ctx, "host-off", request)
	if err != nil {
		return contract.HostState{}, err
	}
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		return nil, d.setHostOff(r)
	})
	if err != nil {
		return contract.HostState{}, err
	}
	// A retry must report current custody before the operator acts on it.
	return l.HostState(ctx, r.Machine)
}

func (l *Leader) Sleep(ctx context.Context, notice contract.SleepNotice) error {
	op, n, err := ownRequest(ctx, "sleep", notice)
	if err != nil {
		return err
	}
	_, err = l.commit(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		return nil, d.sleep(n)
	}, func() {
		// Even an idle machine needs a receipt. A delayed retry after its
		// next inventory must not put the machine back to sleep.
		l.q.machines[n.Machine].lost = true
	})
	return err
}

func (l *Leader) SetPolicy(ctx context.Context, doc []byte, ifRevision uint64) (contract.Policy, error) {
	op, r, err := ownRequest(ctx, "policy", struct {
		Document []byte
		Revision uint64
	}{doc, ifRevision})
	if err != nil {
		return contract.Policy{}, err
	}
	p, parseErr := parsePolicy(r.Document)
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		if parseErr != nil {
			return nil, parseErr
		}
		_, err := d.setPolicy(p, r.Document, r.Revision)
		return nil, err
	})
	if err != nil {
		return contract.Policy{}, err
	}
	// A successful compare-and-set always installed this exact revision.
	p.Revision = r.Revision + 1
	return p, nil
}

func (l *Leader) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	op, r, err := ownRequest(ctx, "parity", struct {
		Approval contract.ParityApproval
		Remove   bool
	}{p, remove})
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		change, err := parityChange(r.Approval, r.Remove)
		if err != nil {
			return nil, err
		}
		return nil, d.writeRow(change)
	})
	return err
}

func (l *Leader) SetReceiver(ctx context.Context, project, name string, receiver contract.Receiver) error {
	op, r, err := ownRequest(ctx, "receiver", struct {
		Project, Name string
		Receiver      contract.Receiver
	}{project, name, receiver})
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		change, err := receiverChange(r.Project, r.Name, r.Receiver)
		if err != nil {
			return nil, err
		}
		return nil, d.writeRow(change)
	})
	return err
}

func (l *Leader) AddExtension(ctx context.Context, request contract.Extension) (contract.ExtensionRegistration, error) {
	op, r, err := ownRequest(ctx, "extension", request)
	if err != nil {
		return contract.ExtensionRegistration{}, err
	}
	var e contract.Extension
	var files contract.FileManifest
	var epoch uint64
	var prepErr error
	for {
		_, err := l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
			if prepErr != nil {
				return nil, prepErr
			}
			if files == nil {
				epoch = d.epoch
				return nil, errNeedsPreparation
			}
			if err := d.fenced("extension", epoch, files); err != nil {
				return nil, err
			}
			_, err := d.addExtension(e, func() uint64 { return l.applied })
			return nil, err
		})
		if err == errNeedsPreparation {
			e, prepErr = l.q.cfg.Register(r)
			if prepErr == nil {
				files = contract.FileManifest{}
				for i, ref := range extensionFiles(e) {
					files[itoa(i)] = ref
				}
				prepErr = l.q.statAll(ctx, "extension", true, files)
			}
			continue
		}
		return contract.ExtensionRegistration{OK: err == nil}, err
	}
}

type deliveryUpdate struct {
	ID      string
	Outcome contract.WebhookOutcome
}

func (l *Leader) RecordSubmissionDelivery(ctx context.Context, id string, result contract.WebhookOutcome) error {
	op, r, err := ownRequest(ctx, "submission-delivery", deliveryUpdate{id, result})
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Background, op, func(d decision) ([]byte, error) {
		return nil, d.writeRow(submissionOutcome(r.ID, r.Outcome))
	})
	return err
}

func (l *Leader) RecordCompletionDelivery(ctx context.Context, id string, result contract.WebhookOutcome) error {
	op, r, err := ownRequest(ctx, "completion-delivery", deliveryUpdate{id, result})
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Background, op, func(d decision) ([]byte, error) {
		return nil, d.writeRow(func(tx *store.Tx) error { return tx.RecordCompletion(r.ID, r.Outcome) })
	})
	return err
}
