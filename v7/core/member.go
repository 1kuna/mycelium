package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Member serves the elected queue. Each request stays in its original
// leadership term through admission, publication and reply projection.
type Member struct {
	*shared.Member
	exec    *executor
	clock   contract.Clock
	cluster string
	mu      sync.Mutex
	opened  readiness
}

func OpenMember(ctx context.Context, cfg shared.MemberConfig, data *paged.Store, scratch string, alerts func(contract.View) []contract.Alert, install orderedInstaller) (*Member, error) {
	if data == nil || alerts == nil || install == nil {
		return nil, shared.ErrInvalidBootstrap
	}
	if err := data.PrepareIndex(ctx); err != nil {
		return nil, err
	}
	e := newCommandExecutor(data, scratch, alerts, install)
	owner, err := shared.OpenMember(ctx, cfg, e.program())
	if err != nil {
		return nil, err
	}
	return &Member{Member: owner, exec: e, clock: cfg.Clock, cluster: cfg.Cluster}, nil
}

func (m *Member) read(ctx context.Context, fn func(*paged.View) error) error {
	term := m.LeaderTerm()
	root, err := m.Barrier(ctx, term)
	if err != nil {
		return err
	}
	return m.exec.data.ReadControl(ctx, func(v *paged.View) error {
		if v.Root().Index < root.Index || v.Root().Term != term || m.LeaderTerm() != term {
			return shared.ErrUnavailable
		}
		if err := fn(v); err != nil {
			return err
		}
		if m.LeaderTerm() != term {
			return shared.ErrUnavailable
		}
		return nil
	})
}

func (m *Member) choices(term uint64, arrival int64) (command.Facts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if term == 0 || term < m.opened.Term || term != m.LeaderTerm() {
		return command.Facts{}, shared.ErrUnavailable
	}
	now := m.clock.Now().UnixNano()
	if term != m.opened.Term {
		m.opened = readiness{term, now}
	}
	f := command.Facts{Canonicalizer: 1, OpenedAt: m.opened.OpenedAt, Clock: now, Arrival: arrival}
	rand.Read(f.Seed[:])
	return f, nil
}

func (m *Member) request(ctx context.Context, req command.Request, body any, arrival int64, background bool, project func(*paged.View, decisionReceipt, *paged.Root) error) error {
	term := m.LeaderTerm()
	if term == 0 {
		return shared.ErrUnavailable
	}
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		req.Body, req.Length = bytes.NewReader(raw), int64(len(raw))
	}
	var buf bytes.Buffer
	in, err := command.Capture(&buf, req)
	if err != nil {
		return err
	}
	facts, err := m.choices(term, arrival)
	if err != nil {
		return err
	}
	src := io.NewSectionReader(bytes.NewReader(buf.Bytes()), 0, int64(buf.Len()))
	candidate, root, err := m.Decide(ctx, term, in, src, facts, background, nil)
	if err != nil || project == nil {
		return err
	}
	return m.exec.data.ReadControl(ctx, func(v *paged.View) error {
		if m.LeaderTerm() != term || v.Root() != root {
			return shared.ErrUnavailable
		}
		var receipt decisionReceipt
		if candidate.Duplicate {
			if err := json.Unmarshal(candidate.Result, &receipt); err != nil {
				return err
			}
			return project(v, receipt, nil)
		}
		if err := readWorkerJSON(v, candidate.Receipt, &receipt); err != nil {
			return err
		}
		if receipt.Sequence != root.Sequence {
			return paged.ErrCorrupt
		}
		return project(v, receipt, &root)
	})
}

func (m *Member) Setting(ctx context.Context, key string) ([]byte, error) {
	var value json.RawMessage
	err := m.read(ctx, func(v *paged.View) error {
		_, err := pagedRow(v, store.Settings, key, &value)
		return err
	})
	return value, err
}

func (m *Member) SetSetting(ctx context.Context, key string, value []byte) error {
	req := command.Request{Op: command.SetSetting, First: key, Body: bytes.NewReader(value), Length: int64(len(value))}
	return m.request(ctx, req, nil, 0, false, nil)
}

func (m *Member) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	arrival := m.clock.Now().UnixNano()
	var reply contract.CheckinReply
	err := m.request(ctx, command.Request{Op: command.Checkin}, c, arrival, false, func(v *paged.View, r decisionReceipt, committed *paged.Root) error {
		if r.Round == nil || r.Round.Machine != c.Machine || r.Round.Session != c.Session || r.Round.Ledger != c.Ledger || r.Round.Round != c.Round {
			return command.ErrConflict
		}
		var err error
		reply, err = r.checkinReply(v, contract.CheckinBinding{Cluster: m.cluster, Term: v.Root().Term}, committed)
		return err
	})
	return reply, err
}

func (m *Member) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	if len(b.Chunks) == 0 {
		return nil
	}
	return m.request(ctx, command.Request{Op: command.AppendLogs}, b, 0, true, nil)
}

func (m *Member) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	var receiver contract.Receiver
	err := m.read(ctx, func(v *paged.View) error {
		found, err := pagedRow(v, store.Receivers, project+"/"+name, &receiver)
		if err == nil && !found {
			return apiErr(404, "receiver_unknown", "no webhook receiver "+name+" is registered for project "+project)
		}
		return err
	})
	return receiver, err
}

func (m *Member) SetReceiver(ctx context.Context, project, name string, r contract.Receiver) error {
	return m.request(ctx, command.Request{Op: command.SetReceiver, First: project, Second: name}, r, 0, false, nil)
}

func (m *Member) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	var doc store.PolicyDoc
	err := m.read(ctx, func(v *paged.View) error {
		_, err := pagedRow(v, store.Policies, "policy", &doc)
		return err
	})
	if err != nil {
		return contract.Policy{}, nil, err
	}
	if doc.YAML == "" {
		doc.YAML = DefaultPolicy
	}
	raw := []byte(doc.YAML)
	p, err := parsePolicy(raw)
	p.Revision = doc.Revision
	return p, raw, err
}

func (m *Member) SetPolicy(ctx context.Context, yaml []byte, revision uint64) (contract.Policy, error) {
	policy, err := parsePolicy(yaml)
	if err != nil {
		return contract.Policy{}, err
	}
	err = m.request(ctx, command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{ExpectedRevision: &revision, YAML: string(yaml)}, 0, false, nil)
	if errors.Is(err, command.ErrConflict) {
		return contract.Policy{}, apiErr(409, contract.CodePolicyRevision, "policy revision changed")
	}
	if err != nil {
		return contract.Policy{}, err
	}
	policy.Revision = revision + 1
	return policy, nil
}

func receiptValue(dst any) func(*paged.View, decisionReceipt, *paged.Root) error {
	return func(_ *paged.View, r decisionReceipt, _ *paged.Root) error {
		return json.Unmarshal(r.Result, dst)
	}
}

func (m *Member) Sleep(ctx context.Context, notice contract.SleepNotice) error {
	return m.request(ctx, command.Request{Op: command.Sleep}, notice, 0, false, nil)
}

func (m *Member) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	var waiting bool
	err := m.request(ctx, command.Request{Op: command.Leave, First: machine}, leaveRequest{Now: now}, 0, false, receiptValue(&waiting))
	return waiting, err
}

func (m *Member) SetHostOff(ctx context.Context, r contract.HostOff) (contract.HostState, error) {
	var state contract.HostState
	err := m.request(ctx, command.Request{Op: command.SetHostOff, First: r.Machine}, r, 0, false, receiptValue(&state))
	return state, err
}

func (m *Member) HostState(ctx context.Context, id string) (contract.HostState, error) {
	var state contract.HostState
	err := m.read(ctx, func(v *paged.View) error {
		q := queueImage(Config{Clock: m.clock})
		var host machine
		found, err := readWorkerRow(v, store.Machines, id, &host.rec)
		if err != nil {
			return err
		}
		if found {
			if err := host.restoreSample(v, v.Root().Term, false); err != nil {
				return err
			}
			q.machines[id] = &host
			p := planExecution{grants: map[string]store.PagedAttempt{}}
			if err := p.readGrants(v, q); err != nil {
				return err
			}
		}
		state, err = q.readHostState(id)
		return err
	})
	return state, err
}

func (m *Member) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	op := command.SetParity
	if remove {
		op = command.RemoveParity
	}
	return m.request(ctx, command.Request{Op: op}, p, 0, false, nil)
}

func (m *Member) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	out := []contract.ParityApproval{}
	err := m.read(ctx, func(v *paged.View) error {
		return planRows(v, store.Parity, func(pin *paged.View, row int64) error {
			var p contract.ParityApproval
			if err := readWorkerJSON(pin, store.Column(store.Parity, row, "data"), &p); err != nil {
				return err
			}
			out = append(out, p)
			return nil
		})
	})
	return out, err
}
