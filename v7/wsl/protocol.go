// Package wsl runs the Linux runtime inside one dedicated distro. The
// Windows worker owns queue contact, custody on disk, staging and delivery.
package wsl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/rpc"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

const (
	Command = "_wsl-bridge"
	Mount   = "/mnt/mycelium"
	RAMPool = "wsl-ram"
	Binary  = "/usr/local/libexec/myce"

	groupPrefix = "wsl:"
)

type Begin struct {
	ID   string
	Spec contract.ProcessSpec
	// Older workers treat any successful reply as permission to record
	// custody. Only return a structured refusal to a worker that expects it.
	ReportCause bool
}

type Prepared struct {
	contract.Custody                 // retain the original JSON shape for successful starts
	Refused          *contract.Cause `json:"refused,omitempty"`
}

type Confirm struct {
	ID      string
	Commit  bool
	Refused *contract.Cause `json:"refused,omitempty"`
}

// Send only the public launch finding across the bridge. net/rpc reduces
// returned errors to text, which would lose the code used for settlement.
func launchCause(err error) *contract.Cause {
	var typed *contract.CauseError
	if !errors.As(err, &typed) {
		return nil
	}
	c := typed.Cause
	return &contract.Cause{Operation: c.Operation, Class: c.Class, Code: c.Code, Reason: c.Reason}
}

type guestCall func(context.Context, string, any, any) error

func startGuest(ctx context.Context, call guestCall, req Begin, local contract.ProcessSpec) (contract.Custody, error) {
	req.ReportCause = true
	var reply Prepared
	if err := call(ctx, "Begin", req, &reply); err != nil {
		return contract.Custody{}, fmt.Errorf("prepare WSL attempt: %w", err)
	}
	if reply.Refused != nil {
		return contract.Custody{}, &contract.CauseError{Cause: *reply.Refused}
	}
	c := reply.Custody
	c.Dirs, c.Group = local.Dirs, groupPrefix+c.Group
	var err error
	if local.Record != nil {
		err = local.Record(c)
	}
	decision := Confirm{ID: req.ID, Commit: err == nil, Refused: launchCause(err)}
	confirmErr := call(ctx, "Confirm", decision, new(bool))
	if err != nil {
		return contract.Custody{}, err
	}
	if confirmErr != nil && transportError(confirmErr) {
		// Replay the same decision after a broken pipe. The bridge keeps
		// the resulting process under the original ID until it is collected.
		_ = call(ctx, "Confirm", decision, new(bool))
	}
	// Custody is durable. A lost reply must not discard a running command.
	return c, nil
}

func transportError(err error) bool {
	var serverErr rpc.ServerError
	return !errors.As(err, &serverErr)
}

type Resume struct {
	ID      string
	Custody contract.Custody
}

// A successful Control RPC confirms guest delivery. Readings have an
// independent lifetime and cannot acknowledge an outstanding kill.
type killRequest struct {
	pending atomic.Bool
}

func (k *killRequest) issue(reading string) string {
	if k.pending.Load() {
		return contract.CustodyControlFailed
	}
	return reading
}

func (k *killRequest) send(lifetime context.Context, finished <-chan struct{}, send func() error) error {
	if !k.pending.CompareAndSwap(false, true) {
		return errors.New("guest kill awaiting confirmation")
	}
	err := send()
	if err == nil {
		k.pending.Store(false)
		return nil
	}
	go func() {
		for {
			select {
			case <-finished:
				return
			case <-lifetime.Done():
				return
			case <-time.After(contract.MemoryPeriod):
			}
			if send() == nil {
				k.pending.Store(false)
				return
			}
		}
	}()
	return err
}

type Control struct {
	ID, Action string
	Background bool
}

type Reading struct {
	Attempt      contract.AttemptReading
	Started      time.Time
	LiveTree     bool
	CustodyIssue string
}

// AttemptReading.Incomplete is local to each sampler and omitted from
// JSON. Reconstitute it from the guest's typed failure at the bridge.
func (r *Reading) UnmarshalJSON(data []byte) error {
	type wire Reading
	if err := json.Unmarshal(data, (*wire)(r)); err != nil {
		return err
	}
	r.Attempt.Incomplete = r.CustodyIssue != ""
	return nil
}

type Guest struct {
	Memory  contract.Pool
	Device  *contract.Device
	VRAM    contract.Pool
	Sandbox []string
}
