// Package wsl runs the Linux runtime inside one dedicated distro. The
// Windows worker owns queue contact, custody on disk, staging and delivery.
package wsl

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/rpc"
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
	ID      string
	Spec    contract.ProcessSpec
	StartBy *time.Time `json:"start_by,omitempty"`
	// Older workers treat any successful reply as permission to record
	// custody. Only return a structured refusal to a worker that expects it.
	ReportCause bool
}

type Prepared struct {
	contract.Custody                 // retain the original JSON shape for successful starts
	Refused          *contract.Cause `json:"refused,omitempty"`
	Now              *time.Duration  `json:"now,omitempty"` // the guest's SinceBoot; absent from an older guest
}

type Confirm struct {
	ID      string
	Commit  bool
	Refused *contract.Cause `json:"refused,omitempty"`
	StartBy *time.Time      `json:"start_by,omitempty"`
	Before  *time.Duration  `json:"before,omitempty"` // ProcessSpec.StartBefore on the guest's clock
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
	if deadline, ok := ctx.Deadline(); ok {
		req.StartBy = &deadline
	}
	var reply Prepared
	if err := call(ctx, "Begin", req, &reply); err != nil {
		return contract.Custody{}, fmt.Errorf("prepare WSL attempt: %w", err)
	}
	if reply.Refused != nil {
		return contract.Custody{}, &contract.CauseError{Cause: *reply.Refused}
	}
	prepared := contract.SinceBoot(contract.SystemClock{})
	c := reply.Custody
	c.Dirs, c.Group = local.Dirs, groupPrefix+c.Group
	// Begin leaves the Linux supervisor suspended. Pair its footprint
	// with host and guest free RAM while Windows records custody. Wait
	// and log collection start only after a successful decision.
	if local.Observe != nil {
		local.Observe(newProcess(ctx, call, contract.SystemClock{}, req.ID, c))
	}
	// Commit custody locally before sending the guest decision. A slow
	// bridge must not hold the worker's launch lock.
	err := local.ReleaseSupervisor(c, nil)
	if err != nil {
		// The suspended supervisor still needs a refusal when the local
		// launch was cancelled. This uses no launch lock.
		_ = call(context.WithoutCancel(ctx), "Confirm", Confirm{ID: req.ID, Refused: launchCause(err)}, new(bool))
		return contract.Custody{}, err
	}
	decision := Confirm{ID: req.ID, Commit: true, StartBy: req.StartBy}
	if before := local.StartDeadline(); before != nil && reply.Now != nil {
		// The guest read its clock before the reply arrived, so this can
		// only bring its deadline forward.
		translated := *reply.Now + *before - prepared
		decision.Before = &translated
	}
	if err := call(ctx, "Confirm", decision, new(bool)); err != nil {
		// The bridge keeps the result under the original ID.
		if transportError(err) && ctx.Err() == nil {
			err = call(ctx, "Confirm", decision, new(bool))
		}
		if err != nil {
			log.Printf("wsl: could not confirm WSL launch %s", req.ID)
		}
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

type Control struct {
	ID, Action string
	Background bool
}

type Reading struct {
	Attempt  contract.AttemptReading
	Started  time.Time
	LiveTree bool
}

type Guest struct {
	Memory  contract.Pool
	Device  *contract.Device
	VRAM    contract.Pool
	Sandbox []string
}
