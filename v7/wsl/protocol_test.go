package wsl

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/rpc"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The guest's clock differs from the worker's, and the deadline must not grow
// when it is translated.
func TestGuestStartDeadline(t *testing.T) {
	guest := 7 * time.Hour
	now := contract.SinceBoot(contract.SystemClock{})
	for _, tc := range []struct {
		older bool
		left  time.Duration
	}{{false, 30 * time.Second}, {true, 30 * time.Second}, {false, -guest}, {false, -guest - time.Hour}} {
		var got *time.Duration
		call := func(_ context.Context, method string, args, reply any) error {
			switch method {
			case "Begin":
				if !tc.older {
					reply.(*Prepared).Now = &guest
				}
			case "Confirm":
				wire, err := json.Marshal(args)
				if err != nil {
					return err
				}
				var decision Confirm
				if err := json.Unmarshal(wire, &decision); err != nil {
					return err
				}
				got = decision.Before
			}
			return nil
		}
		before := now + tc.left
		if _, err := startGuest(t.Context(), call, Begin{ID: "attempt"}, contract.ProcessSpec{StartBefore: func() *time.Duration { return &before }}); err != nil {
			t.Fatal(err)
		}
		if want := guest + tc.left; tc.older != (got == nil) || got != nil && (*got > want || *got < want-5*time.Second) {
			t.Errorf("older guest %t: deadline %v, want at most %s", tc.older, got, want)
		}
	}
}

func TestGuestConfirmUsesLaunchContextOutsideAuthorization(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var locked, recorded, confirmed bool
	spec := contract.ProcessSpec{
		AuthorizeStart: func(record func() error) error {
			locked = true
			defer func() { locked = false }()
			return record()
		},
		Record: func(contract.Custody) error {
			recorded = locked
			return nil
		},
	}
	call := func(gotCtx context.Context, method string, args, reply any) error {
		if method == "Confirm" {
			decision := args.(Confirm)
			deadline, _ := ctx.Deadline()
			if locked || !recorded || gotCtx != ctx || !decision.Commit || decision.StartBy == nil || !decision.StartBy.Equal(deadline) {
				t.Fatalf("guest confirmation did not use the launch deadline outside authorization: %+v", decision)
			}
			confirmed = true
		}
		return nil
	}
	if _, err := startGuest(ctx, call, Begin{ID: "attempt"}, spec); err != nil || !confirmed {
		t.Fatalf("guest was not confirmed: %v", err)
	}
}

func TestGuestUnconfirmedCommitReportsFailure(t *testing.T) {
	var output bytes.Buffer
	original := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(original) })

	var confirmations int
	call := func(_ context.Context, method string, _, reply any) error {
		switch method {
		case "Begin":
			reply.(*Prepared).Custody.Group = "test-group"
			return nil
		case "Confirm":
			confirmations++
			return rpc.ServerError("made-up commit refusal")
		}
		t.Fatalf("unexpected RPC %s", method)
		return nil
	}
	got, err := startGuest(t.Context(), call, Begin{ID: "guest-attempt"}, contract.ProcessSpec{})
	if err != nil || got.Group != groupPrefix+"test-group" || confirmations != 1 {
		t.Fatalf("custody=%+v, err=%v, confirmations=%d", got, err, confirmations)
	}
	if got := output.String(); !strings.Contains(got, "could not confirm WSL launch") {
		t.Errorf("missing launch diagnostic: %q", got)
	}
}
