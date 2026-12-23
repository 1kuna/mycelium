package wsl

import (
	"context"
	"testing"
	"time"

	"mycelium/v7/contract"
)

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
