package wsl

import (
	"context"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// The guest's clock differs from the worker's, and the deadline must not grow
// when it is translated.
func TestGuestStartDeadline(t *testing.T) {
	const left, guest = 30 * time.Second, 7 * time.Hour
	for _, older := range []bool{false, true} {
		var got time.Duration
		call := func(_ context.Context, method string, args, reply any) error {
			switch method {
			case "Begin":
				if !older {
					reply.(*Prepared).Now = guest
				}
			case "Confirm":
				got = args.(Confirm).Before
			}
			return nil
		}
		before := contract.SinceBoot(contract.SystemClock{}) + left
		if _, err := startGuest(t.Context(), call, Begin{ID: "attempt"}, contract.ProcessSpec{StartBefore: func() time.Duration { return before }}); err != nil {
			t.Fatal(err)
		}
		if older && got != 0 || !older && (got > guest+left || got < guest+left-5*time.Second) {
			t.Errorf("older guest %t: deadline %s, want at most %s", older, got, guest+left)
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
