package wsl

import (
	"bytes"
	"context"
	"log"
	"net/rpc"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestGuestWaitReportsUnconfirmedExit(t *testing.T) {
	var output bytes.Buffer
	original := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(original) })

	call := func(_ context.Context, method string, _, _ any) error {
		if method != "Wait" {
			t.Fatalf("unexpected RPC %s", method)
		}
		return rpc.ServerError("made-up bridge failure")
	}
	custody := contract.Custody{Ref: contract.AttemptRef{Job: "test-job", Attempt: 1}}
	p := newProcess(t.Context(), call, contract.SystemClock{}, "guest-attempt", custody)
	p.watch(nil, 0)
	select {
	case <-p.finished:
		t.Fatal("missing bridge evidence was treated as an exit")
	default:
	}
	if got := output.String(); !strings.Contains(got, "could not confirm WSL attempt exit") || !strings.Contains(got, "test-job") {
		t.Errorf("missing custody diagnostic: %q", got)
	}
}
