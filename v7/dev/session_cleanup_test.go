//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDevReportsQueueCloseFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	closeErr := errors.New("fixture queue close failed")
	for _, test := range []struct {
		command string
		code    int
	}{{"exit 0", 1}, {"exit 7", 7}} {
		code, err := sessionWithStart(ctx, []string{"--workers", "1", "--", "sh", "-c", test.command},
			nil, io.Discard, io.Discard, func(Options) (Running, error) {
				return Running{
					Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						_ = json.NewEncoder(w).Encode(contract.CompactStatus{Machines: []contract.CompactMachine{{}}})
					}),
					Workers: func(ctx context.Context, _ string) error {
						<-ctx.Done()
						return nil
					},
					Close: func() error { return closeErr },
				}, nil
			})
		if code != test.code || !errors.Is(err, closeErr) {
			t.Errorf("%s returned (%d, %v), want (%d, %v)", test.command, code, err, test.code, closeErr)
		}
	}
}
