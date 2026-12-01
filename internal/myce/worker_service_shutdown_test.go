package myce

import (
	"context"
	"testing"
)

func startTestForegroundWorker(t *testing.T, w Worker) (context.CancelFunc, func() bool) {
	t.Helper()
	ctx, leave := context.WithCancel(context.Background())
	restart, term := context.WithCancel(context.Background())
	w.Restart = restart
	done := make(chan struct{})
	var err error
	go func() { err = w.Run(ctx); close(done) }()
	stopped := func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}
	t.Cleanup(func() {
		defer leave()
		term()
		await(t, stopped)
		if err != nil {
			t.Error(err)
		}
	})
	return leave, stopped
}
