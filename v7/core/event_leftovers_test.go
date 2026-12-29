package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/store"
)

func TestQueueCloseStopsBackpressuredEvents(t *testing.T) {
	e := newEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	seq := e.q.EventSequence()
	stream, err := e.q.Events(ctx, seq)
	must(t, err)

	// More events than the output buffer, without consuming it.
	changes := make([]store.Change, cap(stream.Events)+1)
	for i := range changes {
		changes[i] = store.Change{Table: store.Machines, ID: fmt.Sprint(i)}
	}
	e.q.publish(store.Commit{Seq: seq + 1, Changes: changes})
	must(t, e.q.Close())
	select {
	case err, open := <-stream.Errors:
		if open {
			t.Fatalf("stream failed during shutdown: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("queue closed but its event sender is still blocked")
	}
}
