package body

import (
	"os"
	"testing"
)

func TestGuestNeedsAConnectionBeforeReady(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()

	// The transport's first dial can fail without an error. Only the next
	// dial, which opens a connection, may mark the guest ready.
	calls := 0
	g := guestDialFunc{dialGuest: func(uint32) (*os.File, error) {
		calls++
		if calls == 1 {
			return nil, nil
		}
		return r, nil
	}}
	if err := answers(g); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("ready after %d dials, want 2", calls)
	}
}

type guestDialFunc struct {
	guest
	dialGuest func(uint32) (*os.File, error)
}

func (g guestDialFunc) dial(port uint32) (*os.File, error) { return g.dialGuest(port) }
