package xefault

import (
	"bufio"
	"errors"
	"io"
)

// The follower emits readiness only after draining the current journal view.
// Invalidation ends that view and forces the next follow to replay from boot.
func readJournal(r io.Reader, ready func(), handle func(Event)) error {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		switch string(sc.Bytes()) {
		case "ready":
			ready()
		case "invalidated":
			return errors.New("journal files changed during follow")
		default:
			if event, ok := ParseJournal(sc.Bytes()); ok {
				handle(event)
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}
