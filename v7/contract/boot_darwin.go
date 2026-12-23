package contract

import (
	"time"

	"golang.org/x/sys/unix"
)

// macOS's monotonic clock counts sleep. Go's own reading there does not.
func sinceBoot() time.Duration {
	var t unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &t); err != nil {
		panic(err) // every supported kernel has this clock
	}
	return time.Duration(t.Nano())
}
