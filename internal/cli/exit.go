package cli

import (
	"errors"

	"mycelium/internal/myce"
)

func ExitStatus(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, myce.ErrMemoryCeilingsRequired) {
		return 78
	}
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}
	var devExit *myce.DevCommandExit
	if errors.As(err, &devExit) {
		return devExit.Code
	}
	return 1
}
