package files

import (
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

func TestInputDownloadReleasesStagingOnDevFull(t *testing.T) {
	checkDownloadFailures(t, []downloadFailure{
		{"dev-full", syscall.ENOSPC, "host", contract.CauseDiskHeadroom},
	})
}
