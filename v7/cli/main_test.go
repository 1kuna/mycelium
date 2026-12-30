package cli

import (
	"fmt"
	"os"
	"testing"
	"time"

	"mycelium/v7/internal/testhost"
)

const hostHoldTZ = "MYCE_TEST_HOST_HOLD_TZ"

func TestMain(m *testing.M) {
	if zone := os.Getenv(hostHoldTZ); zone != "" {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		// Set the location before the isolated test starts any goroutines.
		time.Local = loc
	}
	os.Exit(testhost.Run(m))
}
