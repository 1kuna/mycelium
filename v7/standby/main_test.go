package standby

import (
	"os"
	"testing"

	"mycelium/v7/internal/testhost"
)

func TestMain(m *testing.M) { os.Exit(testhost.Main(m)) }
