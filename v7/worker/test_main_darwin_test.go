package worker

import (
	"os"
	"testing"

	"mycelium/v7/internal/testhost"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunTestChild()
	os.Exit(testhost.Main(m))
}
