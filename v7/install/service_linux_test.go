package install

import (
	"os"
	"testing"

	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunChild()
	os.Exit(m.Run())
}
