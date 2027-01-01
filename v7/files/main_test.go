package files

import (
	"os"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/runtime"
)

func TestMain(m *testing.M) {
	runtime.RunTestChild()
	os.Exit(testhost.Run(m))
}

func MarkDoubtfulForTest(s *Store, ref contract.FileRef) {
	s.damaged.Store(ref.SHA256, damage{of: blobFile(ref)})
}
