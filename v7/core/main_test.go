package core

import (
	"os"
	"testing"

	"mycelium/v7/internal/testhost"
	"mycelium/v7/store"
)

func TestMain(m *testing.M) {
	store.NoPowerCuts(true)
	os.Exit(testhost.Main(m))
}
